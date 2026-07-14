import { Result, type UnlSnapshotObservation } from '@vhs-plus/domain';
import {
    IdentityIngestionEventReason,
    makeIdentityIngestionRejectedEvent,
    makeUnlRefreshSucceededEvent,
} from '@vhs-plus/facts';
import { fetchAndParseValidatorList, type ParsedUnlSnapshot, type ValidatorListPublisherConfig } from '@vhs-plus/xrpl';
import type { Logger } from '../../runtime/logger.ts';
import type { ScheduledTask, TaskContext } from '../../runtime/scheduler.ts';
import { httpUrlLogOrigin } from '../../runtime/url-log.ts';
import type { FactWriter } from '../../writer/writer.ts';
import type { ManifestCacheSink } from '../identity/accepted-manifest.ts';
import type { UnlStore, UnlStoreError } from './store.ts';

export type UnlFetchError = Error & { readonly reason: string };

export interface FetchUnlSnapshotsOptions extends ValidatorListPublisherConfig {
    readonly timeoutMs: number;
    readonly acceptedAt: Date;
    readonly signal: AbortSignal;
}

export type FetchUnlSnapshots = (
    opts: FetchUnlSnapshotsOptions,
) => Promise<Result<readonly ParsedUnlSnapshot[], UnlFetchError>>;

export interface UnlTaskDeps {
    readonly publishers: readonly ValidatorListPublisherConfig[];
    readonly intervalMs: number;
    readonly timeoutMs: number;
    readonly concurrency: number;
    readonly writer: FactWriter;
    readonly store: UnlStore;
    readonly signingKeys: ManifestCacheSink;
    readonly logger: Logger;
    readonly now: () => Date;
    readonly fetchUnlSnapshots?: FetchUnlSnapshots;
}

type SnapshotWriteOutcome = 'recorded' | 'rejected' | 'aborted';

export function createUnlTask(opts: UnlTaskDeps): ScheduledTask {
    return {
        name: 'unl-refresh',
        intervalMs: opts.intervalMs,
        runOnStart: opts.publishers.length > 0,
        run: (ctx) => runUnlRefresh(opts, ctx),
    };
}

async function runUnlRefresh(opts: UnlTaskDeps, ctx: TaskContext): Promise<void> {
    if (opts.publishers.length === 0) {
        return;
    }
    const fetchUnlSnapshots = opts.fetchUnlSnapshots ?? fetchAndParseValidatorList;
    const failures: unknown[] = [];
    const workers = opts.publishers.map(
        (publisher) => () => refreshPublisher(opts, ctx, publisher, fetchUnlSnapshots, failures),
    );
    await runLimited(workers, opts.concurrency);
    if (failures.length > 0) {
        throw new AggregateError(failures, 'unl refresh branches failed');
    }
}

async function refreshPublisher(
    opts: UnlTaskDeps,
    ctx: TaskContext,
    publisher: ValidatorListPublisherConfig,
    fetchUnlSnapshots: FetchUnlSnapshots,
    failures: unknown[],
): Promise<void> {
    const publisherLogId = publisher.name ?? httpUrlLogOrigin(publisher.uri);
    try {
        if (ctx.signal.aborted) {
            return;
        }
        const acceptedAt = opts.now();
        const parsed = await fetchUnlSnapshots({
            ...publisher,
            timeoutMs: opts.timeoutMs,
            acceptedAt,
            signal: ctx.signal,
        });
        if (ctx.signal.aborted) {
            return;
        }
        if (Result.isError(parsed)) {
            opts.logger.warn(
                {
                    module: 'unl',
                    err: parsed.error,
                    data: { publisher: publisherLogId, reason: parsed.error.reason },
                },
                'unl fetch failed',
            );
            opts.writer.enqueue(
                makeIdentityIngestionRejectedEvent({
                    observedAt: acceptedAt,
                    subject: publisher.uri,
                    reason: parsed.error.reason,
                }),
            );
            return;
        }
        let recordedSnapshots = 0;
        let acceptedEntryCount = 0;
        let storeRejected = false;
        for (const { snapshot, expired } of parsed.value) {
            if (ctx.signal.aborted) {
                return;
            }
            if (expired) {
                // An expired list is stale evidence, so it is a rejected fetch, not a flagged write: emit
                // the rejection event and skip both the store write and cache warming for this blob. Other
                // publishers, and fresh blobs in the same list, are unaffected.
                const reason = IdentityIngestionEventReason.unlExpiredWhenFetched;
                opts.logger.warn(
                    { module: 'unl', data: { publisher: publisherLogId, reason } },
                    'unl snapshot expired when fetched',
                );
                opts.writer.enqueue(
                    makeIdentityIngestionRejectedEvent({ observedAt: acceptedAt, subject: publisher.uri, reason }),
                );
                continue;
            }
            const outcome = await writeSnapshot(opts, snapshot, publisher.uri, publisherLogId, acceptedAt, ctx.signal);
            if (outcome === 'aborted') {
                return;
            }
            if (outcome === 'rejected') {
                storeRejected = true;
                continue;
            }
            recordedSnapshots++;
            acceptedEntryCount += snapshot.entries.length;
        }
        if (ctx.signal.aborted || storeRejected) {
            return;
        }
        if (parsed.value.length > 0 && recordedSnapshots === 0) {
            return;
        }
        opts.writer.enqueue(
            makeUnlRefreshSucceededEvent({
                observedAt: acceptedAt,
                subject: publisher.uri,
                count: acceptedEntryCount,
            }),
        );
    } catch (error) {
        if (ctx.signal.aborted) {
            return;
        }
        failures.push(error);
        opts.logger.error(
            { module: 'unl', err: error, data: { publisher: publisherLogId } },
            'unl publisher processing failed unexpectedly',
        );
    }
}

async function writeSnapshot(
    opts: UnlTaskDeps,
    snapshot: UnlSnapshotObservation,
    subject: string,
    publisherName: string,
    observedAt: Date,
    signal: AbortSignal,
): Promise<SnapshotWriteOutcome> {
    if (signal.aborted) {
        return 'aborted';
    }
    const written = await opts.store.recordPublisherUnlSnapshot(snapshot);
    if (signal.aborted) {
        return 'aborted';
    }
    if (Result.isError(written)) {
        const reason = storeFailureReason(written.error);
        opts.logger.error(
            { module: 'unl', err: written.error, data: { publisher: publisherName, reason } },
            'unl snapshot store failed',
        );
        opts.writer.enqueue(makeIdentityIngestionRejectedEvent({ observedAt, subject, reason }));
        return 'rejected';
    }
    opts.logger.info(
        {
            module: 'unl',
            data: {
                publisher: publisherName,
                snapshotSequence: snapshot.listSequence,
                entryCount: snapshot.entries.length,
            },
        },
        'unl snapshot recorded',
    );
    // Accept-then-warm, transactional flavor: Postgres returns only embedded manifests it accepted
    // or confirmed as exact replays. Rejected evidence can still leave membership persisted, but it
    // never reaches identity attribution.
    for (const manifest of written.value) {
        opts.signingKeys.applyManifest(manifest);
    }
    return 'recorded';
}

async function runLimited(tasks: readonly (() => Promise<void>)[], concurrency: number): Promise<void> {
    let next = 0;
    async function worker(): Promise<void> {
        while (next < tasks.length) {
            const task = tasks[next];
            next++;
            if (task !== undefined) {
                await task();
            }
        }
    }
    await Promise.all(Array.from({ length: Math.min(concurrency, tasks.length) }, () => worker()));
}

function storeFailureReason(error: UnlStoreError): string {
    // Both tags are permanent divergent-evidence conflicts for one publisher sequence; they must
    // not be reported as the transient unlStoreFailed, which reads as a retryable DB failure.
    if (error._tag === 'UnlSequenceConflict' || error._tag === 'PublisherManifestConflict') {
        return IdentityIngestionEventReason.unlSequenceConflict;
    }
    return IdentityIngestionEventReason.unlStoreFailed;
}
