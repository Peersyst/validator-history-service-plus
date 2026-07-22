import { Result } from '@vhs-plus/domain';
import {
    makeUnlProbeResultEvent,
    UnlProbeOutcome,
    type UnlProbeOutcome as UnlProbeOutcomeValue,
} from '@vhs-plus/facts';
import {
    fetchAndParseValidatorList,
    raceOperationWithSignal as raceOperation,
    type ParsedUnlSnapshot,
    type ValidatorListFetchReason,
    type ValidatorListPublisherConfig,
} from '@vhs-plus/xrpl';
import type { Logger } from '../../runtime/logger.ts';
import type { ScheduledTask, TaskContext } from '../../runtime/scheduler.ts';
import { httpUrlLogOrigin } from '../../runtime/url-log.ts';
import type { FactWriter } from '../../writer/writer.ts';
import type { ManifestCacheSink } from '../identity/accepted-manifest.ts';
import type { UnlStore } from './store.ts';

export type UnlFetchReason = ValidatorListFetchReason;

export type UnlFetchError = Error & { readonly reason: UnlFetchReason };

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

interface ProcessedSnapshots {
    readonly outcome: typeof UnlProbeOutcome.success | typeof UnlProbeOutcome.expiry | typeof UnlProbeOutcome.store;
    readonly acceptedEntryCount: number;
}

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
    // A queued branch cancelled before this point never started its GET and therefore has no result.
    if (ctx.signal.aborted) return;

    const publisherLogId = publisher.name ?? httpUrlLogOrigin(publisher.uri);
    const attemptStartedAt = opts.now();
    let outcome: UnlProbeOutcomeValue;
    let acceptedEntryCount = 0;
    let branchFailure: unknown;

    try {
        // Branch start is immediately before invoking the GET adapter, after leaving the concurrency queue.
        const fetched = await raceOperation(
            fetchUnlSnapshots({
                ...publisher,
                timeoutMs: opts.timeoutMs,
                acceptedAt: attemptStartedAt,
                signal: ctx.signal,
            }),
            ctx.signal,
        );
        if (fetched.kind === 'aborted') {
            outcome = UnlProbeOutcome.cancel;
        } else if (Result.isError(fetched.value)) {
            outcome = fetched.value.error.reason;
            opts.logger.warn(
                {
                    module: 'unl',
                    err: fetched.value.error,
                    data: { publisher: publisherLogId, reason: outcome },
                },
                'unl probe failed',
            );
        } else {
            const processed = await processSnapshots(opts, fetched.value.value, publisherLogId, ctx.signal);
            outcome = processed.outcome;
            acceptedEntryCount = processed.acceptedEntryCount;
        }
    } catch (error: unknown) {
        if (ctx.signal.aborted) {
            outcome = UnlProbeOutcome.cancel;
        } else {
            outcome = UnlProbeOutcome.internal;
            branchFailure = error;
            opts.logger.error(
                { module: 'unl', err: error, data: { publisher: publisherLogId, reason: outcome } },
                'unl publisher processing failed unexpectedly',
            );
        }
    }

    // Caller cancellation has the highest precedence, including cancellation observed after the last
    // external operation but before the one canonical result is enqueued.
    if (ctx.signal.aborted) outcome = UnlProbeOutcome.cancel;

    try {
        opts.writer.enqueue(
            outcome === UnlProbeOutcome.success
                ? makeUnlProbeResultEvent({
                      observedAt: attemptStartedAt,
                      subject: publisher.uri,
                      outcome,
                      count: acceptedEntryCount,
                  })
                : makeUnlProbeResultEvent({ observedAt: attemptStartedAt, subject: publisher.uri, outcome }),
        );
    } catch (error: unknown) {
        failures.push(error);
        opts.logger.error(
            { module: 'unl', err: error, data: { publisher: publisherLogId, reason: outcome } },
            'unl probe result enqueue failed',
        );
        return;
    }
    if (branchFailure !== undefined) failures.push(branchFailure);
}

async function processSnapshots(
    opts: UnlTaskDeps,
    snapshots: readonly ParsedUnlSnapshot[],
    publisherLogId: string,
    signal: AbortSignal,
): Promise<ProcessedSnapshots> {
    let acceptedEntryCount = 0;
    let sawExpiry = false;
    let sawStoreFailure = false;

    for (const { snapshot, expired } of snapshots) {
        if (signal.aborted) return { outcome: UnlProbeOutcome.store, acceptedEntryCount };
        if (expired) {
            sawExpiry = true;
            opts.logger.warn(
                { module: 'unl', data: { publisher: publisherLogId, reason: UnlProbeOutcome.expiry } },
                'unl snapshot expired when fetched',
            );
            continue;
        }

        const written = await raceOperation(opts.store.recordPublisherUnlSnapshot(snapshot), signal);
        if (written.kind === 'aborted') {
            // The caller applies cancellation precedence before finalization. A late store settlement is
            // observed by raceOperation but cannot warm caches or emit another result.
            return { outcome: UnlProbeOutcome.store, acceptedEntryCount };
        }
        if (signal.aborted) return { outcome: UnlProbeOutcome.store, acceptedEntryCount };
        if (Result.isError(written.value)) {
            sawStoreFailure = true;
            opts.logger.error(
                {
                    module: 'unl',
                    err: written.value.error,
                    data: { publisher: publisherLogId, reason: UnlProbeOutcome.store },
                },
                'unl snapshot store failed',
            );
            continue;
        }

        // Accept then warm. Only manifests the transactional store accepted or confirmed as exact
        // replays reach identity attribution. A cache exception is an internal branch failure.
        for (const manifest of written.value.value) {
            opts.signingKeys.applyManifest(manifest);
        }
        acceptedEntryCount += snapshot.entries.length;
        opts.logger.info(
            {
                module: 'unl',
                data: {
                    publisher: publisherLogId,
                    snapshotSequence: snapshot.listSequence,
                    entryCount: snapshot.entries.length,
                },
            },
            'unl snapshot recorded',
        );
    }

    if (sawStoreFailure) return { outcome: UnlProbeOutcome.store, acceptedEntryCount };
    if (sawExpiry) return { outcome: UnlProbeOutcome.expiry, acceptedEntryCount };
    return { outcome: UnlProbeOutcome.success, acceptedEntryCount };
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
