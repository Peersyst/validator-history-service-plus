import { Result, type AmendmentFeatureSnapshotObservation } from '@vhs-plus/domain';
import { AmendmentRefreshRejectedReason, makeAmendmentRefreshRejectedEvent } from '@vhs-plus/facts';
import { fetchFeatureRpc } from '@vhs-plus/xrpl';
import type { Logger } from '../../runtime/logger.ts';
import type { ScheduledTask, TaskContext } from '../../runtime/scheduler.ts';
import type { FactWriter } from '../../writer/writer.ts';
import type { AmendmentStore } from './store.ts';

export type FetchFeatures = typeof fetchFeatureRpc;

export interface AmendmentRefreshTaskDeps {
    readonly rpcUrls: readonly string[];
    readonly intervalMs: number;
    readonly timeoutMs: number;
    readonly writer: FactWriter;
    readonly store: AmendmentStore;
    readonly logger: Logger;
    readonly now: () => Date;
    readonly fetchFeatures?: FetchFeatures;
}

export function createAmendmentRefreshTask(deps: AmendmentRefreshTaskDeps): ScheduledTask {
    return {
        name: 'amendment-refresh',
        intervalMs: deps.intervalMs,
        runOnStart: deps.rpcUrls.length > 0,
        run: (ctx) => runAmendmentRefresh(deps, ctx),
    };
}

async function runAmendmentRefresh(deps: AmendmentRefreshTaskDeps, ctx: TaskContext): Promise<void> {
    if (deps.rpcUrls.length === 0) {
        return;
    }

    const fetchFeatures = deps.fetchFeatures ?? fetchFeatureRpc;
    let lastInvalidUrl: string | null = null;

    for (const url of deps.rpcUrls) {
        if (ctx.signal.aborted) {
            return;
        }

        const fetched = await fetchFeatures({ url, timeoutMs: deps.timeoutMs, signal: ctx.signal });
        if (Result.isError(fetched)) {
            if (fetched.error.reason === 'feature_rpc_invalid') {
                lastInvalidUrl = url;
            }
            deps.logger.warn(
                { module: 'amendments', err: fetched.error, data: { url, reason: fetched.error.reason } },
                'amendment feature fetch failed',
            );
            continue;
        }

        if (ctx.signal.aborted) {
            return;
        }

        await recordSnapshot(deps, url, { observedAt: deps.now(), amendments: fetched.value });
        return;
    }

    if (ctx.signal.aborted) {
        return;
    }

    deps.writer.enqueue(
        makeAmendmentRefreshRejectedEvent({
            observedAt: deps.now(),
            subject: lastInvalidUrl,
            reason:
                lastInvalidUrl === null
                    ? AmendmentRefreshRejectedReason.fetchFailed
                    : AmendmentRefreshRejectedReason.responseInvalid,
            count: deps.rpcUrls.length,
        }),
    );
}

async function recordSnapshot(
    deps: AmendmentRefreshTaskDeps,
    url: string,
    snapshot: AmendmentFeatureSnapshotObservation,
): Promise<void> {
    const written = await deps.store.recordFeatureSnapshot(snapshot);
    if (Result.isError(written)) {
        deps.logger.error(
            {
                module: 'amendments',
                err: written.error,
                data: { url, reason: AmendmentRefreshRejectedReason.storeFailed },
            },
            'amendment feature snapshot store failed',
        );
        deps.writer.enqueue(
            makeAmendmentRefreshRejectedEvent({
                observedAt: snapshot.observedAt,
                subject: url,
                reason: AmendmentRefreshRejectedReason.storeFailed,
            }),
        );
        return;
    }

    deps.logger.info(
        { module: 'amendments', data: { url, amendmentCount: snapshot.amendments.length } },
        'amendment feature snapshot recorded',
    );
}
