import { Result, type AmendmentFeatureObservation, type AmendmentFeatureSnapshotObservation } from '@vhs-plus/domain';
import {
    AmendmentRefreshRejectedReason,
    makeAmendmentRefreshRejectedEvent,
    makeAmendmentRefreshSucceededEvent,
} from '@vhs-plus/facts';
import { collectPublicRpcResponses, fetchFeatureRpc, type FeatureRpcError } from '@vhs-plus/xrpl';
import type { Logger } from '../../runtime/logger.ts';
import type { ScheduledTask, TaskContext } from '../../runtime/scheduler.ts';
import type { FactWriter } from '../../writer/writer.ts';
import type { AmendmentStore } from './store.ts';

export interface FetchFeaturesArgs {
    readonly url: string;
    readonly timeoutMs: number;
    readonly signal?: AbortSignal;
}

export type FetchFeatures = (
    args: FetchFeaturesArgs,
) => Promise<Result<readonly AmendmentFeatureObservation[], FeatureRpcError>>;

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

    const attempts = await collectPublicRpcResponses({
        urls: deps.rpcUrls,
        timeoutMs: deps.timeoutMs,
        signal: ctx.signal,
        fetch: deps.fetchFeatures ?? fetchFeatureRpc,
        stopAfterFirstSuccess: true,
    });
    if (attempts.kind === 'aborted') {
        return;
    }

    let lastInvalidUrl: string | null = null;
    for (const attempt of attempts.attempts) {
        if (Result.isError(attempt.result)) {
            if (attempt.result.error.reason === 'feature_rpc_invalid') {
                lastInvalidUrl = attempt.url;
            }
            deps.logger.warn(
                {
                    module: 'amendments',
                    err: attempt.result.error,
                    data: { url: attempt.url, reason: attempt.result.error.reason },
                },
                'amendment feature fetch failed',
            );
            continue;
        }

        await recordSnapshot(
            deps,
            attempt.url,
            { observedAt: deps.now(), amendments: attempt.result.value },
            ctx.signal,
        );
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
            count: attempts.attempts.length,
        }),
    );
}

async function recordSnapshot(
    deps: AmendmentRefreshTaskDeps,
    url: string,
    snapshot: AmendmentFeatureSnapshotObservation,
    signal: AbortSignal,
): Promise<void> {
    if (signal.aborted) {
        return;
    }
    const written = await deps.store.recordFeatureSnapshot(snapshot);
    if (signal.aborted) {
        return;
    }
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
    deps.writer.enqueue(
        makeAmendmentRefreshSucceededEvent({
            observedAt: snapshot.observedAt,
            subject: url,
            count: snapshot.amendments.length,
        }),
    );
}
