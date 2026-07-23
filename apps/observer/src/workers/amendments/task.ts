import { Result, type AmendmentFeatureObservation, type AmendmentFeatureSnapshotObservation } from '@vhs-plus/domain';
import {
    AmendmentRefreshRejectedReason,
    makeAmendmentRefreshRejectedEvent,
    makeAmendmentRefreshSucceededEvent,
} from '@vhs-plus/facts';
import { fetchAmendmentRpc, type AmendmentRpcError } from '@vhs-plus/xrpl';
import type { Logger } from '../../runtime/logger.ts';
import type { ScheduledTask, TaskContext } from '../../runtime/scheduler.ts';
import { httpUrlLogOrigin } from '../../runtime/url-log.ts';
import type { FactWriter } from '../../writer/writer.ts';
import { collectPublicRpcResponses, firstSuccessfulAttempt } from '../rpc-pool.ts';
import type { AmendmentStore } from './store.ts';

export interface FetchAmendmentsArgs {
    readonly url: string;
    readonly timeoutMs: number;
    readonly signal?: AbortSignal;
}

export type FetchAmendments = (
    args: FetchAmendmentsArgs,
) => Promise<Result<readonly AmendmentFeatureObservation[], AmendmentRpcError>>;

export interface AmendmentRefreshTaskDeps {
    readonly rpcUrls: readonly string[];
    readonly intervalMs: number;
    readonly timeoutMs: number;
    readonly writer: FactWriter;
    readonly store: AmendmentStore;
    readonly logger: Logger;
    readonly now: () => Date;
    readonly fetchAmendments?: FetchAmendments;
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
        fetch: deps.fetchAmendments ?? fetchAmendmentRpc,
        stopAfterFirstSuccess: true,
    });
    if (attempts.kind === 'aborted') {
        return;
    }

    const outcome = firstSuccessfulAttempt(attempts.attempts, {
        module: 'amendments',
        invalidReason: 'amendment_rpc_invalid',
        logger: deps.logger,
        failMessage: 'amendment state fetch failed',
    });
    if (outcome.success !== null) {
        await recordSnapshot(
            deps,
            outcome.success.url,
            { observedAt: deps.now(), amendments: outcome.success.value },
            ctx.signal,
        );
        return;
    }

    deps.writer.enqueue(
        makeAmendmentRefreshRejectedEvent({
            observedAt: deps.now(),
            subject: outcome.lastInvalidUrl,
            reason:
                outcome.lastInvalidUrl === null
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
                data: { endpoint: httpUrlLogOrigin(url), reason: AmendmentRefreshRejectedReason.storeFailed },
            },
            'amendment state snapshot store failed',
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
        {
            module: 'amendments',
            data: { endpoint: httpUrlLogOrigin(url), amendmentCount: snapshot.amendments.length },
        },
        'amendment state snapshot recorded',
    );
    deps.writer.enqueue(
        makeAmendmentRefreshSucceededEvent({
            observedAt: snapshot.observedAt,
            subject: url,
            count: snapshot.amendments.length,
        }),
    );
}
