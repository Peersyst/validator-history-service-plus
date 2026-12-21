import {
    FLAG_LEDGER_INTERVAL,
    Result,
    ledgerIndexToNumber,
    parseLedgerIndex,
    type LedgerIndex,
    type NegativeUnlSnapshotObservation,
} from '@vhs-plus/domain';
import {
    NegativeUnlReadRejectedReason,
    makeNegativeUnlReadRejectedEvent,
    makeNegativeUnlRefreshSucceededEvent,
} from '@vhs-plus/facts';
import { fetchNegativeUnlRpc, NegativeUnlRpcError, type NegativeUnlRpcSnapshot } from '@vhs-plus/xrpl';
import type { AgreedLedgerReader, AgreedLedgerSnapshot } from '../../runtime/agreed-ledger.ts';
import type { Logger } from '../../runtime/logger.ts';
import type { ScheduledTask, TaskContext } from '../../runtime/scheduler.ts';
import { sleepOrAbort } from '../../runtime/sleep.ts';
import { httpUrlLogOrigin } from '../../runtime/url-log.ts';
import type { FactWriter } from '../../writer/writer.ts';
import { collectPublicRpcResponses, firstSuccessfulAttempt } from '../rpc-pool.ts';
import type { NegativeUnlStore } from './store.ts';

export interface FetchNegativeUnlArgs {
    readonly url: string;
    readonly timeoutMs: number;
    readonly ledgerIndex: LedgerIndex;
    readonly signal?: AbortSignal;
}

export type FetchNegativeUnl = (
    args: FetchNegativeUnlArgs,
) => Promise<Result<NegativeUnlRpcSnapshot, NegativeUnlRpcError>>;

export interface NegativeUnlTaskDeps {
    readonly rpcUrls: readonly string[];
    readonly checkIntervalMs: number;
    readonly graceMs: number;
    readonly timeoutMs: number;
    readonly writer: FactWriter;
    readonly store: NegativeUnlStore;
    readonly agreedLedger: AgreedLedgerReader;
    readonly logger: Logger;
    readonly now: () => Date;
    readonly fetchNegativeUnl?: FetchNegativeUnl;
    readonly waitForRetry?: WaitForNegativeUnlRetry;
}

/** Cancellable delay dependency used between the two best-effort reads of one exact target. */
export type WaitForNegativeUnlRetry = (
    delayMs: number,
    opts: { readonly signal: AbortSignal },
) => Promise<'elapsed' | 'aborted'>;

export interface NegativeUnlRefreshTarget {
    readonly flagLedgerIndex: number;
    readonly targetLedgerIndex: LedgerIndex;
    readonly eligibleAt: Date;
    readonly dueAt: Date;
}

interface NegativeUnlTaskState {
    pendingTarget: NegativeUnlRefreshTarget | null;
    handledThroughTargetLedgerIndex: LedgerIndex | null;
    failedRunCount: number;
    nextRetryAtMs: number | null;
}

interface NegativeUnlPoolFailure {
    readonly lastInvalidUrl: string | null;
    readonly attemptCount: number;
}

type NegativeUnlPoolResult =
    | { readonly kind: 'success'; readonly url: string; readonly snapshot: NegativeUnlRpcSnapshot }
    | { readonly kind: 'failed'; readonly failure: NegativeUnlPoolFailure }
    | { readonly kind: 'aborted' };

const RETRY_DELAY_MS = 5_000;
const FAILED_RUN_BACKOFF_BASE_MS = 1_000;
const FAILED_RUN_BACKOFF_MAX_MS = 300_000;

export function createNegativeUnlTask(deps: NegativeUnlTaskDeps): ScheduledTask {
    if (!Number.isInteger(deps.graceMs) || deps.graceMs < 0) {
        throw new Error('graceMs must be a non-negative integer');
    }

    const state: NegativeUnlTaskState = {
        pendingTarget: null,
        handledThroughTargetLedgerIndex: null,
        failedRunCount: 0,
        nextRetryAtMs: null,
    };

    return {
        name: 'negative-unl-refresh',
        intervalMs: deps.checkIntervalMs,
        runOnStart: deps.rpcUrls.length > 0,
        run: (ctx) => runNegativeUnlRefresh(deps, state, ctx),
    };
}

async function runNegativeUnlRefresh(
    deps: NegativeUnlTaskDeps,
    state: NegativeUnlTaskState,
    ctx: TaskContext,
): Promise<void> {
    if (deps.rpcUrls.length === 0) {
        return;
    }

    const target = dueNegativeUnlTarget(state, deps.agreedLedger.currentAgreedLedger(), deps.now(), deps.graceMs);
    if (target === null) {
        return;
    }

    const first = await fetchExactTargetFromPool(deps, target, ctx.signal);
    if (first.kind === 'aborted') {
        return;
    }
    if (first.kind === 'success') {
        await recordSnapshot(deps, state, target, first.url, { ...first.snapshot, observedAt: deps.now() }, ctx.signal);
        return;
    }

    const waited = await (deps.waitForRetry ?? waitForNegativeUnlRetry)(RETRY_DELAY_MS, { signal: ctx.signal });
    if (waited === 'aborted' || ctx.signal.aborted) {
        return;
    }

    const second = await fetchExactTargetFromPool(deps, target, ctx.signal);
    if (second.kind === 'aborted') {
        return;
    }
    if (second.kind === 'success') {
        await recordSnapshot(
            deps,
            state,
            target,
            second.url,
            { ...second.snapshot, observedAt: deps.now() },
            ctx.signal,
        );
        return;
    }

    // Both best-effort passes failed. Keep the target pending but back off exponentially so a
    // denied or unavailable endpoint cannot generate warnings on every check. The backoff survives
    // newer targets and resets only after an endpoint answers. Only a durable snapshot marks this
    // target handled.
    const backoffMs = Math.min(FAILED_RUN_BACKOFF_BASE_MS * 2 ** state.failedRunCount, FAILED_RUN_BACKOFF_MAX_MS);
    state.failedRunCount += 1;
    state.nextRetryAtMs = deps.now().getTime() + backoffMs;
    const lastInvalidUrl = second.failure.lastInvalidUrl ?? first.failure.lastInvalidUrl;
    const attemptCount = first.failure.attemptCount + second.failure.attemptCount;
    deps.logger.warn(
        {
            module: 'negative-unl',
            data: { targetLedgerIndex: target.targetLedgerIndex, backoffMs, attemptCount },
        },
        'negative unl target unavailable after retry, backing off',
    );
    deps.writer.enqueue(
        makeNegativeUnlReadRejectedEvent({
            observedAt: deps.now(),
            subject: lastInvalidUrl,
            reason: NegativeUnlReadRejectedReason.targetUnavailableAfterRetry,
            ledgerIndex: targetLedgerIndex(target),
            count: attemptCount,
        }),
    );
}

async function fetchExactTargetFromPool(
    deps: NegativeUnlTaskDeps,
    target: NegativeUnlRefreshTarget,
    signal: AbortSignal,
): Promise<NegativeUnlPoolResult> {
    const fetchNegativeUnl = deps.fetchNegativeUnl ?? fetchNegativeUnlRpc;
    const expectedLedgerIndex = targetLedgerIndex(target);
    const attempts = await collectPublicRpcResponses({
        urls: deps.rpcUrls,
        timeoutMs: deps.timeoutMs,
        signal,
        stopAfterFirstSuccess: true,
        fetch: async (args) => {
            const result = await fetchNegativeUnl({ ...args, ledgerIndex: expectedLedgerIndex });
            if (Result.isError(result)) {
                return result;
            }
            if (result.value.ledgerIndex !== expectedLedgerIndex) {
                return Result.err(
                    new NegativeUnlRpcError(
                        'negative_unl_rpc_invalid',
                        'negative unl RPC returned a snapshot for a different target ledger',
                    ),
                );
            }
            return result;
        },
    });
    if (attempts.kind === 'aborted') {
        return { kind: 'aborted' };
    }

    const outcome = firstSuccessfulAttempt(attempts.attempts, {
        module: 'negative-unl',
        invalidReason: 'negative_unl_rpc_invalid',
        logger: deps.logger,
        failMessage: 'negative unl fetch failed',
        extraLogData: { targetLedgerIndex: target.targetLedgerIndex },
    });
    if (outcome.success !== null) {
        return { kind: 'success', url: outcome.success.url, snapshot: outcome.success.value };
    }
    return {
        kind: 'failed',
        failure: { lastInvalidUrl: outcome.lastInvalidUrl, attemptCount: attempts.attempts.length },
    };
}

function dueNegativeUnlTarget(
    state: NegativeUnlTaskState,
    current: AgreedLedgerSnapshot | null,
    now: Date,
    graceMs: number,
): NegativeUnlRefreshTarget | null {
    if (current === null) {
        return null;
    }

    const target = negativeUnlTargetFromAgreedLedger(current.ledgerIndex);
    if (target === null) {
        state.pendingTarget = null;
        return null;
    }
    if (
        state.handledThroughTargetLedgerIndex !== null &&
        target.targetLedgerIndex <= state.handledThroughTargetLedgerIndex
    ) {
        state.pendingTarget = null;
        return null;
    }
    if (state.pendingTarget?.targetLedgerIndex !== target.targetLedgerIndex) {
        const eligibleAt = cloneDate(current.observedAt);
        state.pendingTarget = {
            ...target,
            eligibleAt,
            dueAt: new Date(eligibleAt.getTime() + graceMs),
        };
    }
    if (state.pendingTarget === null) {
        return null;
    }
    if (current.ledgerIndex < state.pendingTarget.targetLedgerIndex) {
        return null;
    }
    if (now.getTime() < state.pendingTarget.dueAt.getTime()) {
        return null;
    }
    if (state.nextRetryAtMs !== null && now.getTime() < state.nextRetryAtMs) {
        return null;
    }
    return cloneNegativeUnlRefreshTarget(state.pendingTarget);
}

function negativeUnlTargetFromAgreedLedger(
    ledgerIndex: LedgerIndex,
): Pick<NegativeUnlRefreshTarget, 'flagLedgerIndex' | 'targetLedgerIndex'> | null {
    const flagLedgerIndex = Math.floor(ledgerIndex / FLAG_LEDGER_INTERVAL) * FLAG_LEDGER_INTERVAL;
    const targetLedgerIndex = parseLedgerIndex(flagLedgerIndex + 1);
    if (flagLedgerIndex <= 0 || Result.isError(targetLedgerIndex) || ledgerIndex < targetLedgerIndex.value) {
        return null;
    }
    return { flagLedgerIndex, targetLedgerIndex: targetLedgerIndex.value };
}

async function recordSnapshot(
    deps: NegativeUnlTaskDeps,
    state: NegativeUnlTaskState,
    target: NegativeUnlRefreshTarget,
    url: string,
    snapshot: NegativeUnlSnapshotObservation,
    signal: AbortSignal,
): Promise<void> {
    const ledgerIndex = ledgerIndexToNumber(snapshot.ledgerIndex);
    // An endpoint answered, so the failure backoff resets even if the store write below fails.
    state.failedRunCount = 0;
    state.nextRetryAtMs = null;

    if (signal.aborted) {
        return;
    }
    const written = await deps.store.recordNegativeUnlSnapshot(snapshot);
    if (signal.aborted) {
        return;
    }
    if (Result.isError(written)) {
        deps.logger.error(
            {
                module: 'negative-unl',
                err: written.error,
                data: {
                    endpoint: httpUrlLogOrigin(url),
                    ledgerIndex,
                    reason: NegativeUnlReadRejectedReason.storeFailed,
                },
            },
            'negative unl snapshot store failed',
        );
        deps.writer.enqueue(
            makeNegativeUnlReadRejectedEvent({
                observedAt: snapshot.observedAt,
                subject: url,
                reason: NegativeUnlReadRejectedReason.storeFailed,
                ledgerIndex: snapshot.ledgerIndex,
            }),
        );
        return;
    }

    markNegativeUnlTargetHandled(state, target.targetLedgerIndex);
    deps.logger.info(
        { module: 'negative-unl', data: { ledgerIndex, entryCount: snapshot.entries.length } },
        'negative unl snapshot recorded',
    );
    deps.writer.enqueue(
        makeNegativeUnlRefreshSucceededEvent({
            observedAt: snapshot.observedAt,
            subject: url,
            ledgerIndex: snapshot.ledgerIndex,
            count: snapshot.entries.length,
        }),
    );
}

function markNegativeUnlTargetHandled(state: NegativeUnlTaskState, targetLedgerIndexValue: LedgerIndex): void {
    if (
        state.handledThroughTargetLedgerIndex === null ||
        targetLedgerIndexValue > state.handledThroughTargetLedgerIndex
    ) {
        state.handledThroughTargetLedgerIndex = targetLedgerIndexValue;
    }
    if (state.pendingTarget?.targetLedgerIndex === targetLedgerIndexValue) {
        state.pendingTarget = null;
    }
}

function targetLedgerIndex(target: NegativeUnlRefreshTarget): LedgerIndex {
    return target.targetLedgerIndex;
}

function cloneNegativeUnlRefreshTarget(target: NegativeUnlRefreshTarget): NegativeUnlRefreshTarget {
    return {
        flagLedgerIndex: target.flagLedgerIndex,
        targetLedgerIndex: target.targetLedgerIndex,
        eligibleAt: cloneDate(target.eligibleAt),
        dueAt: cloneDate(target.dueAt),
    };
}

function cloneDate(value: Date): Date {
    return new Date(value.getTime());
}

async function waitForNegativeUnlRetry(
    delayMs: number,
    opts: { readonly signal: AbortSignal },
): Promise<'elapsed' | 'aborted'> {
    // sleepOrAbort resolves on both outcomes. The signal read afterwards keeps the dependency's
    // 'elapsed' | 'aborted' discriminator, since an abort is the only way the delay ends early.
    await sleepOrAbort(delayMs, opts.signal, { onAbort: 'resolve' });
    return opts.signal.aborted ? 'aborted' : 'elapsed';
}
