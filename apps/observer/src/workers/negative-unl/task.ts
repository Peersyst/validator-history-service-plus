import {
    FLAG_LEDGER_INTERVAL,
    Result,
    ledgerIndexToNumber,
    type LedgerIndex,
    type NegativeUnlSnapshotObservation,
} from '@vhs-plus/domain';
import {
    NegativeUnlReadRejectedReason,
    makeNegativeUnlReadRejectedEvent,
    makeNegativeUnlRefreshSucceededEvent,
} from '@vhs-plus/facts';
import {
    collectPublicRpcResponses,
    fetchNegativeUnlRpc,
    type NegativeUnlRpcError,
    type NegativeUnlRpcSnapshot,
} from '@vhs-plus/xrpl';
import type { AgreedLedgerReader, AgreedLedgerSnapshot } from '../../runtime/agreed-ledger.ts';
import type { Logger } from '../../runtime/logger.ts';
import type { ScheduledTask, TaskContext } from '../../runtime/scheduler.ts';
import type { FactWriter } from '../../writer/writer.ts';
import type { NegativeUnlStore } from './store.ts';

export interface FetchNegativeUnlArgs {
    readonly url: string;
    readonly timeoutMs: number;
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
}

export interface NegativeUnlRefreshTarget {
    readonly flagLedgerIndex: number;
    readonly targetLedgerIndex: number;
    readonly eligibleAt: Date;
    readonly dueAt: Date;
}

interface NegativeUnlCandidate {
    readonly url: string;
    readonly snapshot: Omit<NegativeUnlSnapshotObservation, 'observedAt'>;
    readonly ledgerIndex: number;
}

interface PendingNegativeUnlTarget extends NegativeUnlRefreshTarget {
    readonly attempted: boolean;
}

interface NegativeUnlTaskState {
    pendingTarget: PendingNegativeUnlTarget | null;
    completedThroughTargetLedgerIndex: number | null;
}

export function createNegativeUnlTask(deps: NegativeUnlTaskDeps): ScheduledTask {
    if (!Number.isInteger(deps.graceMs) || deps.graceMs < 0) {
        throw new Error('graceMs must be a non-negative integer');
    }

    const state: NegativeUnlTaskState = {
        pendingTarget: null,
        completedThroughTargetLedgerIndex: null,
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

    const attempts = await collectPublicRpcResponses({
        urls: deps.rpcUrls,
        timeoutMs: deps.timeoutMs,
        signal: ctx.signal,
        fetch: deps.fetchNegativeUnl ?? fetchNegativeUnlRpc,
    });
    if (attempts.kind === 'aborted') {
        return;
    }

    const candidates: NegativeUnlCandidate[] = [];
    let lastInvalidUrl: string | null = null;
    let lastStale: { readonly url: string; readonly ledgerIndex: LedgerIndex } | null = null;

    for (const attempt of attempts.attempts) {
        if (Result.isError(attempt.result)) {
            if (attempt.result.error.reason === 'negative_unl_rpc_invalid') {
                lastInvalidUrl = attempt.url;
            }
            deps.logger.warn(
                {
                    module: 'negative-unl',
                    err: attempt.result.error,
                    data: { url: attempt.url, reason: attempt.result.error.reason },
                },
                'negative unl fetch failed',
            );
            continue;
        }

        const fetchedLedgerIndex = ledgerIndexToNumber(attempt.result.value.ledgerIndex);
        if (fetchedLedgerIndex < target.targetLedgerIndex) {
            lastStale = { url: attempt.url, ledgerIndex: attempt.result.value.ledgerIndex };
            deps.logger.warn(
                {
                    module: 'negative-unl',
                    data: {
                        url: attempt.url,
                        ledgerIndex: fetchedLedgerIndex,
                        targetLedgerIndex: target.targetLedgerIndex,
                        reason: NegativeUnlReadRejectedReason.staleRead,
                    },
                },
                'negative unl read is below the target ledger',
            );
            continue;
        }

        candidates.push({ url: attempt.url, snapshot: attempt.result.value, ledgerIndex: fetchedLedgerIndex });
    }

    if (ctx.signal.aborted) {
        return;
    }

    const selected = chooseHighestLedgerCandidate(candidates);
    if (selected !== null) {
        await recordSnapshot(
            deps,
            state,
            target,
            selected.url,
            {
                ...selected.snapshot,
                observedAt: deps.now(),
            },
            ctx.signal,
        );
        return;
    }

    // One event per failed run. A run where some server answered below the target ledger reports
    // stale_read (the pool had data, just not target-fresh), otherwise attribution falls to the last
    // server that answered garbage, and a fully unattributable run reports a null subject.
    if (lastStale !== null) {
        deps.writer.enqueue(
            makeNegativeUnlReadRejectedEvent({
                observedAt: deps.now(),
                subject: lastStale.url,
                reason: NegativeUnlReadRejectedReason.staleRead,
                ledgerIndex: lastStale.ledgerIndex,
            }),
        );
        return;
    }
    deps.writer.enqueue(
        makeNegativeUnlReadRejectedEvent({
            observedAt: deps.now(),
            subject: lastInvalidUrl,
            reason:
                lastInvalidUrl === null
                    ? NegativeUnlReadRejectedReason.fetchFailed
                    : NegativeUnlReadRejectedReason.responseInvalid,
            count: attempts.attempts.length,
        }),
    );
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

    if (state.pendingTarget?.attempted === true && !targetIsCompleted(state, state.pendingTarget.targetLedgerIndex)) {
        return dueAttemptedNegativeUnlTarget(state.pendingTarget, current, now);
    }

    const target = negativeUnlTargetFromAgreedLedger(current.ledgerIndex);
    if (target === null) {
        state.pendingTarget = null;
        return null;
    }
    if (targetIsCompleted(state, target.targetLedgerIndex)) {
        state.pendingTarget = null;
        return null;
    }
    if (state.pendingTarget?.targetLedgerIndex !== target.targetLedgerIndex) {
        const eligibleAt = cloneDate(current.observedAt);
        state.pendingTarget = {
            ...target,
            eligibleAt,
            dueAt: new Date(eligibleAt.getTime() + graceMs),
            attempted: false,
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
    state.pendingTarget = { ...state.pendingTarget, attempted: true };
    return cloneNegativeUnlRefreshTarget(state.pendingTarget);
}

function dueAttemptedNegativeUnlTarget(
    pendingTarget: PendingNegativeUnlTarget,
    current: AgreedLedgerSnapshot,
    now: Date,
): NegativeUnlRefreshTarget | null {
    if (current.ledgerIndex < pendingTarget.targetLedgerIndex) {
        return null;
    }
    if (now.getTime() < pendingTarget.dueAt.getTime()) {
        return null;
    }
    return cloneNegativeUnlRefreshTarget(pendingTarget);
}

function targetIsCompleted(state: NegativeUnlTaskState, targetLedgerIndex: number): boolean {
    return (
        state.completedThroughTargetLedgerIndex !== null && targetLedgerIndex <= state.completedThroughTargetLedgerIndex
    );
}

function negativeUnlTargetFromAgreedLedger(
    ledgerIndex: number,
): Pick<NegativeUnlRefreshTarget, 'flagLedgerIndex' | 'targetLedgerIndex'> | null {
    const flagLedgerIndex = Math.floor(ledgerIndex / FLAG_LEDGER_INTERVAL) * FLAG_LEDGER_INTERVAL;
    const targetLedgerIndex = flagLedgerIndex + 1;
    if (flagLedgerIndex <= 0 || ledgerIndex < targetLedgerIndex) {
        return null;
    }
    return { flagLedgerIndex, targetLedgerIndex };
}

function chooseHighestLedgerCandidate(candidates: readonly NegativeUnlCandidate[]): NegativeUnlCandidate | null {
    let selected: NegativeUnlCandidate | null = null;
    for (const candidate of candidates) {
        if (selected === null || candidate.ledgerIndex > selected.ledgerIndex) {
            selected = candidate;
        }
    }
    return selected;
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
                data: { url, ledgerIndex, reason: NegativeUnlReadRejectedReason.storeFailed },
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

    markNegativeUnlTargetComplete(state, target, ledgerIndex);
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

function markNegativeUnlTargetComplete(
    state: NegativeUnlTaskState,
    target: NegativeUnlRefreshTarget,
    snapshotLedgerIndex: number,
): void {
    const coveredTargetLedgerIndex = completedTargetLedgerForSnapshot(snapshotLedgerIndex) ?? target.targetLedgerIndex;
    const completedThroughTargetLedgerIndex = Math.max(target.targetLedgerIndex, coveredTargetLedgerIndex);
    if (
        state.completedThroughTargetLedgerIndex === null ||
        completedThroughTargetLedgerIndex > state.completedThroughTargetLedgerIndex
    ) {
        state.completedThroughTargetLedgerIndex = completedThroughTargetLedgerIndex;
    }
    if (
        state.pendingTarget !== null &&
        state.pendingTarget.targetLedgerIndex <= state.completedThroughTargetLedgerIndex
    ) {
        state.pendingTarget = null;
    }
}

function completedTargetLedgerForSnapshot(ledgerIndex: number): number | null {
    const flagLedgerIndex = Math.floor((ledgerIndex - 1) / FLAG_LEDGER_INTERVAL) * FLAG_LEDGER_INTERVAL;
    if (flagLedgerIndex <= 0) {
        return null;
    }
    return flagLedgerIndex + 1;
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
