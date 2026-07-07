import { Result, ledgerIndexToNumber, type LedgerIndex, type NegativeUnlSnapshotObservation } from '@vhs-plus/domain';
import { NegativeUnlReadRejectedReason, makeNegativeUnlReadRejectedEvent } from '@vhs-plus/facts';
import { fetchNegativeUnlRpc } from '@vhs-plus/xrpl';
import type { Logger } from '../../runtime/logger.ts';
import type { ScheduledTask, TaskContext } from '../../runtime/scheduler.ts';
import type { FactWriter } from '../../writer/writer.ts';
import type { NegativeUnlStore } from './store.ts';

export type FetchNegativeUnl = typeof fetchNegativeUnlRpc;

export interface NegativeUnlTaskDeps {
    readonly rpcUrls: readonly string[];
    readonly intervalMs: number;
    readonly timeoutMs: number;
    readonly writer: FactWriter;
    readonly store: NegativeUnlStore;
    readonly logger: Logger;
    readonly now: () => Date;
    readonly fetchNegativeUnl?: FetchNegativeUnl;
}

interface NegativeUnlTaskState {
    lastAcceptedLedgerIndex: number | null;
}

export function createNegativeUnlTask(deps: NegativeUnlTaskDeps): ScheduledTask {
    const state: NegativeUnlTaskState = { lastAcceptedLedgerIndex: null };
    return {
        name: 'negative-unl-refresh',
        intervalMs: deps.intervalMs,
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

    const fetchNegativeUnl = deps.fetchNegativeUnl ?? fetchNegativeUnlRpc;
    let lastInvalidUrl: string | null = null;
    let lastStale: { readonly url: string; readonly ledgerIndex: LedgerIndex } | null = null;

    for (const url of deps.rpcUrls) {
        if (ctx.signal.aborted) {
            return;
        }

        const fetched = await fetchNegativeUnl({ url, timeoutMs: deps.timeoutMs, signal: ctx.signal });
        if (Result.isError(fetched)) {
            if (fetched.error.reason === 'negative_unl_rpc_invalid') {
                lastInvalidUrl = url;
            }
            deps.logger.warn(
                { module: 'negative-unl', err: fetched.error, data: { url, reason: fetched.error.reason } },
                'negative unl fetch failed',
            );
            continue;
        }

        // Stale guard. It is process-memory only: right after a restart a lagging server can briefly
        // close and reopen intervals, and the next fresh read converges. A stale answer is discarded
        // whole and the pool moves on, so one lagging-but-responsive server cannot freeze updates
        // while a healthy one sits behind it in the list.
        const fetchedLedgerIndex = ledgerIndexToNumber(fetched.value.ledgerIndex);
        if (state.lastAcceptedLedgerIndex !== null && fetchedLedgerIndex < state.lastAcceptedLedgerIndex) {
            lastStale = { url, ledgerIndex: fetched.value.ledgerIndex };
            deps.logger.warn(
                {
                    module: 'negative-unl',
                    data: { url, ledgerIndex: fetchedLedgerIndex, reason: NegativeUnlReadRejectedReason.staleRead },
                },
                'negative unl read is stale',
            );
            continue;
        }

        await recordSnapshot(deps, state, url, {
            ...fetched.value,
            observedAt: deps.now(),
        });
        return;
    }

    if (ctx.signal.aborted) {
        return;
    }

    // One event per failed run. A run where some server answered validly but behind the accepted
    // index reports stale_read (the pool had data, just not fresh), otherwise attribution falls to
    // the last server that answered garbage, and a fully unattributable run reports a null subject.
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
            count: deps.rpcUrls.length,
        }),
    );
}

async function recordSnapshot(
    deps: NegativeUnlTaskDeps,
    state: NegativeUnlTaskState,
    url: string,
    snapshot: NegativeUnlSnapshotObservation,
): Promise<void> {
    const ledgerIndex = ledgerIndexToNumber(snapshot.ledgerIndex);

    const written = await deps.store.recordNegativeUnlSnapshot(snapshot);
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

    state.lastAcceptedLedgerIndex = ledgerIndex;
    deps.logger.info(
        { module: 'negative-unl', data: { ledgerIndex, entryCount: snapshot.entries.length } },
        'negative unl snapshot recorded',
    );
}
