import {
    Result,
    ledgerHashToString,
    ledgerIndexToNumber,
    type CorroboratedLedgerBranch,
    type LedgerBranchKey,
    type LedgerClose,
    type LedgerHash,
    type LedgerIndex,
} from '@vhs-plus/domain';
import {
    fetchLedgerParentRpc,
    fetchValidatedLedgerCloseRpc,
    type LedgerParent,
    type LedgerParentRpcArgs,
    type LedgerParentRpcError,
    type ValidatedLedgerCloseRpcArgs,
    type ValidatedLedgerCloseRpcError,
    type ValidatedLedgerCloseRpcReason,
} from '@vhs-plus/xrpl';
import type { Logger } from '../../runtime/logger.ts';

const MAX_REPORTED_MISSING_LEDGER_INDEXES = 100;

// One scheduled enrichment run loads and attempts at most this many missing-parent branches, so a
// single run can never fetch or hold more than one bounded page.
const PARENT_ENRICHMENT_PAGE_LIMIT = 100;

export type FetchValidatedLedgerClose = (
    args: ValidatedLedgerCloseRpcArgs,
) => Promise<Result<LedgerClose, ValidatedLedgerCloseRpcError>>;

export type FetchLedgerParent = (args: LedgerParentRpcArgs) => Promise<Result<LedgerParent, LedgerParentRpcError>>;

/** Outcome of one narrow parent-hash fill, mirroring the persistence-layer fill result. */
export type ParentFillOutcome = 'filled' | 'unchanged' | 'conflict' | 'absent';

/** One keyset page of branch keys still missing a parent hash, plus the cycle bound and remaining flag. */
export interface LedgerBranchParentPage {
    readonly keys: readonly LedgerBranchKey[];
    readonly highWater: LedgerBranchKey | null;
    readonly moreInCycle: boolean;
}

export interface LedgerBackfillStore {
    recordCorroboratedLedgerBranches(branches: readonly CorroboratedLedgerBranch[]): Promise<void>;
    loadBranchesMissingParentHash(args: {
        readonly after: LedgerBranchKey | null;
        readonly through: LedgerBranchKey | null;
        readonly limit: number;
    }): Promise<LedgerBranchParentPage>;
    fillLedgerBranchParentHash(args: {
        readonly key: LedgerBranchKey;
        readonly parentHash: LedgerHash;
        readonly observedAt: Date;
    }): Promise<ParentFillOutcome>;
}

export type LedgerBackfillResult =
    | {
          readonly kind: 'completed';
          readonly indexesRequested: number;
          readonly branchesRecorded: number;
      }
    | {
          readonly kind: 'incomplete';
          readonly indexesRequested: number;
          readonly branchesRecorded: number;
          readonly missingLedgerIndexCount: number;
          readonly missingLedgerIndexes: readonly LedgerIndex[];
      }
    | { readonly kind: 'aborted' };

/** Outcome of one bounded parent-enrichment run, used only for compaction-side logging. */
export interface ParentEnrichmentSummary {
    readonly kind: 'idle' | 'attempted' | 'aborted' | 'load_failed';
    readonly attempted: number;
    readonly filled: number;
    readonly cycleComplete: boolean;
}

export interface LedgerBackfillService {
    backfillLedgerIndexes(indexes: readonly LedgerIndex[], signal: AbortSignal): Promise<LedgerBackfillResult>;
    /**
     * Attempt one bounded, fair page of missing parent hashes. Cancellation stops new work and drains fills
     * already handed to persistence before returning; scheduling state stays unchanged so replay is safe.
     */
    enrichMissingParentHashes(signal: AbortSignal): Promise<ParentEnrichmentSummary>;
}

export interface LedgerBackfillServiceDeps {
    readonly rpcUrls: readonly string[];
    readonly timeoutMs: number;
    readonly concurrency: number;
    readonly store: LedgerBackfillStore;
    readonly logger: Logger;
    readonly now: () => Date;
    readonly fetchLedgerClose?: FetchValidatedLedgerClose;
    readonly fetchLedgerParent?: FetchLedgerParent;
}

interface LedgerTargetState {
    readonly ledgerIndex: LedgerIndex;
    readonly votesByHash: Map<string, { count: number }>;
    readonly corroboratedBranches: CorroboratedLedgerBranch[];
    readonly failures: Array<{ readonly sourceOrdinal: number; readonly reason: ValidatedLedgerCloseRpcReason }>;
}

interface FetchTask {
    readonly target: LedgerTargetState;
    readonly url: string;
    readonly sourceOrdinal: number;
}

export function createLedgerBackfillService(deps: LedgerBackfillServiceDeps): LedgerBackfillService {
    assertServiceOptions(deps);
    const fetchLedgerClose = deps.fetchLedgerClose ?? fetchValidatedLedgerCloseRpc;
    const fetchLedgerParent = deps.fetchLedgerParent ?? fetchLedgerParentRpc;
    const threshold = Math.max(2, Math.ceil(deps.rpcUrls.length * 0.1));

    // In-memory scheduling state for bounded fair parent enrichment. These are NOT ledger facts: they are
    // never persisted, so fairness holds within one process lifetime and both reset on restart.
    let parentEnrichmentCursor: LedgerBranchKey | null = null;
    let parentEnrichmentHighWater: LedgerBranchKey | null = null;

    async function enrichMissingParentHashes(signal: AbortSignal): Promise<ParentEnrichmentSummary> {
        if (signal.aborted) {
            return { kind: 'aborted', attempted: 0, filled: 0, cycleComplete: false };
        }

        let page: LedgerBranchParentPage;
        try {
            page = await deps.store.loadBranchesMissingParentHash({
                after: parentEnrichmentCursor,
                through: parentEnrichmentHighWater,
                limit: PARENT_ENRICHMENT_PAGE_LIMIT,
            });
        } catch {
            // A load failure leaves the cursor and high-water untouched so the same cycle retries later.
            deps.logger.warn(
                { module: 'ledger-backfill', data: { step: 'parent-enrichment', reason: 'page_load_failed' } },
                'ledger parent enrichment page load failed',
            );
            return { kind: 'load_failed', attempted: 0, filled: 0, cycleComplete: false };
        }
        if (signal.aborted) {
            // Cancellation stops the page before any fill; do not advance scheduling state.
            return { kind: 'aborted', attempted: 0, filled: 0, cycleComplete: false };
        }

        if (page.keys.length === 0) {
            // An empty initial result is a no-op; an empty page inside a cycle completes and clears it,
            // because concurrent fills may have already removed the remaining rows.
            parentEnrichmentCursor = null;
            parentEnrichmentHighWater = null;
            return { kind: 'idle', attempted: 0, filled: 0, cycleComplete: true };
        }

        const pageResult = await enrichPage(page.keys, signal);
        if (signal.aborted) {
            // Cancellation stops new dispatch. Already-started fills have been awaited. Leave scheduling
            // state unchanged so the next call safely retries the page, including any idempotent replays.
            return { kind: 'aborted', ...pageResult, cycleComplete: false };
        }

        // Every target in this non-cancelled page reached an outcome, so advance regardless of which
        // targets succeeded. Advancing past attempted failures is what stops a permanently failing first
        // page from starving later rows.
        const lastKey = page.keys[page.keys.length - 1] ?? null;
        if (page.moreInCycle) {
            // Keep the fixed high-water mark so newly inserted ledgers wait for the next cycle.
            parentEnrichmentCursor = lastKey;
            parentEnrichmentHighWater = page.highWater;
            return { kind: 'attempted', ...pageResult, cycleComplete: false };
        }
        // Cycle finished: clear both so the next run opens a new cycle containing earlier failures and any
        // rows inserted after this cycle started.
        parentEnrichmentCursor = null;
        parentEnrichmentHighWater = null;
        return { kind: 'attempted', ...pageResult, cycleComplete: true };
    }

    async function enrichPage(
        keys: readonly LedgerBranchKey[],
        signal: AbortSignal,
    ): Promise<{ attempted: number; filled: number }> {
        let nextIndex = 0;
        let attempted = 0;
        let filled = 0;
        const runWorker = async (): Promise<void> => {
            while (!signal.aborted) {
                const key = keys[nextIndex];
                nextIndex += 1;
                if (key === undefined) return;
                attempted += 1;
                if (await enrichOneBranch(key, signal)) {
                    filled += 1;
                }
            }
        };
        // Reuse the existing concurrency bound. Each worker asks one branch's sources sequentially, so at
        // most `concurrency` exact-hash requests are in flight at once.
        const workerCount = Math.min(deps.concurrency, keys.length);
        await Promise.all(Array.from({ length: workerCount }, () => runWorker()));
        return { attempted, filled };
    }

    async function enrichOneBranch(key: LedgerBranchKey, signal: AbortSignal): Promise<boolean> {
        for (const [sourceIndex, url] of deps.rpcUrls.entries()) {
            if (signal.aborted) return false;

            let result: Awaited<ReturnType<FetchLedgerParent>>;
            try {
                result = await fetchLedgerParent({
                    url,
                    ledgerIndex: key.ledgerIndex,
                    ledgerHash: key.ledgerHash,
                    timeoutMs: deps.timeoutMs,
                    signal,
                });
            } catch {
                if (signal.aborted) return false;
                // This source threw; the target's attempt continues with the next source.
                continue;
            }
            if (signal.aborted) return false;
            if (Result.isError(result)) {
                deps.logger.debug(
                    {
                        module: 'ledger-backfill',
                        data: {
                            step: 'parent-enrichment',
                            ledgerIndex: ledgerIndexToNumber(key.ledgerIndex),
                            sourceOrdinal: sourceIndex + 1,
                            reason: result.error.reason,
                        },
                    },
                    'ledger parent source rejected',
                );
                continue;
            }

            // First valid matching response wins; stop asking further sources for this branch.
            try {
                const outcome = await deps.store.fillLedgerBranchParentHash({
                    key,
                    parentHash: result.value.parentHash,
                    observedAt: deps.now(),
                });
                return outcome === 'filled';
            } catch {
                if (signal.aborted) return false;
                // A fill failure is still this target's completed attempt: the row stays null and is retried.
                deps.logger.warn(
                    {
                        module: 'ledger-backfill',
                        data: {
                            step: 'parent-enrichment',
                            ledgerIndex: ledgerIndexToNumber(key.ledgerIndex),
                            reason: 'parent_fill_failed',
                        },
                    },
                    'ledger parent fill failed',
                );
                return false;
            }
        }
        // Every source rejected or failed; the target's attempt is complete and the row stays null.
        return false;
    }

    return {
        backfillLedgerIndexes: (indexes, signal) =>
            backfillLedgerIndexes({ deps, fetchLedgerClose, threshold, indexes, signal }),
        enrichMissingParentHashes,
    };
}

async function backfillLedgerIndexes(args: {
    readonly deps: LedgerBackfillServiceDeps;
    readonly fetchLedgerClose: FetchValidatedLedgerClose;
    readonly threshold: number;
    readonly indexes: readonly LedgerIndex[];
    readonly signal: AbortSignal;
}): Promise<LedgerBackfillResult> {
    if (args.signal.aborted) {
        return { kind: 'aborted' };
    }

    const targets = uniqueTargets(args.indexes);
    const tasks: FetchTask[] = targets.flatMap((target) =>
        args.deps.rpcUrls.map((url, sourceIndex) => ({ target, url, sourceOrdinal: sourceIndex + 1 })),
    );
    let nextTaskIndex = 0;

    const runWorker = async (): Promise<void> => {
        while (!args.signal.aborted) {
            const task = tasks[nextTaskIndex];
            nextTaskIndex += 1;
            if (task === undefined) return;

            let result: Awaited<ReturnType<FetchValidatedLedgerClose>>;
            try {
                result = await args.fetchLedgerClose({
                    url: task.url,
                    ledgerIndex: task.target.ledgerIndex,
                    timeoutMs: args.deps.timeoutMs,
                    signal: args.signal,
                });
            } catch {
                if (args.signal.aborted) return;
                task.target.failures.push({ sourceOrdinal: task.sourceOrdinal, reason: 'request_failed' });
                continue;
            }
            if (args.signal.aborted) return;

            if (Result.isError(result)) {
                task.target.failures.push({ sourceOrdinal: task.sourceOrdinal, reason: result.error.reason });
                continue;
            }
            if (ledgerIndexToNumber(result.value.ledgerIndex) !== ledgerIndexToNumber(task.target.ledgerIndex)) {
                task.target.failures.push({ sourceOrdinal: task.sourceOrdinal, reason: 'wrong_ledger_index' });
                continue;
            }

            recordVote(task.target, result.value, args.threshold, args.deps.now);
        }
    };

    const workerCount = Math.min(args.deps.concurrency, tasks.length);
    await Promise.all(Array.from({ length: workerCount }, () => runWorker()));
    if (args.signal.aborted) {
        return { kind: 'aborted' };
    }

    let branchesRecorded = 0;
    const missing: LedgerIndex[] = [];
    for (const target of targets) {
        if (args.signal.aborted) return { kind: 'aborted' };

        logFetchFailures(args.deps, target, args.deps.rpcUrls.length);
        if (target.corroboratedBranches.length === 0) {
            missing.push(target.ledgerIndex);
            args.deps.logger.warn(
                {
                    module: 'ledger-backfill',
                    data: {
                        ledgerIndex: ledgerIndexToNumber(target.ledgerIndex),
                        sourceCount: args.deps.rpcUrls.length,
                        threshold: args.threshold,
                        reason: 'quorum_not_reached',
                    },
                },
                'ledger backfill quorum not reached',
            );
            continue;
        }

        try {
            // One call contains every corroborated branch for this index, so one atomic INSERT records
            // the whole currently corroborated set rather than writing it branch-by-branch.
            await args.deps.store.recordCorroboratedLedgerBranches(target.corroboratedBranches);
        } catch {
            if (args.signal.aborted) return { kind: 'aborted' };
            missing.push(target.ledgerIndex);
            args.deps.logger.error(
                {
                    module: 'ledger-backfill',
                    data: {
                        ledgerIndex: ledgerIndexToNumber(target.ledgerIndex),
                        branchCount: target.corroboratedBranches.length,
                        reason: 'store_failed',
                    },
                },
                'ledger backfill store failed',
            );
            continue;
        }
        if (args.signal.aborted) return { kind: 'aborted' };
        branchesRecorded += target.corroboratedBranches.length;
    }

    if (missing.length === 0) {
        return { kind: 'completed', indexesRequested: targets.length, branchesRecorded };
    }
    return {
        kind: 'incomplete',
        indexesRequested: targets.length,
        branchesRecorded,
        missingLedgerIndexCount: missing.length,
        missingLedgerIndexes: missing.slice(0, MAX_REPORTED_MISSING_LEDGER_INDEXES),
    };
}

function uniqueTargets(indexes: readonly LedgerIndex[]): LedgerTargetState[] {
    const unique = new Map<number, LedgerTargetState>();
    for (const ledgerIndex of indexes) {
        const numeric = ledgerIndexToNumber(ledgerIndex);
        if (!unique.has(numeric)) {
            unique.set(numeric, {
                ledgerIndex,
                votesByHash: new Map(),
                corroboratedBranches: [],
                failures: [],
            });
        }
    }
    return Array.from(unique.values());
}

function recordVote(target: LedgerTargetState, close: LedgerClose, threshold: number, now: () => Date): void {
    const key = ledgerHashToString(close.ledgerHash);
    const vote = target.votesByHash.get(key) ?? { count: 0 };
    vote.count += 1;
    target.votesByHash.set(key, vote);
    if (vote.count === threshold) {
        // The response that crosses the threshold supplies this branch's retained metadata.
        target.corroboratedBranches.push({ ...close, firstCorroboratedAt: now() });
    }
}

function logFetchFailures(deps: LedgerBackfillServiceDeps, target: LedgerTargetState, sourceCount: number): void {
    for (const failure of target.failures) {
        deps.logger.warn(
            {
                module: 'ledger-backfill',
                data: {
                    ledgerIndex: ledgerIndexToNumber(target.ledgerIndex),
                    sourceOrdinal: failure.sourceOrdinal,
                    sourceCount,
                    reason: failure.reason,
                },
            },
            'ledger backfill source rejected',
        );
    }
}

function assertServiceOptions(deps: LedgerBackfillServiceDeps): void {
    if (deps.rpcUrls.length < 2) {
        throw new Error('ledger backfill requires at least two RPC sources');
    }
    const canonicalUrls = deps.rpcUrls.map((url) => {
        let parsed: URL;
        try {
            parsed = new URL(url);
        } catch {
            throw new Error('ledger backfill RPC sources must be HTTP or HTTPS URLs');
        }
        if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
            throw new Error('ledger backfill RPC sources must be HTTP or HTTPS URLs');
        }
        return parsed.toString();
    });
    if (new Set(canonicalUrls).size !== canonicalUrls.length) {
        throw new Error('ledger backfill RPC sources must be distinct');
    }
    if (!Number.isSafeInteger(deps.timeoutMs) || deps.timeoutMs <= 0) {
        throw new Error('ledger backfill timeoutMs must be a positive safe integer');
    }
    if (!Number.isSafeInteger(deps.concurrency) || deps.concurrency <= 0) {
        throw new Error('ledger backfill concurrency must be a positive safe integer');
    }
}
