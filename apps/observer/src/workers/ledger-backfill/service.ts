import {
    Result,
    ledgerHashToString,
    ledgerIndexToNumber,
    type CorroboratedLedgerBranch,
    type LedgerClose,
    type LedgerIndex,
} from '@vhs-plus/domain';
import {
    fetchValidatedLedgerCloseRpc,
    type ValidatedLedgerCloseRpcArgs,
    type ValidatedLedgerCloseRpcError,
    type ValidatedLedgerCloseRpcReason,
} from '@vhs-plus/xrpl';
import type { Logger } from '../../runtime/logger.ts';
import { ledgerBranchCorroborationThreshold, ledgerBranchKey } from '../ledger-branch-key.ts';

const MAX_REPORTED_MISSING_LEDGER_INDEXES = 100;
const MAX_LOGGED_MISSING_LEDGER_INDEXES = 10;
const MAX_LOGGED_SOURCE_FAILURE_COUNTS = 10;

export type FetchValidatedLedgerClose = (
    args: ValidatedLedgerCloseRpcArgs,
) => Promise<Result<LedgerClose, ValidatedLedgerCloseRpcError>>;

export interface LedgerBackfillStore {
    recordCorroboratedLedgerBranches(branches: readonly CorroboratedLedgerBranch[]): Promise<void>;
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

export interface LedgerBackfillService {
    backfillLedgerIndexes(indexes: readonly LedgerIndex[], signal: AbortSignal): Promise<LedgerBackfillResult>;
}

export interface LedgerBackfillServiceDeps {
    readonly rpcUrls: readonly string[];
    readonly timeoutMs: number;
    readonly concurrency: number;
    readonly store: LedgerBackfillStore;
    readonly logger: Logger;
    readonly now: () => Date;
    readonly fetchLedgerClose?: FetchValidatedLedgerClose;
}

interface LedgerTargetState {
    readonly ledgerIndex: LedgerIndex;
    readonly votesByBranch: Map<string, { readonly close: LedgerClose; count: number }>;
    readonly corroboratedBranchByHash: Map<string, CorroboratedLedgerBranch | null>;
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
    const threshold = ledgerBranchCorroborationThreshold(deps.rpcUrls.length);

    return {
        backfillLedgerIndexes: (indexes, signal) =>
            backfillLedgerIndexes({ deps, fetchLedgerClose, threshold, indexes, signal }),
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
    const quorumMissing: LedgerIndex[] = [];
    for (const target of targets) {
        if (args.signal.aborted) return { kind: 'aborted' };

        const branches = corroboratedBranches(target);
        if (branches.length === 0) {
            missing.push(target.ledgerIndex);
            quorumMissing.push(target.ledgerIndex);
            continue;
        }

        try {
            // One call contains every corroborated branch for this index, so one atomic INSERT records
            // the whole currently corroborated set rather than writing it branch-by-branch.
            await args.deps.store.recordCorroboratedLedgerBranches(branches);
        } catch {
            if (args.signal.aborted) return { kind: 'aborted' };
            missing.push(target.ledgerIndex);
            args.deps.logger.error(
                {
                    module: 'ledger-backfill',
                    data: {
                        ledgerIndex: ledgerIndexToNumber(target.ledgerIndex),
                        branchCount: branches.length,
                        reason: 'store_failed',
                    },
                },
                'ledger backfill store failed',
            );
            continue;
        }
        if (args.signal.aborted) return { kind: 'aborted' };
        branchesRecorded += branches.length;
    }

    logRunDegradation(args.deps, targets, quorumMissing, args.threshold);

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
                votesByBranch: new Map(),
                corroboratedBranchByHash: new Map(),
                failures: [],
            });
        }
    }
    return Array.from(unique.values());
}

function recordVote(target: LedgerTargetState, close: LedgerClose, threshold: number, now: () => Date): void {
    const key = ledgerBranchKey(close);
    const vote = target.votesByBranch.get(key) ?? { close, count: 0 };
    vote.count += 1;
    target.votesByBranch.set(key, vote);
    if (vote.count === threshold) {
        const hash = ledgerHashToString(vote.close.ledgerHash);
        const existing = target.corroboratedBranchByHash.get(hash);
        if (!target.corroboratedBranchByHash.has(hash)) {
            target.corroboratedBranchByHash.set(hash, { ...vote.close, firstCorroboratedAt: now() });
            return;
        }
        if (existing !== null && existing !== undefined && ledgerBranchKey(existing) !== key) {
            target.corroboratedBranchByHash.set(hash, null);
        }
    }
}

function corroboratedBranches(target: LedgerTargetState): CorroboratedLedgerBranch[] {
    return [...target.corroboratedBranchByHash.values()].flatMap((branch) => (branch === null ? [] : [branch]));
}

function logRunDegradation(
    deps: LedgerBackfillServiceDeps,
    targets: readonly LedgerTargetState[],
    quorumMissing: readonly LedgerIndex[],
    threshold: number,
): void {
    const sourceFailures = new Map<number, number>();
    const failureReasons = new Map<ValidatedLedgerCloseRpcReason, number>();
    let fetchFailureCount = 0;
    for (const target of targets) {
        for (const failure of target.failures) {
            fetchFailureCount += 1;
            sourceFailures.set(failure.sourceOrdinal, (sourceFailures.get(failure.sourceOrdinal) ?? 0) + 1);
            failureReasons.set(failure.reason, (failureReasons.get(failure.reason) ?? 0) + 1);
        }
    }
    if (fetchFailureCount === 0 && quorumMissing.length === 0) {
        return;
    }

    deps.logger.warn(
        {
            module: 'ledger-backfill',
            data: {
                sourceCount: deps.rpcUrls.length,
                threshold,
                fetchFailureCount,
                sourceFailureCounts: [...sourceFailures]
                    .slice(0, MAX_LOGGED_SOURCE_FAILURE_COUNTS)
                    .map(([sourceOrdinal, count]) => ({ sourceOrdinal, count })),
                failureReasonCounts: [...failureReasons].map(([reason, count]) => ({ reason, count })),
                quorumMissingLedgerIndexCount: quorumMissing.length,
                quorumMissingLedgerIndexes: quorumMissing
                    .slice(0, MAX_LOGGED_MISSING_LEDGER_INDEXES)
                    .map(ledgerIndexToNumber),
            },
        },
        'ledger backfill run degraded',
    );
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
