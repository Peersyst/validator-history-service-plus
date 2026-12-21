import { ledgerHashToString, type LedgerHash, type LedgerIndex, type NodePublicKey } from '@vhs-plus/domain';
import {
    MIN_LEDGER_BRANCH_CORROBORATING_SOURCES,
    ledgerBranchCorroborationThreshold,
    ledgerBranchKey,
} from '../ledger-branch-key.ts';
import { isLedgerInValidationWindow } from './validation-window.ts';

// The index and hash have deliberately different trust rules. The index keeps the existing progress
// order statistic, including one-source startup progress. A complete retained ledger tuple always
// needs the shared branch-corroboration threshold before persistence.

// A lone node reporting a `ledgerClosed` this far past the agreed ledger index is worth signalling once
// so a lying node stays visible. One source can move the provisional agreed index, but cannot independently
// corroborate a ledger branch for persistence or advance the clock-safe agreed state. An honest new agreed
// index is at most a few ledgers ahead, so this never fires normally.
const FAR_FUTURE_LEDGER_LOG_GAP = 1024;

/** One parsed ledger branch report from a connected node. */
export interface LedgerReport {
    readonly ledgerIndex: LedgerIndex;
    readonly ledgerHash: LedgerHash;
    readonly closeTime: Date;
    readonly txnCount: number;
    readonly observedAt: Date;
}

/** Outcome of recording one ledger report. */
export type LedgerQuorumReportOutcome =
    | { readonly kind: 'not-corroborated' }
    | {
          readonly kind: 'corroborated';
          readonly firstCorroboratedAt: Date;
          /** Re-arm this branch after its fact was rejected before queue acceptance. */
          readonly retryCorroboration: () => void;
      };

/**
 * The ledger quorum: the observer's chain-head trust policy. Index progress may initialize from one
 * source and then self-heals through the active-set order statistic. Complete retained ledger tuples
 * always require the independent-source threshold before persistence. It also gates validation facts around the agreed
 * index and flags a lone node reporting far past it. Observer-relative: this is what this observer's
 * connections reported, not global network truth.
 */
export interface LedgerQuorum {
    /**
     * Record one node vote for a complete ledger branch tuple and recompute index progress. A corroborated
     * outcome carries the retained threshold-crossing time and the capability to re-arm only that branch
     * if its fact is rejected before queue acceptance.
     */
    report(node: NodePublicKey, report: LedgerReport): LedgerQuorumReportOutcome;
    /** Drop a torn-down connection's report so a stale far-future value cannot keep corroborating. */
    evict(node: NodePublicKey): void;
    /** Full reset for stop(). */
    clear(): void;
    /** The agreed ledger index, or null before any quorum has formed. */
    agreedLedgerIndex(): LedgerIndex | null;
    /**
     * The agreed index for monotonic clocks. It requires the minimum corroborating sources (two by default)
     * at or above the agreed index, so a one-node startup report cannot permanently poison a clock before the
     * quorum self-heals.
     */
    clockSafeAgreedLedgerIndex(): LedgerIndex | null;
    /**
     * Partition-protection backstop for validation admission, not the admission owner. The converter's
     * pre-quorum, stale, and far-future pre-filters (see facts.ts) already decide admission in production,
     * off the same agreed index this gate reads, so the gate exists as defense in depth: it guarantees no
     * validation outside the hot window can ever reach the ledger-range partitioned table and target a
     * partition the observer must not create. `'no_agreed_ledger_index'` before any quorum forms (now also
     * dropped in the converter, which replaces the validation fact and retains its startup claim until the
     * deduper releases all startup claims when quorum first forms, so unreachable here in production),
     * `'outside_hot_window'` outside `[agreed - hotWindowLedgers, agreed + slack]` (reachable only if the
     * converter pre-filter regresses or the config rule lag <= hotWindow changes), `'admitted'` otherwise.
     */
    admitValidation(ledgerIndex: LedgerIndex): 'admitted' | 'no_agreed_ledger_index' | 'outside_hot_window';
    /**
     * True exactly when the supervisor should signal that this node reported far past the agreed ledger
     * index. Transition-only: fires on the move into far-future territory and stays quiet while a node
     * repeats the same lie, so it does not flood. Call before `report`, which overwrites the node's entry.
     */
    shouldWarnFarFuture(node: NodePublicKey, ledgerIndex: LedgerIndex): boolean;
}

/**
 * Build the ledger quorum. Pure and IO-free: it owns only the per-node reported indexes and the derived
 * agreed ledger index, so every decision is unit-testable without a clock, socket, or logger.
 */
export function createLedgerQuorum(opts: {
    readonly hotWindowLedgers: number;
    readonly minCorroboratingSources?: number;
}): LedgerQuorum {
    const hotWindowLedgers = opts.hotWindowLedgers;
    const minSources = opts.minCorroboratingSources ?? MIN_LEDGER_BRANCH_CORROBORATING_SOURCES;
    // The latest valid ledger index each connected node reported. The agreed index is the k-th highest
    // value here, recomputed after every update, so a value installed while a liar dominated a tiny
    // startup quorum self-heals as more connections report. Entries are evicted when a connection is torn
    // down so a stale report cannot keep corroborating.
    const latestReportsByNode = new Map<
        NodePublicKey,
        { readonly ledgerIndex: LedgerIndex; readonly branchKey: string }
    >();
    const branchVotesByLedgerIndex = new Map<
        LedgerIndex,
        {
            readonly byNode: Map<NodePublicKey, string>;
            readonly emittedHashes: Set<string>;
            readonly firstCorroboratedAtByBranch: Map<string, Date>;
        }
    >();
    let agreedLedgerIndex: LedgerIndex | null = null;

    /**
     * Recompute the agreed ledger index as the k-th highest reported index. Deliberately not monotonic:
     * it is the pure order statistic, so a poisoned value installed while a liar dominated a tiny startup
     * quorum self-heals as more connections report. A temporarily regressing agreed index only loosens
     * the stale cutoff, which the deduper absorbs, so it is safe.
     */
    function recompute(): void {
        const size = latestReportsByNode.size;
        if (size === 0) {
            return; // eviction leaves the last agreed index until the next report recomputes it
        }
        const k = size === 1 ? 1 : ledgerBranchCorroborationThreshold(size, minSources);
        const descending = [...latestReportsByNode.values()].map((report) => report.ledgerIndex).sort((a, b) => b - a);
        agreedLedgerIndex = descending[k - 1] ?? null;
    }

    function countReportsAtOrAbove(ledgerIndex: LedgerIndex): number {
        let count = 0;
        for (const report of latestReportsByNode.values()) {
            if (report.ledgerIndex >= ledgerIndex) {
                count += 1;
            }
        }
        return count;
    }

    function pruneHashVotes(): void {
        if (agreedLedgerIndex === null) {
            return;
        }
        for (const ledgerIndex of branchVotesByLedgerIndex.keys()) {
            if (!isLedgerInValidationWindow(ledgerIndex, agreedLedgerIndex, hotWindowLedgers)) {
                branchVotesByLedgerIndex.delete(ledgerIndex);
            }
        }
    }

    function hashThreshold(): number {
        return ledgerBranchCorroborationThreshold(latestReportsByNode.size, minSources);
    }

    return {
        report(node, report) {
            const ledgerIndex = report.ledgerIndex;
            const ledgerHash = ledgerHashToString(report.ledgerHash);
            const branchKey = ledgerBranchKey(report);
            latestReportsByNode.set(node, { ledgerIndex, branchKey });
            recompute();
            pruneHashVotes();
            if (
                agreedLedgerIndex === null ||
                !isLedgerInValidationWindow(ledgerIndex, agreedLedgerIndex, hotWindowLedgers)
            ) {
                return { kind: 'not-corroborated' };
            }
            let votes = branchVotesByLedgerIndex.get(ledgerIndex);
            if (votes === undefined) {
                votes = { byNode: new Map(), emittedHashes: new Set(), firstCorroboratedAtByBranch: new Map() };
                branchVotesByLedgerIndex.set(ledgerIndex, votes);
            }
            // A first far-ahead report is kept only as that node's latest report, not in the bounded
            // per-index window. If corroboration later moves the agreed index to it, rebuild those current
            // votes here so the first reporter still counts without retaining arbitrary far indexes.
            for (const [reportingNode, latest] of latestReportsByNode) {
                if (latest.ledgerIndex === ledgerIndex) {
                    votes.byNode.set(reportingNode, latest.branchKey);
                }
            }
            votes.byNode.set(node, branchKey);
            if (votes.emittedHashes.has(ledgerHash)) {
                return { kind: 'not-corroborated' };
            }
            let matchingVotes = 0;
            for (const votedBranch of votes.byNode.values()) {
                if (votedBranch === branchKey) {
                    matchingVotes += 1;
                }
            }
            if (matchingVotes < hashThreshold()) {
                return { kind: 'not-corroborated' };
            }
            let firstCorroboratedAt = votes.firstCorroboratedAtByBranch.get(branchKey);
            if (firstCorroboratedAt === undefined) {
                firstCorroboratedAt = new Date(report.observedAt.getTime());
                votes.firstCorroboratedAtByBranch.set(branchKey, firstCorroboratedAt);
            }
            votes.emittedHashes.add(ledgerHash);
            return {
                kind: 'corroborated',
                firstCorroboratedAt: new Date(firstCorroboratedAt.getTime()),
                retryCorroboration: () => {
                    votes.emittedHashes.delete(ledgerHash);
                },
            };
        },
        evict(node) {
            latestReportsByNode.delete(node);
            for (const [ledgerIndex, votes] of branchVotesByLedgerIndex) {
                votes.byNode.delete(node);
                if (
                    votes.byNode.size === 0 &&
                    votes.emittedHashes.size === 0 &&
                    votes.firstCorroboratedAtByBranch.size === 0
                ) {
                    branchVotesByLedgerIndex.delete(ledgerIndex);
                }
            }
            recompute();
            pruneHashVotes();
        },
        clear() {
            latestReportsByNode.clear();
            branchVotesByLedgerIndex.clear();
            agreedLedgerIndex = null;
        },
        agreedLedgerIndex() {
            return agreedLedgerIndex;
        },
        clockSafeAgreedLedgerIndex() {
            if (agreedLedgerIndex === null) {
                return null;
            }
            return countReportsAtOrAbove(agreedLedgerIndex) >= minSources ? agreedLedgerIndex : null;
        },
        admitValidation(ledgerIndex) {
            if (agreedLedgerIndex === null) {
                // Startup only, and brief: no ledger stream has agreed an index yet, so there is no
                // window to place the write in. Dropping here is what keeps an absurd early index out.
                return 'no_agreed_ledger_index';
            }
            if (!isLedgerInValidationWindow(ledgerIndex, agreedLedgerIndex, hotWindowLedgers)) {
                // Backstop verdict: unreachable under any legal config. The converter pre-filter already
                // dropped anything below agreed - lag (config pins lag <= hotWindow) or above agreed +
                // slack, so this fires only if that pre-filter regresses or the config rule changes.
                return 'outside_hot_window';
            }
            return 'admitted';
        },
        shouldWarnFarFuture(node, ledgerIndex) {
            if (agreedLedgerIndex === null) {
                return false; // no agreed index yet: the first report initializes it, nothing to exceed
            }
            if (ledgerIndex - agreedLedgerIndex <= FAR_FUTURE_LEDGER_LOG_GAP) {
                return false;
            }
            const previous = latestReportsByNode.get(node);
            if (previous !== undefined && previous.ledgerIndex - agreedLedgerIndex > FAR_FUTURE_LEDGER_LOG_GAP) {
                return false; // this node was already far-future last time: do not re-signal the same liar
            }
            return true;
        },
    };
}
