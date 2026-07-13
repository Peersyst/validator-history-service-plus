import {
    ledgerHashToString,
    ledgerIndexToNumber,
    type LedgerHash,
    type LedgerIndex,
    type NodePublicKey,
} from '@vhs-plus/domain';

// The index and hash have deliberately different trust rules. The index keeps the existing progress
// order statistic, including one-source startup progress. A complete retained ledger tuple always
// needs max(2, ceil(activeReporters * QUORUM_FRACTION)) independent node votes before persistence.
const QUORUM_FRACTION = 0.1;

// A lone node reporting a `ledgerClosed` this far past the agreed ledger index is worth signalling once
// so a lying node stays visible. The report never persists and never moves the cutoff on its own, so
// there is nothing to alert on; an honest new agreed index is at most a few ledgers ahead, so this never
// fires normally.
const FAR_FUTURE_LEDGER_LOG_GAP = 1024;

// A validation for the current agreed index can legitimately arrive a few ledgers ahead of it: the
// k-th-highest quorum statistic lags the true latest ledger by the honest close-time skew between
// connections, so an honest validation for ledger N can land while the agreed ledger index still reads
// N-few. This slack is the ahead-of-quorum tolerance the admission gate adds on top of that quorum lag,
// so honest current-index validations are admitted while an absurd far-future index is still dropped.
// Exported so the converter pre-filter and the deduper eviction share this one bound with the admission
// gate and cannot diverge.
export const VALIDATION_AHEAD_SLACK_LEDGERS = 16;

/** One parsed ledger branch report from a connected node. */
export interface LedgerReport {
    readonly ledgerIndex: LedgerIndex;
    readonly ledgerHash: LedgerHash;
    readonly closeTime: Date;
    readonly txnCount: number;
    readonly observedAt: Date;
}

/**
 * The ledger quorum: the observer's chain-head trust policy. Index progress may initialize from one
 * source and then self-heals through the active-set order statistic. Complete retained ledger tuples
 * always require the independent-source threshold before persistence. It also gates validation facts around the agreed
 * index and flags a lone node reporting far past it. Observer-relative: this is what this observer's
 * connections reported, not global network truth.
 */
export interface LedgerQuorum {
    /**
     * Record one node vote for a complete ledger branch tuple and recompute index progress. Returns true
     * when the tuple reaches the source threshold and its fact should be offered to the writer, including
     * a retry after explicit queue rejection.
     */
    report(node: NodePublicKey, report: LedgerReport): boolean;
    /** Read the retained first threshold-crossing time after `report` returns true. */
    firstCorroboratedAt(report: LedgerReport): Date;
    /**
     * Re-arm the one-time transition after the corroborated branch fact was rejected before queue
     * acceptance. Source votes stay intact, so a later report can retry the fact without rebuilding quorum.
     */
    retryCorroboration(report: LedgerReport): void;
    /** Drop a torn-down connection's report so a stale far-future value cannot keep corroborating. */
    evict(node: NodePublicKey): void;
    /** Full reset for stop(). */
    clear(): void;
    /** The agreed ledger index, or null before any quorum has formed. */
    agreedLedgerIndex(): number | null;
    /**
     * The agreed index for monotonic clocks. It requires two current reports at or above the agreed index,
     * so a one-node startup report cannot permanently poison a clock before the quorum self-heals.
     */
    clockSafeAgreedLedgerIndex(): number | null;
    /**
     * Partition-protection backstop for validation admission, not the admission owner. The converter's
     * pre-quorum, stale, and far-future pre-filters (see facts.ts) already decide admission in production,
     * off the same agreed index this gate reads, so the gate exists as defense in depth: it guarantees no
     * validation outside the hot window can ever reach the ledger-range partitioned table and target a
     * partition the observer must not create. `'no_agreed_ledger_index'` before any quorum forms (now also
     * dropped in the converter, which replaces the validation fact and releases its dedup key, so
     * unreachable here in production),
     * `'outside_hot_window'` outside `[agreed - hotWindowLedgers, agreed + slack]` (reachable only if the
     * converter pre-filter regresses or the config rule lag <= hotWindow changes), `'admitted'` otherwise.
     */
    admitValidation(ledgerIndex: number): 'admitted' | 'no_agreed_ledger_index' | 'outside_hot_window';
    /**
     * True exactly when the supervisor should signal that this node reported far past the agreed ledger
     * index. Transition-only: fires on the move into far-future territory and stays quiet while a node
     * repeats the same lie, so it does not flood. Call before `report`, which overwrites the node's entry.
     */
    shouldWarnFarFuture(node: NodePublicKey, ledgerIndex: number): boolean;
}

/**
 * Build the ledger quorum. Pure and IO-free: it owns only the per-node reported indexes and the derived
 * agreed ledger index, so every decision is unit-testable without a clock, socket, or logger.
 */
export function createLedgerQuorum(opts: { readonly hotWindowLedgers: number }): LedgerQuorum {
    const hotWindowLedgers = opts.hotWindowLedgers;
    // The latest valid ledger index each connected node reported. The agreed index is the k-th highest
    // value here, recomputed after every update, so a value installed while a liar dominated a tiny
    // startup quorum self-heals as more connections report. Entries are evicted when a connection is torn
    // down so a stale report cannot keep corroborating.
    const latestReportsByNode = new Map<NodePublicKey, { readonly ledgerIndex: number; readonly branchKey: string }>();
    const branchVotesByLedgerIndex = new Map<
        number,
        {
            readonly byNode: Map<NodePublicKey, string>;
            readonly emittedHashes: Set<string>;
            readonly firstCorroboratedAtByBranch: Map<string, Date>;
        }
    >();
    let agreedLedgerIndex: number | null = null;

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
        const k = size === 1 ? 1 : Math.max(2, Math.ceil(size * QUORUM_FRACTION));
        const descending = [...latestReportsByNode.values()].map((report) => report.ledgerIndex).sort((a, b) => b - a);
        agreedLedgerIndex = descending[k - 1] ?? null;
    }

    function countReportsAtOrAbove(ledgerIndex: number): number {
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
        const oldest = agreedLedgerIndex - hotWindowLedgers;
        const newest = agreedLedgerIndex + VALIDATION_AHEAD_SLACK_LEDGERS;
        for (const ledgerIndex of branchVotesByLedgerIndex.keys()) {
            if (ledgerIndex < oldest || ledgerIndex > newest) {
                branchVotesByLedgerIndex.delete(ledgerIndex);
            }
        }
    }

    function hashThreshold(): number {
        return Math.max(2, Math.ceil(latestReportsByNode.size * QUORUM_FRACTION));
    }

    return {
        report(node, report) {
            const ledgerIndex = ledgerIndexToNumber(report.ledgerIndex);
            const ledgerHash = ledgerHashToString(report.ledgerHash);
            const branchKey = ledgerReportKey(report);
            latestReportsByNode.set(node, { ledgerIndex, branchKey });
            recompute();
            pruneHashVotes();
            if (
                agreedLedgerIndex === null ||
                ledgerIndex < agreedLedgerIndex - hotWindowLedgers ||
                ledgerIndex > agreedLedgerIndex + VALIDATION_AHEAD_SLACK_LEDGERS
            ) {
                return false;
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
                return false;
            }
            let matchingVotes = 0;
            for (const votedBranch of votes.byNode.values()) {
                if (votedBranch === branchKey) {
                    matchingVotes += 1;
                }
            }
            if (matchingVotes < hashThreshold()) {
                return false;
            }
            if (!votes.firstCorroboratedAtByBranch.has(branchKey)) {
                votes.firstCorroboratedAtByBranch.set(branchKey, new Date(report.observedAt.getTime()));
            }
            votes.emittedHashes.add(ledgerHash);
            return true;
        },
        firstCorroboratedAt(report) {
            const ledgerIndex = ledgerIndexToNumber(report.ledgerIndex);
            const observedAt = branchVotesByLedgerIndex
                .get(ledgerIndex)
                ?.firstCorroboratedAtByBranch.get(ledgerReportKey(report));
            if (observedAt === undefined) {
                throw new Error('ledger branch has no corroboration timestamp');
            }
            return new Date(observedAt.getTime());
        },
        retryCorroboration(report) {
            const ledgerIndex = ledgerIndexToNumber(report.ledgerIndex);
            const ledgerHash = ledgerHashToString(report.ledgerHash);
            branchVotesByLedgerIndex.get(ledgerIndex)?.emittedHashes.delete(ledgerHash);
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
            return countReportsAtOrAbove(agreedLedgerIndex) >= 2 ? agreedLedgerIndex : null;
        },
        admitValidation(ledgerIndex) {
            if (agreedLedgerIndex === null) {
                // Startup only, and brief: no ledger stream has agreed an index yet, so there is no
                // window to place the write in. Dropping here is what keeps an absurd early index out.
                return 'no_agreed_ledger_index';
            }
            if (
                ledgerIndex < agreedLedgerIndex - hotWindowLedgers ||
                ledgerIndex > agreedLedgerIndex + VALIDATION_AHEAD_SLACK_LEDGERS
            ) {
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

function ledgerReportKey(report: LedgerReport): string {
    return `${ledgerHashToString(report.ledgerHash)}\0${report.closeTime.getTime()}\0${report.txnCount}`;
}
