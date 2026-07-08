import type { NodePublicKey } from '@vhs-plus/domain';

// The agreed ledger index is agreed by a quorum of connections, not trusted from one node. With `size`
// reporting connections the agreement threshold is k = 1 when size is 1, otherwise
// k = max(2, ceil(size * QUORUM_FRACTION)). k encodes how many colluding connections it takes to move
// the agreed index: the 10% fraction scales the threshold with the active set (10 nodes at 100
// connections), the floor of 2 preserves two-independent-sources at small scale, and a single
// connection degenerates to trusting the only vantage the observer has.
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

/**
 * The ledger quorum: the observer's chain-head trust policy. It agrees a ledger index across a quorum of
 * connected nodes (never trusting one), gates which ledger and validation facts are near enough to that
 * agreed index to persist, and flags a lone node reporting far past it. Observer-relative: this is the
 * index the observer's own connections agree on, not global network truth.
 */
export interface LedgerQuorum {
    /** Record the node's latest reported ledger index and recompute the agreed ledger index. */
    report(node: NodePublicKey, ledgerIndex: number): void;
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
     * True when a ledger fact's index is agreed, i.e. at or below the agreed index. False when there is
     * no agreed index.
     */
    admitLedgerFact(ledgerIndex: number): boolean;
    /**
     * Partition-protection backstop for validation admission, not the admission owner. The converter's
     * stale and far-future pre-filters (see facts.ts) already decide admission in production, off the same
     * agreed index this gate reads, so the gate exists as defense in depth: it guarantees no validation
     * outside the hot window can ever reach the ledger-range partitioned table and target a partition the
     * observer must not create. `'no_agreed_ledger_index'` before any quorum forms (reachable, brief at
     * startup), `'outside_hot_window'` outside `[agreed - hotWindowLedgers, agreed + slack]` (reachable
     * only if the converter pre-filter regresses or the config invariant lag <= hotWindow changes),
     * `'admitted'` otherwise.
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
    const reportedLedgerIndexes = new Map<NodePublicKey, number>();
    let agreedLedgerIndex: number | null = null;

    /**
     * Recompute the agreed ledger index as the k-th highest reported index. Deliberately not monotonic:
     * it is the pure order statistic, so a poisoned value installed while a liar dominated a tiny startup
     * quorum self-heals as more connections report. A temporarily regressing agreed index only loosens
     * the stale cutoff, which the deduper absorbs, so it is safe.
     */
    function recompute(): void {
        const size = reportedLedgerIndexes.size;
        if (size === 0) {
            return; // eviction leaves the last agreed index until the next report recomputes it
        }
        const k = size === 1 ? 1 : Math.max(2, Math.ceil(size * QUORUM_FRACTION));
        const descending = [...reportedLedgerIndexes.values()].sort((a, b) => b - a);
        agreedLedgerIndex = descending[k - 1] ?? null;
    }

    function countReportsAtOrAbove(ledgerIndex: number): number {
        let count = 0;
        for (const reportedLedgerIndex of reportedLedgerIndexes.values()) {
            if (reportedLedgerIndex >= ledgerIndex) {
                count += 1;
            }
        }
        return count;
    }

    return {
        report(node, ledgerIndex) {
            reportedLedgerIndexes.set(node, ledgerIndex);
            recompute();
        },
        evict(node) {
            reportedLedgerIndexes.delete(node);
            recompute();
        },
        clear() {
            reportedLedgerIndexes.clear();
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
        admitLedgerFact(ledgerIndex) {
            return agreedLedgerIndex !== null && ledgerIndex <= agreedLedgerIndex;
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
                // slack, so this fires only if that pre-filter regresses or the config invariant changes.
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
            const previous = reportedLedgerIndexes.get(node);
            if (previous !== undefined && previous - agreedLedgerIndex > FAR_FUTURE_LEDGER_LOG_GAP) {
                return false; // this node was already far-future last time: do not re-signal the same liar
            }
            return true;
        },
    };
}
