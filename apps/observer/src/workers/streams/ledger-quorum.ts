import type { NodePublicKey } from '@vhs-plus/domain';

// The corroborated tip is agreed by a quorum of connections, not trusted from one node. With `size`
// reporting connections the corroboration threshold is k = 1 when size is 1, otherwise
// k = max(2, ceil(size * QUORUM_FRACTION)). k encodes how many colluding connections it takes to move
// the tip: the 10% fraction scales the threshold with the active set (10 nodes at 100 connections), the
// floor of 2 preserves two-independent-sources at small scale, and a single connection degenerates to
// trusting the only vantage the observer has.
const QUORUM_FRACTION = 0.1;

// A lone node reporting a `ledgerClosed` this far past the corroborated tip is worth signalling once so a
// lying node stays visible. The report never persists and never moves the cutoff on its own, so there is
// nothing to alert on; an honest new tip is at most a few ledgers ahead, so this never fires normally.
const FAR_FUTURE_LEDGER_LOG_GAP = 1024;

// A validation for the current tip can legitimately arrive a few ledgers ahead of the corroborated tip:
// the k-th-highest quorum statistic lags the true tip by the honest close-time skew between connections,
// so an honest validation for ledger N can land while the corroborated tip still reads N-few. This slack
// is the ahead-of-tip tolerance the admission gate adds on top of that quorum lag, so honest tip
// validations are admitted while an absurd far-future index is still dropped. Exported so the converter
// pre-filter and the deduper eviction share this one bound with the admission gate and cannot diverge.
export const VALIDATION_AHEAD_SLACK_LEDGERS = 16;

/**
 * The ledger quorum: the observer's chain-tip trust policy. It corroborates a tip across a quorum of
 * connected nodes (never trusting one), gates which ledger and validation facts are near enough to that
 * tip to persist, and flags a lone node reporting far past it. Observer-relative: this is the tip the
 * observer's own connections agree on, not global network truth.
 */
export interface LedgerQuorum {
    /** Record the node's latest reported ledger index and recompute the corroborated tip. */
    report(node: NodePublicKey, ledgerIndex: number): void;
    /** Drop a torn-down connection's report so a stale far-future value cannot keep corroborating. */
    evict(node: NodePublicKey): void;
    /** Full reset for stop(). */
    clear(): void;
    /** The corroborated tip, or null before any quorum has formed. */
    tip(): number | null;
    /** True when a ledger fact's index is corroborated, i.e. at or below the tip. False when there is no tip. */
    admitLedgerFact(ledgerIndex: number): boolean;
    /**
     * Decide whether a validation's ledger index sits inside the hot window around the corroborated tip.
     * `'no_corroborated_tip'` before any quorum forms, `'outside_hot_window'` outside
     * `[tip - hotWindowLedgers, tip + slack]`, `'admitted'` otherwise.
     */
    admitValidation(ledgerIndex: number): 'admitted' | 'no_corroborated_tip' | 'outside_hot_window';
    /**
     * True exactly when the supervisor should signal that this node reported far past the corroborated
     * tip. Transition-only: fires on the move into far-future territory and stays quiet while a node
     * repeats the same lie, so it does not flood. Call before `report`, which overwrites the node's entry.
     */
    shouldWarnFarFuture(node: NodePublicKey, ledgerIndex: number): boolean;
}

/**
 * Build the ledger quorum. Pure and IO-free: it owns only the per-node reported indexes and the derived
 * corroborated tip, so every decision is unit-testable without a clock, socket, or logger.
 */
export function createLedgerQuorum(opts: { readonly hotWindowLedgers: number }): LedgerQuorum {
    const hotWindowLedgers = opts.hotWindowLedgers;
    // The latest valid ledger index each connected node reported. The tip is the k-th highest value here,
    // recomputed after every update, so a value installed while a liar dominated a tiny startup quorum
    // self-heals as more connections report. Entries are evicted when a connection is torn down so a stale
    // report cannot keep corroborating.
    const reportedLedgerIndexes = new Map<NodePublicKey, number>();
    let corroboratedTip: number | null = null;

    /**
     * Recompute the tip as the k-th highest reported index. Deliberately not monotonic: it is the pure
     * order statistic, so a poisoned value installed while a liar dominated a tiny startup quorum
     * self-heals as more connections report. A temporarily regressing tip only loosens the stale cutoff,
     * which the deduper absorbs, so it is safe.
     */
    function recompute(): void {
        const size = reportedLedgerIndexes.size;
        if (size === 0) {
            return; // eviction leaves the last tip until the next report recomputes it
        }
        const k = size === 1 ? 1 : Math.max(2, Math.ceil(size * QUORUM_FRACTION));
        const descending = [...reportedLedgerIndexes.values()].sort((a, b) => b - a);
        corroboratedTip = descending[k - 1] ?? null;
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
            corroboratedTip = null;
        },
        tip() {
            return corroboratedTip;
        },
        admitLedgerFact(ledgerIndex) {
            return corroboratedTip !== null && ledgerIndex <= corroboratedTip;
        },
        admitValidation(ledgerIndex) {
            if (corroboratedTip === null) {
                // Startup only, and brief: no ledger stream has corroborated a tip yet, so there is no
                // window to place the write in. Dropping here is what keeps an absurd early index out.
                return 'no_corroborated_tip';
            }
            if (
                ledgerIndex < corroboratedTip - hotWindowLedgers ||
                ledgerIndex > corroboratedTip + VALIDATION_AHEAD_SLACK_LEDGERS
            ) {
                return 'outside_hot_window';
            }
            return 'admitted';
        },
        shouldWarnFarFuture(node, ledgerIndex) {
            if (corroboratedTip === null) {
                return false; // no tip yet: the first report initializes it, nothing to exceed
            }
            if (ledgerIndex - corroboratedTip <= FAR_FUTURE_LEDGER_LOG_GAP) {
                return false;
            }
            const previous = reportedLedgerIndexes.get(node);
            if (previous !== undefined && previous - corroboratedTip > FAR_FUTURE_LEDGER_LOG_GAP) {
                return false; // this node was already far-future last time: do not re-signal the same liar
            }
            return true;
        },
    };
}
