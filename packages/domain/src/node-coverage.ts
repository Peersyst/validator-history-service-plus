// Domain-only rule for node ledger coverage. A crawl reports one node's current ledger span. This
// module decides whether that observation may update the node's single current coverage row and, when
// it does, whether the node now reports strictly fewer ledgers than before (a prune). Only a direct
// observation carrying fully parsed coverage may touch the row. Every other observation leaves it
// untouched. The store owns the persisted current row and the forever prune-event history. IO-free.
import type { NodePublicKey } from './values/node-public-key.ts';

/**
 * One node's ledger coverage seen at one crawl. `direct` is true only when the node answered its own
 * `/crawl` (it reported its own `complete_ledgers`). A listed-only peer is second-hand and never counts
 * as coverage. Coverage fields are null when the source did not report a parseable `complete_ledgers`
 * span.
 */
export interface NodeCoverageObservation {
    readonly nodePublicKey: NodePublicKey;
    readonly observedAt: Date;
    readonly direct: boolean;
    readonly oldestLedger: number | null;
    readonly newestLedger: number | null;
    readonly ledgerRanges: number | null;
    readonly ledgerCount: number | null;
}

/** The current coverage row's ledger count, the only prior value the prune decision compares against. */
export interface NodeCoverageCurrent {
    readonly ledgerCount: number | null;
}

/** The current coverage row values written by a direct, fully parsed observation. */
export interface NodeCoverageState {
    readonly oldestLedger: number;
    readonly newestLedger: number;
    readonly ledgerRanges: number;
    readonly ledgerCount: number;
    readonly lastObservedAt: Date;
}

/**
 * A prune event: a direct observation reported strictly fewer ledgers than the current row.
 * `oldestLedger` is the newly reported oldest ledger and is non-null because a prune decision only ever
 * comes from parsed direct coverage.
 */
export interface NodeCoveragePruneEvent {
    readonly observedAt: Date;
    readonly previousLedgerCount: number;
    readonly newLedgerCount: number;
    readonly oldestLedger: number;
}

/**
 * The verdict for one coverage observation:
 * - `skip`: leave the current row (and `last_observed_at`) entirely untouched. Second-hand listings and
 *   direct responses without parsed coverage never change current coverage.
 * - `apply`: overwrite the current row with `state`. `prune` is set only when the node reported strictly
 *   fewer ledgers than the known previous count, which appends one forever prune event.
 */
export type NodeCoverageDecision =
    | { readonly kind: 'skip' }
    | { readonly kind: 'apply'; readonly state: NodeCoverageState; readonly prune: NodeCoveragePruneEvent | null };

/**
 * Decide how one coverage observation lands against the node's current row.
 *
 * Only a direct observation whose `complete_ledgers` span fully parsed (all four coverage fields
 * present) may insert or update the current row. A second-hand listing, or a direct response with a
 * missing or unparseable span, returns `skip` and leaves the whole current row (including
 * `last_observed_at`) untouched. Second-hand data still supports discovery, version, and peer-list facts
 * through their own paths.
 *
 * When it applies, the current row becomes the observed span as-is: current coverage is a snapshot, not
 * a forward-only high-water mark, and only a first-hand direct reading reaches this branch. A prune
 * event is emitted only when the previous count is known and the new count is strictly lower. An
 * increase, an equal count, an oldest-ledger change, or a range change alone updates the row without
 * prune history.
 */
export function decideNodeCoverage(
    current: NodeCoverageCurrent | undefined,
    obs: NodeCoverageObservation,
): NodeCoverageDecision {
    if (
        !obs.direct ||
        obs.oldestLedger === null ||
        obs.newestLedger === null ||
        obs.ledgerRanges === null ||
        obs.ledgerCount === null
    ) {
        return { kind: 'skip' };
    }
    const state: NodeCoverageState = {
        oldestLedger: obs.oldestLedger,
        newestLedger: obs.newestLedger,
        ledgerRanges: obs.ledgerRanges,
        ledgerCount: obs.ledgerCount,
        lastObservedAt: obs.observedAt,
    };
    const prune: NodeCoveragePruneEvent | null =
        current !== undefined && current.ledgerCount !== null && obs.ledgerCount < current.ledgerCount
            ? {
                  observedAt: obs.observedAt,
                  previousLedgerCount: current.ledgerCount,
                  newLedgerCount: obs.ledgerCount,
                  oldestLedger: obs.oldestLedger,
              }
            : null;
    return { kind: 'apply', state, prune };
}
