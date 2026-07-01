// Domain-only rules for node coverage history observations. Callers provide the current coverage
// row and this module returns the verdict: insert the first epoch, refresh coverage in place, or
// open a new prune epoch. The store owns coverage state, and IO stays at that boundary.
import type { NodeCoverageObservation } from './observations.ts';

/** A changelog row is appended on the first observed value or when the value changes. */
export function firstObservationOrChanged(prev: string | undefined, next: string): boolean {
    return prev === undefined || prev !== next;
}

/** The current coverage row fields the prune decision needs. */
export interface NodeCoverageCurrent {
    readonly oldestLedger: number | null;
    readonly ledgerRanges: number | null;
    readonly newestLedger: number | null;
    readonly ledgerCount: number | null;
}

/** A full coverage epoch row's value columns (the span and the in-place liveness columns). */
export interface NodeCoverageEpoch {
    readonly oldestLedger: number | null;
    readonly ledgerRanges: number | null;
    readonly newestLedger: number | null;
    readonly ledgerCount: number | null;
}

/**
 * The in-place update for the current row. `newestLedger`/`ledgerCount` are the resolved values to
 * set (advanced, never moved backward). `oldestLedger`/`ledgerRanges` are present only when filling
 * previously-unknown coverage. Absent means leave the current value untouched.
 */
export interface NodeCoveragePatch {
    readonly newestLedger: number | null;
    readonly ledgerCount: number | null;
    readonly oldestLedger?: number;
    readonly ledgerRanges?: number;
}

/** Insert the first epoch, supersede the current row and open a new prune epoch, or update in place. */
export type NodeCoverageDecision =
    | { readonly kind: 'insert'; readonly epoch: NodeCoverageEpoch }
    | { readonly kind: 'open-epoch'; readonly epoch: NodeCoverageEpoch }
    | { readonly kind: 'update'; readonly patch: NodeCoveragePatch };

/**
 * Decide how one coverage observation lands against the node's current epoch. The epoch span columns
 * (`oldest`/`ranges`) are authoritative and only a direct, complete observation may set or change
 * them, so the prune history is built exclusively from direct readings and a stale lister can never
 * forge an epoch boundary. `newest`/`count`/`last_seen` are liveness and any observation refreshes
 * them.
 *
 * - no current row -> insert the first epoch (with the span only if this first sighting is direct and
 *   complete, otherwise an unknown span that a later direct reading fills in place).
 * - a listed-only or coverage-less observation only refreshes liveness in place (never a prune).
 * - current span unknown -> fill it in place (unknown to known is not a prune).
 * - both spans known and `oldest`/`ranges` differ -> open a new prune epoch.
 * - otherwise -> update the current row's `newest`/`count`/`last_seen` in place.
 */
export function decideNodeCoverage(
    current: NodeCoverageCurrent | undefined,
    obs: NodeCoverageObservation,
): NodeCoverageDecision {
    const qualified = obs.direct && obs.oldestLedger !== null && obs.ledgerRanges !== null;

    if (current === undefined) {
        return {
            kind: 'insert',
            epoch: {
                oldestLedger: qualified ? obs.oldestLedger : null,
                ledgerRanges: qualified ? obs.ledgerRanges : null,
                newestLedger: obs.newestLedger,
                ledgerCount: obs.ledgerCount,
            },
        };
    }

    const patch = advanceCoverage(current, obs);
    if (!obs.direct || obs.oldestLedger === null || obs.ledgerRanges === null) {
        return { kind: 'update', patch };
    }
    if (current.oldestLedger === null || current.ledgerRanges === null) {
        return { kind: 'update', patch: { ...patch, oldestLedger: obs.oldestLedger, ledgerRanges: obs.ledgerRanges } };
    }
    if (obs.oldestLedger !== current.oldestLedger || obs.ledgerRanges !== current.ledgerRanges) {
        return {
            kind: 'open-epoch',
            epoch: {
                oldestLedger: obs.oldestLedger,
                ledgerRanges: obs.ledgerRanges,
                newestLedger: obs.newestLedger,
                ledgerCount: obs.ledgerCount,
            },
        };
    }
    return { kind: 'update', patch };
}

// Move newest_ledger (and its paired ledger_count) forward only. A stale lister reporting an older
// newest must not pull the liveness signal backward, so a non-advancing observation keeps the current
// values.
function advanceCoverage(current: NodeCoverageCurrent, obs: NodeCoverageObservation): NodeCoveragePatch {
    const advances =
        obs.newestLedger !== null && (current.newestLedger === null || obs.newestLedger >= current.newestLedger);
    return advances
        ? { newestLedger: obs.newestLedger, ledgerCount: obs.ledgerCount }
        : { newestLedger: current.newestLedger, ledgerCount: current.ledgerCount };
}
