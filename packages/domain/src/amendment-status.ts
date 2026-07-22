import type { AmendmentId } from './values/amendment-id.ts';

/** One amendment feature status reported by one answering server. */
export interface AmendmentFeatureObservation {
    readonly amendmentId: AmendmentId;
    readonly name: string | null;
    /** Whether the amendment is enabled on ledger, observer-relative to this reply. */
    readonly enabled: boolean;
    /** Source-reported amendment-majority start time, or null when the field is omitted. */
    readonly majorityAt: Date | null;
}

/** One observer read of amendment feature statuses from an answering server. */
export interface AmendmentFeatureSnapshotObservation {
    readonly observedAt: Date;
    readonly amendments: readonly AmendmentFeatureObservation[];
}

/** Latest persisted amendment feature status. */
export interface AmendmentStatusCurrent {
    readonly enabled: boolean;
    readonly majorityAt: Date | null;
}

/** One changed-only amendment feature status transition to persist. */
export interface AmendmentStatusTransition {
    readonly amendmentId: AmendmentId;
    /** Same instant as the source snapshot's observedAt. */
    readonly changedAt: Date;
    readonly enabled: boolean;
    readonly majorityAt: Date | null;
}

/**
 * Decide amendment feature status transitions from one answering server snapshot against the latest
 * persisted status keyed by canonical amendment id string. First sight emits a baseline row, and
 * later rows emit only when the `(enabled, majorityAt)` tuple changes. Name is metadata, not status. The RPC supported flag is
 * server-local capability metadata, so it is not part of persisted amendment status. An amendment
 * known to persistence but absent from this snapshot emits nothing because a feature reply describes
 * one answering server, so absence is not evidence.
 */
export function decideAmendmentStatusTransitions(
    snapshot: AmendmentFeatureSnapshotObservation,
    latestStatus: ReadonlyMap<AmendmentId, AmendmentStatusCurrent>,
): readonly AmendmentStatusTransition[] {
    const transitions: AmendmentStatusTransition[] = [];
    const seen = new Set<AmendmentId>();

    for (const amendment of snapshot.amendments) {
        const amendmentId = amendment.amendmentId;
        if (seen.has(amendmentId)) {
            continue;
        }
        seen.add(amendmentId);

        const current = latestStatus.get(amendmentId);
        if (
            current === undefined ||
            current.enabled !== amendment.enabled ||
            !sameNullableInstant(current.majorityAt, amendment.majorityAt)
        ) {
            transitions.push({
                amendmentId,
                changedAt: snapshot.observedAt,
                enabled: amendment.enabled,
                majorityAt: amendment.majorityAt,
            });
        }
    }

    return transitions;
}

function sameNullableInstant(left: Date | null, right: Date | null): boolean {
    if (left === null || right === null) {
        return left === right;
    }
    return left.getTime() === right.getTime();
}
