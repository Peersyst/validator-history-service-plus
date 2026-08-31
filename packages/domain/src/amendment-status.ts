import type { AmendmentId } from './values/amendment-id.ts';

/** One amendment catalog entry enriched with state from the validated on-ledger Amendments object. */
export interface AmendmentFeatureObservation {
    readonly amendmentId: AmendmentId;
    readonly name: string | null;
    /** Whether the amendment appears in the validated ledger object's enabled Amendments array. */
    readonly enabled: boolean;
    /** On-ledger majority start time, or null when the amendment is absent from Majorities. */
    readonly majorityAt: Date | null;
}

/** One observer read of merged feature metadata and validated on-ledger amendment state. */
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
 * Decide amendment status transitions from one merged snapshot against the latest persisted status
 * keyed by canonical amendment id string. First sight emits a baseline row, and later rows emit only
 * when the `(enabled, majorityAt)` tuple changes. Name is feature metadata, not status. The RPC
 * supported flag is server-local capability metadata, so it is not part of persisted amendment
 * status. An amendment known to persistence but absent from this snapshot emits nothing because
 * absence from both catalog metadata and the Amendments ledger object is not enough to identify it.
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
