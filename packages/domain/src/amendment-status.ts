import { amendmentIdToString, type AmendmentId } from './values/amendment-id.ts';

/** One amendment feature status reported by one answering server. */
export interface AmendmentFeatureObservation {
    readonly amendmentId: AmendmentId;
    readonly name: string | null;
    readonly enabled: boolean;
    /** As the answering server reported it, observer-relative. */
    readonly supported: boolean;
}

/** One observer read of amendment feature statuses from an answering server. */
export interface AmendmentFeatureSnapshotObservation {
    readonly observedAt: Date;
    readonly amendments: readonly AmendmentFeatureObservation[];
}

/** Latest persisted amendment feature status, with nullable columns from storage. */
export interface AmendmentStatusCurrent {
    readonly enabled: boolean | null;
    readonly supported: boolean | null;
}

/** One changed-only amendment feature status transition to persist. */
export interface AmendmentStatusTransition {
    readonly amendmentId: string;
    /** Same instant as the source snapshot's observedAt. */
    readonly changedAt: Date;
    readonly enabled: boolean;
    readonly supported: boolean;
}

/**
 * Decide amendment feature status transitions from one answering server snapshot against the latest
 * persisted status keyed by canonical amendment id string. First sight emits a baseline row, and
 * later rows emit only when enabled or supported changes. Name is metadata, not status. An amendment
 * known to persistence but absent from this snapshot emits nothing because a feature reply describes
 * one answering server, so absence is not evidence.
 */
export function decideAmendmentStatusTransitions(
    snapshot: AmendmentFeatureSnapshotObservation,
    latestStatus: ReadonlyMap<string, AmendmentStatusCurrent>,
): readonly AmendmentStatusTransition[] {
    const transitions: AmendmentStatusTransition[] = [];
    const seen = new Set<string>();

    for (const amendment of snapshot.amendments) {
        const amendmentId = amendmentIdToString(amendment.amendmentId);
        if (seen.has(amendmentId)) {
            continue;
        }
        seen.add(amendmentId);

        const current = latestStatus.get(amendmentId);
        if (
            current === undefined ||
            current.enabled !== amendment.enabled ||
            current.supported !== amendment.supported
        ) {
            transitions.push({
                amendmentId,
                changedAt: snapshot.observedAt,
                enabled: amendment.enabled,
                supported: amendment.supported,
            });
        }
    }

    return transitions;
}
