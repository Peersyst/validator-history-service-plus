import type { AmendmentFeatureSnapshotObservation, Result } from '@vhs-plus/domain';

/**
 * Amendment-store failure surfaced by the amendment refresh worker. The worker only logs and emits a
 * diagnostic for it, never branching on a specific outcome, so a generic Error is all this worker interface needs.
 */
export type AmendmentStoreError = Error;

/** The store method the amendment worker uses: accepted snapshots are transactional and not queued. */
export interface AmendmentStore {
    recordFeatureSnapshot(snapshot: AmendmentFeatureSnapshotObservation): Promise<Result<void, AmendmentStoreError>>;
}
