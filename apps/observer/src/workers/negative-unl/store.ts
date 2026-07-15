import type { NegativeUnlSnapshotObservation, Result } from '@vhs-plus/domain';

/**
 * NegativeUNL-store failure surfaced by the NegativeUNL refresh worker. The worker only logs and emits
 * a diagnostic for it, never branching on a specific outcome, so a generic Error is all this worker interface needs.
 */
export type NegativeUnlStoreError = Error;

/** The store method the NegativeUNL worker uses: accepted snapshots are transactional and not queued. */
export interface NegativeUnlStore {
    recordNegativeUnlSnapshot(snapshot: NegativeUnlSnapshotObservation): Promise<Result<void, NegativeUnlStoreError>>;
}
