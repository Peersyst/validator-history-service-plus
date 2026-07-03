import type { Result, UnlSnapshotObservation } from '@vhs-plus/domain';

/** Tagged UNL-store failure surfaced by the UNL refresh worker. */
export type UnlStoreError = Error & { readonly _tag: string };

/** The store method the UNL worker uses: verified snapshots are transactional and not queued. */
export interface UnlStore {
    recordPublisherUnlSnapshot(snapshot: UnlSnapshotObservation): Promise<Result<void, UnlStoreError>>;
}
