import type { Result, UnlSnapshotObservation, VerifiedManifestObservation } from '@vhs-plus/domain';
import type { ObserverStoreError } from '@vhs-plus/postgres';

/**
 * Tagged UNL-store failure surfaced by the UNL refresh worker. The tag is narrowed to the store's own
 * error union (type-only, in the allowed dependency direction) so a tag rename in packages/postgres
 * fails compilation at the worker's classification instead of silently misrouting the diagnostic.
 */
export type UnlStoreError = Error & { readonly _tag: ObserverStoreError['_tag'] };

/** The store method the UNL worker uses: verified snapshots are transactional and not queued. */
export interface UnlStore {
    recordPublisherUnlSnapshot(
        snapshot: UnlSnapshotObservation,
    ): Promise<Result<readonly VerifiedManifestObservation[], UnlStoreError>>;
}
