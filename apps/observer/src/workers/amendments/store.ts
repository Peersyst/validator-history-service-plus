import type { AmendmentFeatureSnapshotObservation, Result } from '@vhs-plus/domain';
import type { ObserverStoreError } from '@vhs-plus/postgres';

/**
 * Tagged amendment-store failure surfaced by the amendment refresh worker. The tag is narrowed to the
 * store's own error union (type-only, in the allowed dependency direction) so a tag rename in
 * packages/postgres fails compilation at the worker boundary instead of silently misrouting the diagnostic.
 */
export type AmendmentStoreError = Error & { readonly _tag: ObserverStoreError['_tag'] };

/** The store method the amendment worker uses: accepted snapshots are transactional and not queued. */
export interface AmendmentStore {
    recordFeatureSnapshot(snapshot: AmendmentFeatureSnapshotObservation): Promise<Result<void, AmendmentStoreError>>;
}
