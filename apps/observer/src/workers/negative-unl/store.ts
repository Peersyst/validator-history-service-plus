import type { NegativeUnlSnapshotObservation, Result } from '@vhs-plus/domain';
import type { ObserverStoreError } from '@vhs-plus/postgres';

/**
 * Tagged NegativeUNL-store failure surfaced by the NegativeUNL refresh worker. The tag is narrowed to
 * the store's own error union (type-only, in the allowed dependency direction) so a tag rename in
 * packages/postgres fails compilation at the worker boundary instead of silently misrouting the diagnostic.
 */
export type NegativeUnlStoreError = Error & { readonly _tag: ObserverStoreError['_tag'] };

/** The store method the NegativeUNL worker uses: accepted snapshots are transactional and not queued. */
export interface NegativeUnlStore {
    recordNegativeUnlSnapshot(snapshot: NegativeUnlSnapshotObservation): Promise<Result<void, NegativeUnlStoreError>>;
}
