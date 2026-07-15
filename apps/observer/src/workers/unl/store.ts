import type { Result, UnlSnapshotObservation, VerifiedManifestObservation } from '@vhs-plus/domain';

/**
 * UNL-store failure surfaced by the UNL refresh worker. Unlike the other worker store interfaces, this one
 * classifies the failure: the two conflict tags are permanent divergent-evidence rejections, while
 * everything else is a retryable store failure. The tags are declared locally (not imported from the
 * global postgres error registry) so the interface advertises only what the UNL workflow can produce. A tag
 * rename in packages/postgres still fails compilation where the facade is wired into this store.
 */
export type UnlStoreError = Error & {
    readonly _tag: 'PostgresOperationFailed' | 'UnlSequenceConflict' | 'PublisherManifestConflict';
};

/** The store method the UNL worker uses: verified snapshots are transactional and not queued. */
export interface UnlStore {
    recordPublisherUnlSnapshot(
        snapshot: UnlSnapshotObservation,
    ): Promise<Result<readonly VerifiedManifestObservation[], UnlStoreError>>;
}
