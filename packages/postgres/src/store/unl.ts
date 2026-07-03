import { Result, type UnlSnapshotObservation } from '@vhs-plus/domain';
import type { Db } from '../db.ts';
import {
    PostgresOperationFailedError,
    PublisherManifestConflictError,
    UnlSequenceConflictError,
    type ObserverStoreError,
} from '../errors.ts';
import { recordPublisherUnlSnapshot } from '../repositories/unl.ts';
import { loadSigningKeyResolverSnapshot, type SigningKeyResolverSnapshotRow } from '../repositories/validators.ts';

/** The UNL-facing Postgres write surface. Snapshot writes are transactional and not queued. */
export interface PostgresUnlStore {
    recordPublisherUnlSnapshot(snapshot: UnlSnapshotObservation): Promise<Result<void, ObserverStoreError>>;
    loadSigningKeyResolverSnapshot(): Promise<Result<readonly SigningKeyResolverSnapshotRow[], ObserverStoreError>>;
}

export function createPostgresUnlStore(db: Db): PostgresUnlStore {
    return {
        async recordPublisherUnlSnapshot(snapshot) {
            try {
                await recordPublisherUnlSnapshot(db, snapshot);
                return Result.ok();
            } catch (cause: unknown) {
                if (cause instanceof UnlSequenceConflictError || cause instanceof PublisherManifestConflictError) {
                    return Result.err(cause);
                }
                return Result.err(new PostgresOperationFailedError({ operation: 'recordPublisherUnlSnapshot', cause }));
            }
        },
        async loadSigningKeyResolverSnapshot() {
            try {
                return Result.ok(await loadSigningKeyResolverSnapshot(db));
            } catch (cause: unknown) {
                return Result.err(
                    new PostgresOperationFailedError({ operation: 'loadSigningKeyResolverSnapshot', cause }),
                );
            }
        },
    };
}
