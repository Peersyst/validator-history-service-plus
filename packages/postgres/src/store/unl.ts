import { Result, type NegativeUnlSnapshotObservation, type UnlSnapshotObservation } from '@vhs-plus/domain';
import type { Db } from '../db.ts';
import {
    PostgresOperationFailedError,
    PublisherManifestConflictError,
    UnlSequenceConflictError,
    type ObserverStoreError,
} from '../errors.ts';
import { recordNegativeUnlSnapshot, recordPublisherUnlSnapshot } from '../repositories/unl.ts';
import { runStoreOp } from './run-store-op.ts';

/** The UNL-facing Postgres write surface. Snapshot writes are transactional and not queued. */
export interface PostgresUnlStore {
    recordPublisherUnlSnapshot(snapshot: UnlSnapshotObservation): Promise<Result<void, ObserverStoreError>>;
    recordNegativeUnlSnapshot(snapshot: NegativeUnlSnapshotObservation): Promise<Result<void, ObserverStoreError>>;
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
        recordNegativeUnlSnapshot(snapshot) {
            return runStoreOp('recordNegativeUnlSnapshot', () => recordNegativeUnlSnapshot(db, snapshot));
        },
    };
}
