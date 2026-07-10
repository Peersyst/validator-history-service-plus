import {
    Result,
    type NegativeUnlSnapshotObservation,
    type UnlSnapshotObservation,
    type VerifiedManifestObservation,
} from '@vhs-plus/domain';
import type { Db } from '../db.ts';
import {
    PostgresOperationFailedError,
    PublisherManifestConflictError,
    UnlSequenceConflictError,
    type ObserverStoreError,
} from '../errors.ts';
import { recordNegativeUnlSnapshot, recordPublisherUnlSnapshot } from '../repositories/unl.ts';
import { runOp } from './op.ts';

/** The UNL-facing Postgres write surface. Snapshot writes are transactional and not queued. */
export interface PostgresUnlStore {
    recordPublisherUnlSnapshot(
        snapshot: UnlSnapshotObservation,
    ): Promise<Result<readonly VerifiedManifestObservation[], ObserverStoreError>>;
    recordNegativeUnlSnapshot(snapshot: NegativeUnlSnapshotObservation): Promise<Result<void, ObserverStoreError>>;
}

export function createPostgresUnlStore(db: Db): PostgresUnlStore {
    return {
        async recordPublisherUnlSnapshot(snapshot) {
            try {
                const acceptedManifests = await recordPublisherUnlSnapshot(db, snapshot);
                return Result.ok(acceptedManifests);
            } catch (cause: unknown) {
                if (cause instanceof UnlSequenceConflictError || cause instanceof PublisherManifestConflictError) {
                    return Result.err(cause);
                }
                return Result.err(new PostgresOperationFailedError({ operation: 'recordPublisherUnlSnapshot', cause }));
            }
        },
        recordNegativeUnlSnapshot(snapshot) {
            return runOp('recordNegativeUnlSnapshot', () => recordNegativeUnlSnapshot(db, snapshot));
        },
    };
}
