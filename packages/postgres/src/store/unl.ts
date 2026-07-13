import {
    Result,
    type NegativeUnlSnapshotObservation,
    type UnlSnapshotObservation,
    type VerifiedManifestObservation,
} from '@vhs-plus/domain';
import type { Db } from '../db.ts';
import { PostgresOperationFailedError, PublisherManifestConflictError, UnlSequenceConflictError } from '../errors.ts';
import { recordNegativeUnlSnapshot, recordPublisherUnlSnapshot } from '../repositories/unl.ts';
import { runOp } from './op.ts';

/** The UNL-facing Postgres write surface. Snapshot writes are transactional and not queued. */
export interface PostgresUnlStore {
    // Divergent evidence for one publisher list or manifest sequence surfaces as the matching tagged
    // conflict so the worker can report a permanent conflict instead of a retryable store failure.
    recordPublisherUnlSnapshot(
        snapshot: UnlSnapshotObservation,
    ): Promise<
        Result<
            readonly VerifiedManifestObservation[],
            PostgresOperationFailedError | UnlSequenceConflictError | PublisherManifestConflictError
        >
    >;
    recordNegativeUnlSnapshot(
        snapshot: NegativeUnlSnapshotObservation,
    ): Promise<Result<void, PostgresOperationFailedError>>;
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
