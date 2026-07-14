import type { NegativeUnlSnapshotObservation, Result } from '@vhs-plus/domain';
import type { Db } from '../db.ts';
import type { PostgresOperationFailedError } from '../errors.ts';
import { recordNegativeUnlSnapshot } from '../repositories/negative-unl.ts';
import { runOp } from './op.ts';

/** The NegativeUNL Postgres write surface. Snapshot writes are transactional and not queued. */
export interface PostgresNegativeUnlStore {
    recordNegativeUnlSnapshot(
        snapshot: NegativeUnlSnapshotObservation,
    ): Promise<Result<void, PostgresOperationFailedError>>;
}

/** Build the concrete Postgres adapter for ledger-derived NegativeUNL interval maintenance. */
export function createPostgresNegativeUnlStore(db: Db): PostgresNegativeUnlStore {
    return {
        recordNegativeUnlSnapshot(snapshot) {
            return runOp('recordNegativeUnlSnapshot', () => recordNegativeUnlSnapshot(db, snapshot));
        },
    };
}
