import { Result, type AmendmentFeatureSnapshotObservation } from '@vhs-plus/domain';
import type { Db } from '../db.ts';
import type { ObserverStoreError } from '../errors.ts';
import { recordFeatureSnapshot } from '../repositories/amendments.ts';
import { runStoreOp } from './run-store-op.ts';

export interface PostgresAmendmentStore {
    recordFeatureSnapshot(snapshot: AmendmentFeatureSnapshotObservation): Promise<Result<void, ObserverStoreError>>;
}

export function createPostgresAmendmentStore(db: Db): PostgresAmendmentStore {
    return {
        recordFeatureSnapshot(snapshot) {
            return runStoreOp('recordFeatureSnapshot', () => recordFeatureSnapshot(db, snapshot));
        },
    };
}
