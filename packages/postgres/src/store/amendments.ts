import { Result, type AmendmentFeatureSnapshotObservation } from '@vhs-plus/domain';
import type { Db } from '../db.ts';
import type { ObserverStoreError } from '../errors.ts';
import { recordFeatureSnapshot } from '../repositories/amendments.ts';
import { runOp } from './op.ts';

export interface PostgresAmendmentStore {
    recordFeatureSnapshot(snapshot: AmendmentFeatureSnapshotObservation): Promise<Result<void, ObserverStoreError>>;
}

export function createPostgresAmendmentStore(db: Db): PostgresAmendmentStore {
    return {
        recordFeatureSnapshot(snapshot) {
            return runOp('recordFeatureSnapshot', () => recordFeatureSnapshot(db, snapshot));
        },
    };
}
