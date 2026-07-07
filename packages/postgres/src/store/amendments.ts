import { Result, type AmendmentFeatureSnapshotObservation } from '@vhs-plus/domain';
import type { Db } from '../db.ts';
import { PostgresOperationFailedError, type ObserverStoreError } from '../errors.ts';
import { recordFeatureSnapshot } from '../repositories/amendments.ts';

export interface PostgresAmendmentStore {
    recordFeatureSnapshot(snapshot: AmendmentFeatureSnapshotObservation): Promise<Result<void, ObserverStoreError>>;
}

export function createPostgresAmendmentStore(db: Db): PostgresAmendmentStore {
    return {
        async recordFeatureSnapshot(snapshot) {
            try {
                await recordFeatureSnapshot(db, snapshot);
                return Result.ok();
            } catch (cause: unknown) {
                return Result.err(new PostgresOperationFailedError({ operation: 'recordFeatureSnapshot', cause }));
            }
        },
    };
}
