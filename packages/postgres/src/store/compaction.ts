import { Result } from '@vhs-plus/domain';
import type { Db } from '../db.ts';
import { PostgresOperationFailedError, type ObserverStoreError } from '../errors.ts';
import {
    pruneOps,
    runValidationCompaction,
    type OpsPruneSummary,
    type ValidationCompactionSummary,
} from '../repositories/compaction.ts';

/** The retention-facing Postgres write surface, driven directly from a scheduler tick. */
export interface PostgresCompactionStore {
    runValidationCompaction(opts: {
        readonly hotWindowLedgers: number;
    }): Promise<Result<ValidationCompactionSummary, ObserverStoreError>>;
    pruneOps(opts: {
        readonly opsRetentionDays: number;
        readonly hourlyRetentionDays: number;
        readonly dailyRetentionDays: number;
    }): Promise<Result<OpsPruneSummary, ObserverStoreError>>;
}

/** Build the concrete Postgres adapter for the compaction scheduler seam. */
export function createPostgresCompactionStore(db: Db): PostgresCompactionStore {
    return {
        async runValidationCompaction(opts) {
            try {
                return Result.ok(await runValidationCompaction(db, opts));
            } catch (cause: unknown) {
                return Result.err(new PostgresOperationFailedError({ operation: 'runValidationCompaction', cause }));
            }
        },

        async pruneOps(opts) {
            try {
                return Result.ok(await pruneOps(db, opts));
            } catch (cause: unknown) {
                return Result.err(new PostgresOperationFailedError({ operation: 'pruneOps', cause }));
            }
        },
    };
}
