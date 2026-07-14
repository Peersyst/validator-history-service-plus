import { Result } from '@vhs-plus/domain';
import type { Db } from '../db.ts';
import type { PostgresOperationFailedError } from '../errors.ts';
import {
    pruneExpired,
    retentionPolicies,
    type RetentionDays,
    type RetentionOutcome,
} from '../repositories/retention.ts';
import { runOp } from './op.ts';

/**
 * The retention-facing Postgres write surface: one bounded, batched delete pass over the policy list,
 * driven from a scheduler tick. The caller passes only the windows; which tables and columns get pruned
 * is owned by {@link retentionPolicies} in packages/postgres.
 */
export interface PostgresRetentionStore {
    pruneExpired(days: RetentionDays): Promise<Result<readonly RetentionOutcome[], PostgresOperationFailedError>>;
}

export function createPostgresRetentionStore(db: Db): PostgresRetentionStore {
    return {
        pruneExpired(days) {
            return runOp('pruneExpired', () => pruneExpired(db, retentionPolicies(days)));
        },
    };
}
