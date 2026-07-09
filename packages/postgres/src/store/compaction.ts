import { Result } from '@vhs-plus/domain';
import type { Db } from '../db.ts';
import type { ObserverStoreError } from '../errors.ts';
import {
    pruneOps,
    runValidationCompaction,
    type OpsPruneSummary,
    type ValidationCompactionSummary,
} from '../repositories/compaction.ts';
import { runProbeCompaction, type ProbeCompactionSummary } from '../repositories/probe-rollups.ts';
import { runOp } from './op.ts';

/** The retention-facing Postgres write surface, driven directly from a scheduler tick. */
export interface PostgresCompactionStore {
    runValidationCompaction(opts: {
        readonly hotWindowLedgers: number;
    }): Promise<Result<ValidationCompactionSummary, ObserverStoreError>>;
    runProbeCompaction(opts: {
        readonly hotWindowMs: number;
    }): Promise<Result<ProbeCompactionSummary, ObserverStoreError>>;
    pruneOps(opts: {
        readonly opsRetentionDays: number;
        readonly hourlyRetentionDays: number;
        readonly dailyRetentionDays: number;
    }): Promise<Result<OpsPruneSummary, ObserverStoreError>>;
}

/**
 * Build the concrete Postgres adapter for the compaction scheduler seam. The injected `now` feeds the
 * probe drop boundary through the same shared function the admission guard reads.
 */
export function createPostgresCompactionStore(db: Db, now: () => Date): PostgresCompactionStore {
    return {
        runValidationCompaction(opts) {
            return runOp('runValidationCompaction', () => runValidationCompaction(db, opts));
        },
        runProbeCompaction(opts) {
            return runOp('runProbeCompaction', () => runProbeCompaction(db, { hotWindowMs: opts.hotWindowMs, now: now() }));
        },
        pruneOps(opts) {
            return runOp('pruneOps', () => pruneOps(db, opts));
        },
    };
}
