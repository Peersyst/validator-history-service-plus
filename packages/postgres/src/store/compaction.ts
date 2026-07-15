import type { Result, PublisherMasterPublicKey } from '@vhs-plus/domain';
import type { Db } from '../db.ts';
import type { PostgresOperationFailedError } from '../errors.ts';
import { runValidationCompaction, type ValidationCompactionSummary } from '../repositories/compaction/validation.ts';
import {
    runProbeCompaction,
    type ProbeCompactionSummary,
    type ProbeRollupRuntimeState,
} from '../repositories/compaction/probe.ts';
import { runOp } from './op.ts';

/** The compaction-facing Postgres write surface: partition drops and rollup aggregation, driven from a scheduler tick. */
export interface PostgresCompactionStore {
    runValidationCompaction(opts: {
        readonly hotWindowLedgers: number;
        readonly configuredPublisherMasterKeys: readonly PublisherMasterPublicKey[];
    }): Promise<Result<ValidationCompactionSummary, PostgresOperationFailedError>>;
    runProbeCompaction(opts: {
        readonly hotWindowMs: number;
    }): Promise<Result<ProbeCompactionSummary, PostgresOperationFailedError>>;
}

/**
 * Build the concrete Postgres adapter for the compaction scheduler interface. The injected `now` feeds the
 * probe drop boundary through the same shared function the admission guard reads.
 */
export function createPostgresCompactionStore(
    db: Db,
    now: () => Date,
    runtime?: {
        readonly confirmedPartitions: Set<string>;
        readonly probeRollups: ProbeRollupRuntimeState;
    },
): PostgresCompactionStore {
    return {
        runValidationCompaction(opts) {
            return runOp('runValidationCompaction', () =>
                runValidationCompaction(db, { ...opts, confirmedPartitions: runtime?.confirmedPartitions }),
            );
        },
        runProbeCompaction(opts) {
            return runOp('runProbeCompaction', () =>
                runProbeCompaction(db, {
                    hotWindowMs: opts.hotWindowMs,
                    now: now(),
                    confirmedPartitions: runtime?.confirmedPartitions,
                    runtimeState: runtime?.probeRollups,
                }),
            );
        },
    };
}
