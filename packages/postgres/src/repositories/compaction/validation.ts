import type { LedgerIndex, PublisherMasterPublicKey } from '@vhs-plus/domain';
import { sql } from 'drizzle-orm';
import type { Db } from '../../db.ts';
import {
    acquireValidationRetentionExclusiveLock,
    loadOrInitializeValidationRawFloor,
} from '../validation-retention.ts';
import { rebuildValidationDailyRollups } from './validation-daily-rollups.ts';
import { rebuildValidationHourlyRollups } from './validation-hourly-rollups.ts';
import { checkValidationLedgerContinuity } from './validation-ledger-continuity.ts';
import { loadValidationPartitions, retireValidationPartitions } from './validation-partitions.ts';
import { coveredHourRange, loadValidationRollupCoverage } from './validation-rollup-coverage.ts';

// Row and operation types
//
interface ValidationCompactionCounters {
    /** Distinct hours whose per-validator rollup rows were recomputed this run. */
    readonly hoursRecomputed: number;
    /** Distinct UTC days whose rollup rows were recomputed this run. */
    readonly daysRecomputed: number;
    /** Complete partitions dropped this run. */
    readonly partitionsDropped: number;
    /** Complete partitions left in place because DROP could not take its lock in time. */
    readonly partitionsSkippedOnLock: number;
    /**
     * True when partition drops were withheld because the oldest complete partition has no raw or
     * corroborated-ledger fact from which exact missing indexes can be enumerated safely.
     */
    readonly dropsWithheldNoCoverage: boolean;
}

/** Outcome of one validation-compaction run, including bounded exact gaps when backfill is required. */
export type ValidationCompactionSummary =
    | (ValidationCompactionCounters & { readonly kind: 'complete' })
    | (ValidationCompactionCounters & { readonly kind: 'unl_coverage_required' })
    | (ValidationCompactionCounters & {
          readonly kind: 'ledger_backfill_required';
          readonly missingLedgerIndexCount: number;
          readonly missingLedgerIndexes: readonly LedgerIndex[];
      });

// Write workflows and state transitions
//
/**
 * Recompute the per-validator hourly and daily validation rollups from still-present raw partitions,
 * then drop complete partitions beyond the retention window. Every stage is a replacement rebuild or an
 * idempotent DROP, so re-running after a crash converges to the same state.
 *
 * Retention is counted in whole partitions. With P equal to the validation partition size and W equal to
 * hotWindowLedgers, the newest partition is the active one being written and the rest are complete. We keep
 * the newest 2*(W/P) complete partitions plus the active partition, so raw retention spans roughly 2W through
 * 2W+P ledgers as the active partition fills. This guarantees an hour is rolled up before its partition drops.
 *
 * That guarantee only holds while ledger close times anchor the coverage window. If the ledger-close stream is
 * down while validations keep writing, compaction withholds every drop until coverage recovers. Unaggregated
 * history is never traded away to reclaim disk.
 */
export async function runValidationCompaction(
    db: Db,
    opts: {
        readonly hotWindowLedgers: number;
        readonly configuredPublisherMasterKeys: readonly PublisherMasterPublicKey[];
        readonly confirmedPartitions?: Set<string> | undefined;
    },
): Promise<ValidationCompactionSummary> {
    if (opts.configuredPublisherMasterKeys.length === 0) {
        return unlCoverageRequiredSummary();
    }
    return db.transaction(async (tx) => {
        await acquireValidationRetentionExclusiveLock(tx);
        // READ COMMITTED takes a fresh snapshot after the advisory fence has waited for prior validation
        // writers. SHARE locks then freeze every external evidence table until rollup, DROP, and floor commit.
        await tx.execute(sql`lock table
            public.ledger_branch,
            public.unl_list,
            public.unl_list_entry,
            public.negative_unl
            in share mode`);
        const rawFloorLedgerIndex = await loadOrInitializeValidationRawFloor(tx);
        const partitions = await loadValidationPartitions(tx);

        // Fewer than two partitions means nothing is complete yet: the sole partition is still active.
        if (partitions.length < 2) {
            return emptyCompleteSummary(false);
        }

        const [oldestPartition] = partitions;
        const activePartition = partitions.at(-1);
        if (oldestPartition === undefined || activePartition === undefined) {
            throw new Error('validation partition layout unexpectedly empty after length check');
        }
        const oldestPresentStart = oldestPartition.start;
        const activeStart = activePartition.start;

        const ledgerContinuity = await checkValidationLedgerContinuity(tx, oldestPresentStart, activeStart);
        if (ledgerContinuity.kind === 'unanchored') {
            return emptyCompleteSummary(true);
        }
        if (ledgerContinuity.kind === 'missing') {
            return {
                kind: 'ledger_backfill_required',
                missingLedgerIndexCount: ledgerContinuity.total,
                missingLedgerIndexes: ledgerContinuity.indexes,
                hoursRecomputed: 0,
                daysRecomputed: 0,
                partitionsDropped: 0,
                partitionsSkippedOnLock: 0,
                dropsWithheldNoCoverage: false,
            };
        }

        const coverage = await loadValidationRollupCoverage(tx, oldestPresentStart, activeStart);
        if (coverage === null) {
            return emptyCompleteSummary(true);
        }

        const coveredHours = coveredHourRange(
            coverage,
            rawFloorLedgerIndex === 0 ? 'observer_start' : 'retention_floor',
        );
        const hourly = await rebuildValidationHourlyRollups(tx, {
            coveredHours,
            oldestPresentStart,
            activeStart,
            configuredPublisherMasterKeys: opts.configuredPublisherMasterKeys,
        });
        if (hourly.kind === 'unl_coverage_required') {
            return unlCoverageRequiredSummary();
        }
        const daysRecomputed = await rebuildValidationDailyRollups(tx, coveredHours);
        const retirement = await retireValidationPartitions(tx, {
            partitions,
            hotWindowLedgers: opts.hotWindowLedgers,
            rawFloorLedgerIndex,
            confirmedPartitions: opts.confirmedPartitions,
        });

        return {
            kind: 'complete',
            hoursRecomputed: hourly.hoursRecomputed,
            daysRecomputed,
            partitionsDropped: retirement.partitionsDropped,
            partitionsSkippedOnLock: retirement.partitionsSkippedOnLock,
            dropsWithheldNoCoverage: false,
        };
    });
}

// Private row builders and merge rules
//
function emptyCompleteSummary(dropsWithheldNoCoverage: boolean): ValidationCompactionSummary {
    return {
        kind: 'complete',
        hoursRecomputed: 0,
        daysRecomputed: 0,
        partitionsDropped: 0,
        partitionsSkippedOnLock: 0,
        dropsWithheldNoCoverage,
    };
}

function unlCoverageRequiredSummary(): ValidationCompactionSummary {
    return {
        kind: 'unl_coverage_required',
        hoursRecomputed: 0,
        daysRecomputed: 0,
        partitionsDropped: 0,
        partitionsSkippedOnLock: 0,
        dropsWithheldNoCoverage: false,
    };
}
