import type { LedgerIndex, PublisherMasterPublicKey } from '@vhs-plus/domain';
import { sql } from 'drizzle-orm';
import type { Db } from '../../db.ts';
import {
    acquireValidationRetentionExclusiveLock,
    loadOrInitializeValidationRawFloor,
} from '../validation-retention.ts';
import { rebuildValidationDailyRollups } from './validation-daily-rollups.ts';
import { rebuildValidationHourlyRollups } from './validation-hourly-rollups.ts';
import { loadValidationMissingLedgerExclusions } from './validation-exclusions.ts';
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
    /** Distinct raw-validation ledger indexes excluded because no live ledger branch was recorded. */
    readonly excludedMissingLedgerIndexCount: number;
    readonly excludedMissingLedgerFirstIndex: LedgerIndex | null;
    readonly excludedMissingLedgerLastIndex: LedgerIndex | null;
    /** Initial ledger-index prefix excluded before any configured publisher had an eligible UNL. */
    readonly excludedInitialUnlLedgerIndexCount: number;
    readonly excludedInitialUnlFirstIndex: LedgerIndex | null;
    readonly excludedInitialUnlLastIndex: LedgerIndex | null;
    /** Later ledger indexes excluded because no configured publisher had an eligible UNL. */
    readonly excludedInternalUnlLedgerIndexCount: number;
    readonly excludedInternalUnlFirstIndex: LedgerIndex | null;
    readonly excludedInternalUnlLastIndex: LedgerIndex | null;
}

/** Outcome of one sparse-history validation-compaction run. */
export type ValidationCompactionSummary =
    | (ValidationCompactionCounters & { readonly kind: 'complete' })
    | (ValidationCompactionCounters & { readonly kind: 'unl_coverage_required' });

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
 * 2W+P ledgers as the active partition fills.
 *
 * Rollups use only stored live-correlated ledger branches. Validation-bearing indexes without a branch and
 * indexes where no configured publisher has an eligible UNL are diagnosed and excluded, then normal raw
 * retention may remove them. One eligible configured publisher is sufficient; multiple eligible lists are unioned.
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
            return emptyCompleteSummary();
        }

        const [oldestPartition] = partitions;
        const activePartition = partitions.at(-1);
        if (oldestPartition === undefined || activePartition === undefined) {
            throw new Error('validation partition layout unexpectedly empty after length check');
        }
        const oldestPresentStart = oldestPartition.start;
        const activeStart = activePartition.start;

        const missingLedgerExclusions = await loadValidationMissingLedgerExclusions(
            tx,
            oldestPresentStart,
            activeStart,
        );
        const coverage = await loadValidationRollupCoverage(tx, oldestPresentStart, activeStart);
        const lowerBoundary = rawFloorLedgerIndex === 0 ? 'observer_start' : 'retention_floor';
        const coveredHours = coverage === null ? null : coveredHourRange(coverage, lowerBoundary);
        const hourly = await rebuildValidationHourlyRollups(tx, {
            coveredHours,
            oldestPresentStart,
            activeStart,
            configuredPublisherMasterKeys: opts.configuredPublisherMasterKeys,
        });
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
            excludedMissingLedgerIndexCount: missingLedgerExclusions.count,
            excludedMissingLedgerFirstIndex: missingLedgerExclusions.firstLedgerIndex,
            excludedMissingLedgerLastIndex: missingLedgerExclusions.lastLedgerIndex,
            excludedInitialUnlLedgerIndexCount: hourly.excludedInitialUnlLedgerIndexCount,
            excludedInitialUnlFirstIndex: hourly.excludedInitialUnlFirstIndex,
            excludedInitialUnlLastIndex: hourly.excludedInitialUnlLastIndex,
            excludedInternalUnlLedgerIndexCount: hourly.excludedInternalUnlLedgerIndexCount,
            excludedInternalUnlFirstIndex: hourly.excludedInternalUnlFirstIndex,
            excludedInternalUnlLastIndex: hourly.excludedInternalUnlLastIndex,
        };
    });
}

// Private row builders and merge rules
//
function emptyCompleteSummary(): ValidationCompactionSummary {
    return {
        kind: 'complete',
        hoursRecomputed: 0,
        daysRecomputed: 0,
        partitionsDropped: 0,
        partitionsSkippedOnLock: 0,
        excludedMissingLedgerIndexCount: 0,
        excludedMissingLedgerFirstIndex: null,
        excludedMissingLedgerLastIndex: null,
        excludedInitialUnlLedgerIndexCount: 0,
        excludedInitialUnlFirstIndex: null,
        excludedInitialUnlLastIndex: null,
        excludedInternalUnlLedgerIndexCount: 0,
        excludedInternalUnlFirstIndex: null,
        excludedInternalUnlLastIndex: null,
    };
}

function unlCoverageRequiredSummary(): ValidationCompactionSummary {
    return {
        kind: 'unl_coverage_required',
        hoursRecomputed: 0,
        daysRecomputed: 0,
        partitionsDropped: 0,
        partitionsSkippedOnLock: 0,
        excludedMissingLedgerIndexCount: 0,
        excludedMissingLedgerFirstIndex: null,
        excludedMissingLedgerLastIndex: null,
        excludedInitialUnlLedgerIndexCount: 0,
        excludedInitialUnlFirstIndex: null,
        excludedInitialUnlLastIndex: null,
        excludedInternalUnlLedgerIndexCount: 0,
        excludedInternalUnlFirstIndex: null,
        excludedInternalUnlLastIndex: null,
    };
}
