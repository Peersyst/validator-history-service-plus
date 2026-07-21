import type { LedgerIndex, PublisherMasterPublicKey } from '@vhs-plus/domain';
import { gte, sql } from 'drizzle-orm';
import type { Db } from '../../db.ts';
import { validationRollupDaily, validationRollupHourly } from '../../schema/index.ts';
import {
    acquireValidationRetentionExclusiveLock,
    advanceValidationClassifiedFloor,
    advanceValidationRollupCursor,
    initializeValidationRollupCursor,
    loadOrInitializeValidationRetentionState,
} from '../validation-retention.ts';
import { rebuildFinalizedValidationDays } from './validation-daily-rollups.ts';
import { loadValidationMissingLedgerExclusions } from './validation-exclusions.ts';
import {
    classifyValidationPartition,
    finalizeValidationHours,
    type ValidationPartitionClassificationDiagnostics,
} from './validation-hourly-rollups.ts';
import { isLockTimeoutError } from './lock-timeout.ts';
import {
    loadValidationPartitions,
    retireValidationPartition,
    selectOldestClassifiableValidationPartition,
    selectOldestDroppableValidationPartition,
    type ValidationPartition,
} from './validation-partitions.ts';
import {
    ceilToHourUtc,
    floorToHourUtc,
    loadOldestValidationAnchor,
    loadValidationFinalizationFrontier,
} from './validation-rollup-coverage.ts';

// Row and operation types
//
export interface ValidationCompactionDiagnostics {
    readonly excludedMissingLedgerIndexCount: number;
    readonly excludedMissingLedgerFirstIndex: LedgerIndex | null;
    readonly excludedMissingLedgerLastIndex: LedgerIndex | null;
    readonly excludedInitialUnlLedgerIndexCount: number;
    readonly excludedInitialUnlFirstIndex: LedgerIndex | null;
    readonly excludedInitialUnlLastIndex: LedgerIndex | null;
    readonly excludedInternalUnlLedgerIndexCount: number;
    readonly excludedInternalUnlFirstIndex: LedgerIndex | null;
    readonly excludedInternalUnlLastIndex: LedgerIndex | null;
    readonly cutoverSkippedLedgerIndexCount: number;
    readonly anomalousBelowCursorLedgerIndexCount: number;
    readonly anomalousBelowCursorFirstIndex: LedgerIndex | null;
    readonly anomalousBelowCursorLastIndex: LedgerIndex | null;
}

export type ValidationCompactionStep =
    | {
          readonly kind: 'progressed';
          readonly classifiedPartitionStart: number | null;
          readonly hoursFinalized: number;
          readonly partitionsDropped: number;
          readonly dropBlockedPartitionStart: number | null;
          readonly hasMore: boolean;
          readonly diagnostics: ValidationCompactionDiagnostics;
      }
    | { readonly kind: 'caught_up' }
    | { readonly kind: 'unl_coverage_required' };

interface ClassificationTransactionOutcome {
    readonly classifiedPartitionStart: number | null;
    readonly hoursFinalized: number;
    readonly hasMoreClassifiable: boolean;
    readonly diagnostics: ValidationCompactionDiagnostics;
}

interface RetirementTransactionOutcome {
    readonly droppedPartition: ValidationPartition | null;
    readonly dropBlockedPartitionStart: number | null;
    readonly hasMoreDroppable: boolean;
}

// Write workflows and state transitions
//
/**
 * Run one durable bounded validation-compaction step. Classification/finalization and physical
 * retirement use independent transactions so a contended DROP cannot discard committed history work.
 */
export async function runValidationCompaction(
    db: Db,
    opts: {
        readonly hotWindowLedgers: number;
        readonly configuredPublisherMasterKeys: readonly PublisherMasterPublicKey[];
        readonly confirmedPartitions?: Set<string> | undefined;
    },
): Promise<ValidationCompactionStep> {
    if (opts.configuredPublisherMasterKeys.length === 0) {
        return { kind: 'unl_coverage_required' };
    }

    const classification = await classifyAndFinalizeValidationStep(db, opts);
    const retirement = await retireValidationStep(db, opts.hotWindowLedgers);
    if (retirement.droppedPartition !== null) {
        opts.confirmedPartitions?.delete(retirement.droppedPartition.name);
    }

    const progressed =
        classification.classifiedPartitionStart !== null ||
        classification.hoursFinalized > 0 ||
        retirement.droppedPartition !== null ||
        retirement.dropBlockedPartitionStart !== null;
    if (!progressed) return { kind: 'caught_up' };

    return {
        kind: 'progressed',
        classifiedPartitionStart: classification.classifiedPartitionStart,
        hoursFinalized: classification.hoursFinalized,
        partitionsDropped: retirement.droppedPartition === null ? 0 : 1,
        dropBlockedPartitionStart: retirement.dropBlockedPartitionStart,
        hasMore:
            classification.hasMoreClassifiable ||
            retirement.hasMoreDroppable ||
            retirement.dropBlockedPartitionStart !== null,
        diagnostics: classification.diagnostics,
    };
}

// Private DB helpers
//
async function classifyAndFinalizeValidationStep(
    db: Db,
    opts: {
        readonly hotWindowLedgers: number;
        readonly configuredPublisherMasterKeys: readonly PublisherMasterPublicKey[];
    },
): Promise<ClassificationTransactionOutcome> {
    return db.transaction(
        async (tx) => {
            await acquireValidationRetentionExclusiveLock(tx);
            // The advisory fence waits for prior validation admissions. These SHARE locks keep every
            // external qualification and branch anchor stable through the classification commit.
            await tx.execute(sql`lock table
                public.ledger_branch,
                public.unl_list,
                public.unl_list_entry,
                public.negative_unl
                in share mode`);

            const state = await loadOrInitializeValidationRetentionState(tx);
            const partitions = await loadValidationPartitions(tx);
            let nextRollupHourStart = state.nextRollupHourStart;
            let initialRollupHourStart = state.initialRollupHourStart;
            if ((nextRollupHourStart === null) !== (initialRollupHourStart === null)) {
                throw new Error('validation rollup cursor state is incomplete');
            }

            if (nextRollupHourStart === null && partitions.length > 0) {
                const oldest = partitions[0];
                const active = partitions.at(-1);
                if (oldest === undefined || active === undefined) {
                    throw new Error('validation partition layout unexpectedly empty');
                }
                const oldestAnchor = await loadOldestValidationAnchor(
                    tx,
                    Math.max(state.rawFloorLedgerIndex, oldest.start),
                    active.end,
                );
                if (oldestAnchor !== null) {
                    const initialized =
                        state.rawFloorLedgerIndex === 0 ? floorToHourUtc(oldestAnchor) : ceilToHourUtc(oldestAnchor);
                    await initializeValidationRollupCursor(tx, initialized);
                    await tx.delete(validationRollupHourly).where(gte(validationRollupHourly.hourStart, initialized));
                    await tx
                        .delete(validationRollupDaily)
                        .where(gte(validationRollupDaily.dayStart, floorToDayUtc(initialized)));
                    nextRollupHourStart = initialized;
                    initialRollupHourStart = initialized;
                }
            }

            const partition = selectOldestClassifiableValidationPartition(
                partitions,
                opts.hotWindowLedgers,
                state.classifiedFloorLedgerIndex,
            );
            let classifiedFloorLedgerIndex = state.classifiedFloorLedgerIndex;
            let diagnostics = emptyDiagnostics();
            if (partition !== null) {
                const missing = await loadValidationMissingLedgerExclusions(tx, partition.start, partition.end);
                const classified = await classifyValidationPartition(tx, {
                    partitionStart: partition.start,
                    partitionEnd: partition.end,
                    nextRollupHourStart,
                    initialRollupHourStart,
                    configuredPublisherMasterKeys: opts.configuredPublisherMasterKeys,
                });
                await advanceValidationClassifiedFloor(tx, partition.end);
                classifiedFloorLedgerIndex = Math.max(classifiedFloorLedgerIndex, partition.end);
                diagnostics = toDiagnostics(missing, classified);
            }

            let hoursFinalized = 0;
            if (nextRollupHourStart !== null) {
                const active = partitions.at(-1);
                if (active !== undefined) {
                    const frontier = await loadValidationFinalizationFrontier(
                        tx,
                        classifiedFloorLedgerIndex,
                        active.end,
                    );
                    if (frontier !== null) {
                        const finalized = await finalizeValidationHours(tx, nextRollupHourStart, frontier);
                        hoursFinalized = finalized.hoursFinalized;
                        if (hoursFinalized > 0) {
                            await rebuildFinalizedValidationDays(
                                tx,
                                nextRollupHourStart,
                                finalized.nextRollupHourStart,
                            );
                            await advanceValidationRollupCursor(tx, finalized.nextRollupHourStart);
                        }
                    }
                }
            }

            return {
                classifiedPartitionStart: partition?.start ?? null,
                hoursFinalized,
                hasMoreClassifiable:
                    selectOldestClassifiableValidationPartition(
                        partitions,
                        opts.hotWindowLedgers,
                        classifiedFloorLedgerIndex,
                    ) !== null,
                diagnostics,
            };
        },
        { isolationLevel: 'read committed' },
    );
}

async function retireValidationStep(db: Db, hotWindowLedgers: number): Promise<RetirementTransactionOutcome> {
    let attemptedPartitionStart: number | null = null;
    try {
        return await db.transaction(
            async (tx) => {
                await acquireValidationRetentionExclusiveLock(tx);
                // Retirement needs only a branch-stable snapshot. Holding SHARE through archive and DROP
                // prevents a fork from appearing between those two operations.
                await tx.execute(sql`lock table public.ledger_branch in share mode`);
                const state = await loadOrInitializeValidationRetentionState(tx);
                const partitions = await loadValidationPartitions(tx);
                const partition = selectOldestDroppableValidationPartition(
                    partitions,
                    hotWindowLedgers,
                    state.classifiedFloorLedgerIndex,
                );
                if (partition === null) {
                    return {
                        droppedPartition: null,
                        dropBlockedPartitionStart: null,
                        hasMoreDroppable: false,
                    };
                }

                attemptedPartitionStart = partition.start;
                await retireValidationPartition(tx, partition);
                return {
                    droppedPartition: partition,
                    dropBlockedPartitionStart: null,
                    hasMoreDroppable:
                        selectOldestDroppableValidationPartition(
                            partitions.slice(1),
                            hotWindowLedgers,
                            state.classifiedFloorLedgerIndex,
                        ) !== null,
                };
            },
            { isolationLevel: 'read committed' },
        );
    } catch (error: unknown) {
        if (attemptedPartitionStart !== null && isLockTimeoutError(error)) {
            return {
                droppedPartition: null,
                dropBlockedPartitionStart: attemptedPartitionStart,
                hasMoreDroppable: true,
            };
        }
        throw error;
    }
}

function toDiagnostics(
    missing: {
        readonly count: number;
        readonly firstLedgerIndex: LedgerIndex | null;
        readonly lastLedgerIndex: LedgerIndex | null;
    },
    classified: ValidationPartitionClassificationDiagnostics,
): ValidationCompactionDiagnostics {
    return {
        excludedMissingLedgerIndexCount: missing.count,
        excludedMissingLedgerFirstIndex: missing.firstLedgerIndex,
        excludedMissingLedgerLastIndex: missing.lastLedgerIndex,
        ...classified,
    };
}

function emptyDiagnostics(): ValidationCompactionDiagnostics {
    return {
        excludedMissingLedgerIndexCount: 0,
        excludedMissingLedgerFirstIndex: null,
        excludedMissingLedgerLastIndex: null,
        excludedInitialUnlLedgerIndexCount: 0,
        excludedInitialUnlFirstIndex: null,
        excludedInitialUnlLastIndex: null,
        excludedInternalUnlLedgerIndexCount: 0,
        excludedInternalUnlFirstIndex: null,
        excludedInternalUnlLastIndex: null,
        cutoverSkippedLedgerIndexCount: 0,
        anomalousBelowCursorLedgerIndexCount: 0,
        anomalousBelowCursorFirstIndex: null,
        anomalousBelowCursorLastIndex: null,
    };
}

function floorToDayUtc(d: Date): Date {
    return new Date(Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate()));
}
