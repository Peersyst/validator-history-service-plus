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
    type ValidationContributionSummary,
    type ValidationPartitionClassificationDiagnostics,
} from './validation-hourly-rollups.ts';
import { isLockTimeoutError } from './lock-timeout.ts';
import {
    countClassifiableValidationPartitions,
    countValidationRetirementCandidates,
    loadValidationPartitions,
    retireValidationPartition,
    selectOldestClassifiableValidationPartition,
    selectOldestValidationRetirementCandidate,
    type ValidationPartition,
    type ValidationPendingContributionSummary,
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

/** Exact half-open raw-ledger partition range handled by one operation. */
export interface ValidationPartitionRange {
    readonly start: number;
    readonly endExclusive: number;
}

/** Exact half-open UTC hour range handled by one operation. */
export interface ValidationHourRange {
    readonly hourStart: Date;
    readonly hourEndExclusive: Date;
}

/** Result of the bounded raw-partition classification operation. */
export type ValidationClassificationSummary =
    | { readonly kind: 'none' }
    | {
          readonly kind: 'classified';
          readonly range: ValidationPartitionRange;
          readonly contributions: ValidationContributionSummary;
      };

/** Result of publishing a complete contiguous hourly range. */
export type ValidationFinalizationSummary =
    | { readonly kind: 'none' }
    | {
          readonly kind: 'finalized';
          readonly range: ValidationHourRange;
          readonly hourCount: number;
          readonly rollups: {
              readonly rowCount: number;
              readonly distinctValidatorCount: number;
          };
      };

/** Result of the independent raw-partition retirement transaction. */
export type ValidationRetirementSummary =
    | { readonly kind: 'none' }
    | { readonly kind: 'retired'; readonly range: ValidationPartitionRange }
    | {
          readonly kind: 'deferred';
          readonly range: ValidationPartitionRange;
          readonly reason: 'pending_contributions';
          readonly pending: ValidationPendingContributionSummary;
      }
    | {
          readonly kind: 'deferred';
          readonly range: ValidationPartitionRange;
          readonly reason: 'drop_lock_timeout';
      };

/** Exact work still eligible after this bounded compaction run. */
export interface ValidationCompactionBacklog {
    readonly classifiablePartitionCount: number;
    readonly retirementCandidateCount: number;
}

export type ValidationCompactionStep =
    | {
          readonly kind: 'progressed';
          readonly classification: ValidationClassificationSummary;
          readonly finalization: ValidationFinalizationSummary;
          readonly retirement: ValidationRetirementSummary;
          readonly backlog: ValidationCompactionBacklog;
          readonly diagnostics: ValidationCompactionDiagnostics;
      }
    | {
          readonly kind: 'deferred';
          readonly retirement: Extract<ValidationRetirementSummary, { readonly kind: 'deferred' }>;
          readonly backlog: ValidationCompactionBacklog;
      }
    | {
          readonly kind: 'partial_failure';
          readonly classification: ValidationClassificationSummary;
          readonly finalization: ValidationFinalizationSummary;
          readonly backlog: { readonly kind: 'unavailable' };
          readonly diagnostics: ValidationCompactionDiagnostics;
          readonly retirementError: unknown;
      }
    | { readonly kind: 'caught_up' }
    | { readonly kind: 'unl_coverage_required' };

interface ClassificationTransactionOutcome {
    readonly classification: ValidationClassificationSummary;
    readonly finalization: ValidationFinalizationSummary;
    readonly diagnostics: ValidationCompactionDiagnostics;
}

interface RetirementTransactionOutcome {
    readonly retirement: ValidationRetirementSummary;
    readonly backlog: ValidationCompactionBacklog;
    readonly droppedPartitionName: string | null;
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
    const committedHistory =
        classification.classification.kind === 'classified' || classification.finalization.kind === 'finalized';
    let retirement: RetirementTransactionOutcome;
    try {
        retirement = await retireValidationStep(db, opts.hotWindowLedgers);
    } catch (retirementError: unknown) {
        if (!committedHistory) throw retirementError;
        return {
            kind: 'partial_failure',
            classification: classification.classification,
            finalization: classification.finalization,
            backlog: { kind: 'unavailable' },
            diagnostics: classification.diagnostics,
            retirementError,
        };
    }
    if (retirement.droppedPartitionName !== null) {
        opts.confirmedPartitions?.delete(retirement.droppedPartitionName);
    }

    if (!committedHistory && retirement.retirement.kind === 'deferred') {
        return {
            kind: 'deferred',
            retirement: retirement.retirement,
            backlog: retirement.backlog,
        };
    }
    if (!committedHistory && retirement.retirement.kind === 'none') return { kind: 'caught_up' };

    return {
        kind: 'progressed',
        classification: classification.classification,
        finalization: classification.finalization,
        retirement: retirement.retirement,
        backlog: retirement.backlog,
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
            let classification: ValidationClassificationSummary = { kind: 'none' };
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
                classification = {
                    kind: 'classified',
                    range: partitionRange(partition),
                    contributions: classified.contributions,
                };
                diagnostics = toDiagnostics(missing, classified.diagnostics);
            }

            let finalization: ValidationFinalizationSummary = { kind: 'none' };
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
                        if (finalized.hoursFinalized > 0) {
                            await rebuildFinalizedValidationDays(
                                tx,
                                nextRollupHourStart,
                                finalized.nextRollupHourStart,
                            );
                            await advanceValidationRollupCursor(tx, finalized.nextRollupHourStart);
                            finalization = {
                                kind: 'finalized',
                                range: {
                                    hourStart: nextRollupHourStart,
                                    hourEndExclusive: finalized.nextRollupHourStart,
                                },
                                hourCount: finalized.hoursFinalized,
                                rollups: {
                                    rowCount: finalized.rollupRowCount,
                                    distinctValidatorCount: finalized.distinctValidatorCount,
                                },
                            };
                        }
                    }
                }
            }

            return {
                classification,
                finalization,
                diagnostics,
            };
        },
        { isolationLevel: 'read committed' },
    );
}

async function retireValidationStep(db: Db, hotWindowLedgers: number): Promise<RetirementTransactionOutcome> {
    return db.transaction(
        async (tx) => {
            await acquireValidationRetentionExclusiveLock(tx);
            const state = await loadOrInitializeValidationRetentionState(tx);
            const partitions = await loadValidationPartitions(tx);
            const partition = selectOldestValidationRetirementCandidate(
                partitions,
                hotWindowLedgers,
                state.classifiedFloorLedgerIndex,
            );

            let retirement: ValidationRetirementSummary = { kind: 'none' };
            let droppedPartitionName: string | null = null;
            if (partition !== null) {
                try {
                    const retired = await tx.transaction((retirementTx) =>
                        retireValidationPartition(retirementTx, partition),
                    );
                    if (retired.kind === 'deferred') {
                        retirement = {
                            kind: 'deferred',
                            range: partitionRange(partition),
                            reason: retired.reason,
                            pending: retired.pending,
                        };
                    } else {
                        retirement = { kind: 'retired', range: partitionRange(partition) };
                        droppedPartitionName = partition.name;
                    }
                } catch (error: unknown) {
                    if (!isLockTimeoutError(error)) throw error;
                    retirement = {
                        kind: 'deferred',
                        range: partitionRange(partition),
                        reason: 'drop_lock_timeout',
                    };
                }
            }

            return {
                retirement,
                backlog: await loadValidationCompactionBacklog(tx, hotWindowLedgers),
                droppedPartitionName,
            };
        },
        { isolationLevel: 'read committed' },
    );
}

async function loadValidationCompactionBacklog(db: Db, hotWindowLedgers: number): Promise<ValidationCompactionBacklog> {
    const state = await loadOrInitializeValidationRetentionState(db);
    const partitions = await loadValidationPartitions(db);
    return {
        classifiablePartitionCount: countClassifiableValidationPartitions(
            partitions,
            hotWindowLedgers,
            state.classifiedFloorLedgerIndex,
        ),
        retirementCandidateCount: countValidationRetirementCandidates(
            partitions,
            hotWindowLedgers,
            state.classifiedFloorLedgerIndex,
        ),
    };
}

function partitionRange(partition: ValidationPartition): ValidationPartitionRange {
    return { start: partition.start, endExclusive: partition.end };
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
