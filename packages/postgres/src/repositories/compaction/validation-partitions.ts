import { and, count, countDistinct, eq, exists, gt, gte, lt, max, min, sql } from 'drizzle-orm';
import { alias } from 'drizzle-orm/pg-core';
import type { Db } from '../../db.ts';
import {
    equivocationEvidence,
    ledgerBranch,
    ledgerForkValidation,
    validation,
    validationPartitionRollupHourly,
} from '../../schema/index.ts';
import { VALIDATION_PARTITION_LEDGERS } from '../../validation-partitioning.ts';
import { HOUR_BUCKET_SECONDS, loadPartitionLayout } from '../partitions.ts';
import { advanceValidationRawFloor } from '../validation-retention.ts';

// Row and operation types
//
export interface ValidationPartition {
    readonly name: string;
    readonly start: number;
    readonly end: number;
}

export interface ValidationPendingContributionSummary {
    readonly rowCount: number;
    readonly distinctValidatorCount: number;
    readonly hourCount: number;
    readonly hourStart: Date;
    readonly hourEndExclusive: Date;
}

export type ValidationPartitionRetirementResult =
    | {
          readonly kind: 'deferred';
          readonly reason: 'pending_contributions';
          readonly pending: ValidationPendingContributionSummary;
      }
    | { readonly kind: 'retired' };

// Write workflows and state transitions
//
/** Guard pending contributions, then archive, drop, and advance the physical floor atomically. */
export async function retireValidationPartition(
    db: Db,
    partition: ValidationPartition,
): Promise<ValidationPartitionRetirementResult> {
    const pending = await loadValidationPendingContributions(db, partition.start);
    if (pending !== null) {
        return { kind: 'deferred', reason: 'pending_contributions', pending };
    }

    // Holding SHARE through both archives and DROP prevents branch evidence from changing between
    // those operations. Equivocations do not require fork corroboration, but share the same fenced
    // retirement snapshot.
    await db.execute(sql`lock table public.ledger_branch in share mode`);
    await archiveEquivocationEvidence(db, partition.start, partition.end);
    await archiveForkValidations(db, partition.start, partition.end);
    await db.execute(sql`set local lock_timeout = '2s'`);
    await db.execute(sql`drop table ${sql.identifier('public')}.${sql.identifier(partition.name)}`);
    await advanceValidationRawFloor(db, partition.end);
    return { kind: 'retired' };
}

// Public reads
//
/** Read the exact live validation partition bounds from the catalog, oldest start first. */
export async function loadValidationPartitions(db: Db): Promise<readonly ValidationPartition[]> {
    const partitions = await loadPartitionLayout(db, 'validation', partitionBoundsFromCatalog);
    return partitions
        .map((partition) => ({ name: partition.name, ...partition.start }))
        .sort((a, b) => a.start - b.start);
}

/**
 * Select the oldest classifiable partition without using an observer-owned ledger frontier. One extra
 * complete partition remains beyond W/P, plus the active partition, because stream admission permits
 * a small ahead range that can create the next catalog partition before the agreed index reaches it.
 */
export function selectOldestClassifiableValidationPartition(
    partitions: readonly ValidationPartition[],
    hotWindowLedgers: number,
    classifiedFloorLedgerIndex: number,
): ValidationPartition | null {
    return classifiableValidationPartitions(partitions, hotWindowLedgers, classifiedFloorLedgerIndex)[0] ?? null;
}

/** Select the oldest expired, classified partition for the transactional retirement checks. */
export function selectOldestValidationRetirementCandidate(
    partitions: readonly ValidationPartition[],
    hotWindowLedgers: number,
    classifiedFloorLedgerIndex: number,
): ValidationPartition | null {
    return validationRetirementCandidates(partitions, hotWindowLedgers, classifiedFloorLedgerIndex)[0] ?? null;
}

/** Count the exact expired, classified partition backlog from an already loaded catalog snapshot. */
export function countValidationRetirementCandidates(
    partitions: readonly ValidationPartition[],
    hotWindowLedgers: number,
    classifiedFloorLedgerIndex: number,
): number {
    return validationRetirementCandidates(partitions, hotWindowLedgers, classifiedFloorLedgerIndex).length;
}

/** Count the exact classifiable partition backlog from an already loaded catalog snapshot. */
export function countClassifiableValidationPartitions(
    partitions: readonly ValidationPartition[],
    hotWindowLedgers: number,
    classifiedFloorLedgerIndex: number,
): number {
    return classifiableValidationPartitions(partitions, hotWindowLedgers, classifiedFloorLedgerIndex).length;
}

// Private DB helpers
//
async function loadValidationPendingContributions(
    db: Db,
    partitionStart: number,
): Promise<ValidationPendingContributionSummary | null> {
    const [row] = await db
        .select({
            rowCount: count(),
            distinctValidatorCount: countDistinct(validationPartitionRollupHourly.validatorMasterKey),
            hourCount: countDistinct(validationPartitionRollupHourly.hourStart),
            hourStart: min(validationPartitionRollupHourly.hourStart),
            lastHourStart: max(validationPartitionRollupHourly.hourStart),
        })
        .from(validationPartitionRollupHourly)
        .where(eq(validationPartitionRollupHourly.partitionStart, partitionStart));
    if (row === undefined) {
        throw new Error('validation pending contribution query returned an invalid row');
    }

    const rowCount = pendingCount(row.rowCount);
    if (rowCount === 0) return null;

    const lastHourStart = pendingTimestamp(row.lastHourStart);
    const pending = {
        rowCount,
        distinctValidatorCount: pendingCount(row.distinctValidatorCount),
        hourCount: pendingCount(row.hourCount),
        hourStart: pendingTimestamp(row.hourStart),
        hourEndExclusive: new Date(lastHourStart.getTime() + HOUR_BUCKET_SECONDS * 1_000),
    };
    if (
        pending.distinctValidatorCount === 0 ||
        pending.distinctValidatorCount > pending.rowCount ||
        pending.hourCount === 0 ||
        pending.hourCount > pending.rowCount
    ) {
        throw new Error('validation pending contribution query returned an inconsistent summary');
    }
    return pending;
}

function pendingCount(value: unknown): number {
    if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0) {
        throw new Error('validation pending contribution query returned an invalid count');
    }
    return value;
}

function pendingTimestamp(value: unknown): Date {
    if (value instanceof Date && Number.isFinite(value.getTime())) return value;
    if (typeof value === 'string') {
        const parsed = new Date(value);
        if (Number.isFinite(parsed.getTime())) return parsed;
    }
    throw new Error('validation pending contribution query returned an invalid hour range');
}

function classifiableValidationPartitions(
    partitions: readonly ValidationPartition[],
    hotWindowLedgers: number,
    classifiedFloorLedgerIndex: number,
): readonly ValidationPartition[] {
    const complete = partitions.slice(0, -1);
    const keepCompleteCount = partitionCount(hotWindowLedgers) + 1;
    const classifiableCount = Math.max(0, complete.length - keepCompleteCount);
    return complete.slice(0, classifiableCount).filter((partition) => partition.end > classifiedFloorLedgerIndex);
}

function validationRetirementCandidates(
    partitions: readonly ValidationPartition[],
    hotWindowLedgers: number,
    classifiedFloorLedgerIndex: number,
): readonly ValidationPartition[] {
    if (partitions.length < 2) return [];
    const complete = partitions.slice(0, -1);
    const completeCount = partitions.length - 1;
    const keepCompleteCount = 2 * partitionCount(hotWindowLedgers);
    const candidateCount = Math.max(0, completeCount - keepCompleteCount);
    return complete.slice(0, candidateCount).filter((partition) => partition.end <= classifiedFloorLedgerIndex);
}

/** Preserve every canonical pair of distinct full validations before its raw partition is dropped. */
async function archiveEquivocationEvidence(db: Db, fromLedgerIndex: number, toLedgerIndex: number): Promise<void> {
    const lower = alias(validation, 'lower_validation');
    const upper = alias(validation, 'upper_validation');

    await db
        .insert(equivocationEvidence)
        .select(
            db
                .select({
                    validatorMasterKey: lower.validatorMasterKey,
                    ledgerIndex: lower.ledgerIndex,
                    lowerHash: lower.ledgerHash,
                    upperHash: upper.ledgerHash,
                    lowerSigningTime: lower.signingTime,
                    lowerArrivalTime: lower.arrivalTime,
                    upperSigningTime: upper.signingTime,
                    upperArrivalTime: upper.arrivalTime,
                })
                .from(lower)
                .innerJoin(
                    upper,
                    and(
                        eq(lower.validatorMasterKey, upper.validatorMasterKey),
                        eq(lower.ledgerIndex, upper.ledgerIndex),
                        sql`${lower.ledgerHash} COLLATE "C" < ${upper.ledgerHash} COLLATE "C"`,
                    ),
                )
                .where(
                    and(
                        gte(lower.ledgerIndex, fromLedgerIndex),
                        lt(lower.ledgerIndex, toLedgerIndex),
                        gte(upper.ledgerIndex, fromLedgerIndex),
                        lt(upper.ledgerIndex, toLedgerIndex),
                        eq(lower.status, 'full'),
                        eq(upper.status, 'full'),
                    ),
                ),
        )
        .onConflictDoNothing({
            target: [
                equivocationEvidence.validatorMasterKey,
                equivocationEvidence.ledgerIndex,
                equivocationEvidence.lowerHash,
                equivocationEvidence.upperHash,
            ],
        });
}

/** Preserve every validation whose ledger index is forked in the branch-stable retirement snapshot. */
async function archiveForkValidations(db: Db, fromLedgerIndex: number, toLedgerIndex: number): Promise<void> {
    const forkedIndex = db
        .select({ value: sql`1` })
        .from(ledgerBranch)
        .where(eq(ledgerBranch.ledgerIndex, validation.ledgerIndex))
        .groupBy(ledgerBranch.ledgerIndex)
        .having(gt(count(), 1));

    await db
        .insert(ledgerForkValidation)
        .select(
            db
                .select({
                    validatorMasterKey: validation.validatorMasterKey,
                    ledgerIndex: validation.ledgerIndex,
                    ledgerHash: validation.ledgerHash,
                    status: validation.status,
                    signingTime: validation.signingTime,
                    arrivalTime: validation.arrivalTime,
                })
                .from(validation)
                .where(
                    and(
                        gte(validation.ledgerIndex, fromLedgerIndex),
                        lt(validation.ledgerIndex, toLedgerIndex),
                        exists(forkedIndex),
                    ),
                ),
        )
        .onConflictDoUpdate({
            target: [
                ledgerForkValidation.validatorMasterKey,
                ledgerForkValidation.ledgerIndex,
                ledgerForkValidation.ledgerHash,
            ],
            set: {
                status: sql`case
                    when ${ledgerForkValidation.status} = 'full' or excluded.status = 'full' then 'full'
                    else ${ledgerForkValidation.status}
                end`,
                signingTime: sql`case
                    when ${ledgerForkValidation.status} = 'partial' and excluded.status = 'full'
                        then excluded.signing_time
                    else ${ledgerForkValidation.signingTime}
                end`,
                arrivalTime: sql`case
                    when ${ledgerForkValidation.status} = 'partial' and excluded.status = 'full'
                        then excluded.arrival_time
                    else ${ledgerForkValidation.arrivalTime}
                end`,
            },
        });
}

function partitionCount(hotWindowLedgers: number): number {
    const count = hotWindowLedgers / VALIDATION_PARTITION_LEDGERS;
    if (!Number.isSafeInteger(count) || count < 0) {
        throw new Error('validation hot window must be a nonnegative whole number of partitions');
    }
    return count;
}

/** Parse both ledger bounds from a partition's `FOR VALUES FROM (...) TO (...)` catalog expression. */
function partitionBoundsFromCatalog(bound: string): { readonly start: number; readonly end: number } {
    const match = /FROM \('?(-?\d+)'?\) TO \('?(-?\d+)'?\)/.exec(bound);
    if (match?.[1] === undefined || match[2] === undefined) {
        throw new Error(`unparseable validation partition bound: ${bound}`);
    }
    const start = Number(match[1]);
    const end = Number(match[2]);
    if (
        !Number.isSafeInteger(start) ||
        !Number.isSafeInteger(end) ||
        start % VALIDATION_PARTITION_LEDGERS !== 0 ||
        end - start !== VALIDATION_PARTITION_LEDGERS
    ) {
        throw new Error(`invalid validation partition bound: ${bound}`);
    }
    return { start, end };
}
