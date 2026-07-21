import { and, count, eq, exists, gt, gte, lt, sql } from 'drizzle-orm';
import type { Db } from '../../db.ts';
import { ledgerBranch, ledgerForkValidation, validation } from '../../schema/index.ts';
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

    // Holding SHARE through archive and DROP prevents a fork from appearing between those operations.
    await db.execute(sql`lock table public.ledger_branch in share mode`);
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
    const result = await db.execute(sql`
        select
            count(*)::float8 as row_count,
            count(distinct validator_master_key)::float8 as distinct_validator_count,
            count(distinct hour_start)::float8 as hour_count,
            min(hour_start) as hour_start,
            max(hour_start) + make_interval(secs => ${HOUR_BUCKET_SECONDS}) as hour_end_exclusive
        from public.validation_partition_rollup_hourly
        where partition_start = ${partitionStart}
    `);
    const row = result.rows[0];
    const rowCount = pendingCount(row, 'row_count');
    if (rowCount === 0) return null;

    const pending = {
        rowCount,
        distinctValidatorCount: pendingCount(row, 'distinct_validator_count'),
        hourCount: pendingCount(row, 'hour_count'),
        hourStart: pendingTimestamp(row, 'hour_start'),
        hourEndExclusive: pendingTimestamp(row, 'hour_end_exclusive'),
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

function pendingCount(row: unknown, field: string): number {
    const value = pendingValue(row, field);
    if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0) {
        throw new Error('validation pending contribution query returned an invalid count');
    }
    return value;
}

function pendingTimestamp(row: unknown, field: string): Date {
    const value = pendingValue(row, field);
    if (value instanceof Date && Number.isFinite(value.getTime())) return value;
    if (typeof value === 'string') {
        const parsed = new Date(value);
        if (Number.isFinite(parsed.getTime())) return parsed;
    }
    throw new Error('validation pending contribution query returned an invalid hour range');
}

function pendingValue(row: unknown, field: string): unknown {
    if (typeof row !== 'object' || row === null || !(field in row)) {
        throw new Error('validation pending contribution query returned an invalid row');
    }
    return (row as Record<string, unknown>)[field];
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
