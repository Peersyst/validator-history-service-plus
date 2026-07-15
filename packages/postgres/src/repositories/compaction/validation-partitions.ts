import { and, count, eq, exists, gt, gte, lt, sql } from 'drizzle-orm';
import type { Db } from '../../db.ts';
import { ledgerBranch, ledgerForkValidation, validation } from '../../schema/index.ts';
import { VALIDATION_PARTITION_LEDGERS, validationPartitionEnd } from '../../validation-partitioning.ts';
import { loadPartitionLayout } from '../partitions.ts';
import { advanceValidationRawFloor } from '../validation-retention.ts';
import { isLockTimeoutError } from './lock-timeout.ts';

interface ValidationPartition {
    readonly name: string;
    readonly start: number;
}

interface ValidationPartitionRetirement {
    readonly partitionsDropped: number;
    readonly partitionsSkippedOnLock: number;
}

/**
 * Archive and drop the expired contiguous partition prefix, then advance the raw floor in the same transaction.
 */
export async function retireValidationPartitions(
    db: Db,
    args: {
        readonly partitions: readonly ValidationPartition[];
        readonly hotWindowLedgers: number;
        readonly rawFloorLedgerIndex: number;
        readonly confirmedPartitions: Set<string> | undefined;
    },
): Promise<ValidationPartitionRetirement> {
    const drop = await dropExpiredPartitions(
        db,
        args.partitions,
        args.hotWindowLedgers,
        args.rawFloorLedgerIndex,
        args.confirmedPartitions,
    );
    if (drop.rawFloorLedgerIndex > args.rawFloorLedgerIndex) {
        await advanceValidationRawFloor(db, drop.rawFloorLedgerIndex);
    }
    return {
        partitionsDropped: drop.partitionsDropped,
        partitionsSkippedOnLock: drop.partitionsSkippedOnLock,
    };
}

/** Read the live validation partition layout from the catalog, oldest start first. */
export async function loadValidationPartitions(db: Db): Promise<readonly ValidationPartition[]> {
    const partitions = await loadPartitionLayout(db, 'validation', partitionStartFromBound);
    return [...partitions].sort((a, b) => a.start - b.start);
}

/**
 * Drop complete partitions beyond keepCount = 2*(W/P), oldest first. Each DROP runs behind a savepoint
 * inside the compaction transaction, with a short lock_timeout: DROP briefly takes ACCESS EXCLUSIVE on
 * the parent, and the savepoint recovers the outer transaction after an expected timeout. On timeout we
 * stop, so the committed raw floor never advances past the last contiguous successful DROP.
 */
async function dropExpiredPartitions(
    db: Db,
    partitions: readonly ValidationPartition[],
    hotWindowLedgers: number,
    initialRawFloorLedgerIndex: number,
    confirmedPartitions: Set<string> | undefined,
): Promise<{ partitionsDropped: number; partitionsSkippedOnLock: number; rawFloorLedgerIndex: number }> {
    const keepCount = 2 * (hotWindowLedgers / VALIDATION_PARTITION_LEDGERS);
    // The newest partition is active. The rest are complete. Keep the newest keepCount complete ones.
    const completeCount = partitions.length - 1;
    const dropCount = completeCount - keepCount;
    if (dropCount <= 0) {
        return {
            partitionsDropped: 0,
            partitionsSkippedOnLock: 0,
            rawFloorLedgerIndex: initialRawFloorLedgerIndex,
        };
    }

    let partitionsDropped = 0;
    let partitionsSkippedOnLock = 0;
    let rawFloorLedgerIndex = initialRawFloorLedgerIndex;
    await db.execute(sql`set local lock_timeout = '2s'`);
    for (const partition of partitions.slice(0, dropCount)) {
        try {
            await db.transaction(async (savepoint) => {
                await archiveForkValidations(savepoint, partition.start, validationPartitionEnd(partition.start));
                await savepoint.execute(sql`drop table ${sql.identifier('public')}.${sql.identifier(partition.name)}`);
            });
            confirmedPartitions?.delete(partition.name);
            partitionsDropped += 1;
            rawFloorLedgerIndex = validationPartitionEnd(partition.start);
        } catch (err: unknown) {
            if (isLockTimeoutError(err)) {
                partitionsSkippedOnLock += 1;
                break;
            }
            throw err;
        }
    }
    return { partitionsDropped, partitionsSkippedOnLock, rawFloorLedgerIndex };
}

/**
 * Preserve every raw validation at a forked index before its partition is dropped. The source row has
 * already passed the raw table's full-beats-partial merge. The matching conflict rule makes this copy
 * idempotent and still promotes an archived partial if a later full reached the raw row before DROP.
 */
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

/** Parse the aligned start ledger index from a partition's `FOR VALUES FROM (...) TO (...)` bound. */
function partitionStartFromBound(bound: string): number {
    const match = /FROM \('?(-?\d+)'?\)/.exec(bound);
    if (match === null) {
        throw new Error(`unparseable validation partition bound: ${bound}`);
    }
    return Number(match[1]);
}
