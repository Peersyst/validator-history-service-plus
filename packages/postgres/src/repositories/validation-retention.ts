import { and, eq, isNull, sql } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { validationRetentionState } from '../schema/index.ts';

// Two-key advisory locks avoid sharing a global bigint namespace with unrelated application locks.
const VALIDATION_RETENTION_LOCK_NAMESPACE = 1_448_362_067;
const VALIDATION_RETENTION_LOCK_ID = 1;

// Row and operation types
//
/** Durable singleton cursors and floors for validation classification and physical retention. */
export interface ValidationRetentionState {
    readonly rawFloorLedgerIndex: number;
    readonly classifiedFloorLedgerIndex: number;
    readonly nextRollupHourStart: Date | null;
    readonly initialRollupHourStart: Date | null;
}

// Write workflows and state transitions
//
/** Acquire the transaction-scoped shared lock used by validation admission. */
export async function acquireValidationRetentionSharedLock(db: Db): Promise<void> {
    await db.execute(
        sql`select pg_advisory_xact_lock_shared(${VALIDATION_RETENTION_LOCK_NAMESPACE}, ${VALIDATION_RETENTION_LOCK_ID})`,
    );
}

/** Acquire the transaction-scoped exclusive lock used by validation compaction and raw-floor advance. */
export async function acquireValidationRetentionExclusiveLock(db: Db): Promise<void> {
    await db.execute(
        sql`select pg_advisory_xact_lock(${VALIDATION_RETENTION_LOCK_NAMESPACE}, ${VALIDATION_RETENTION_LOCK_ID})`,
    );
}

/** Load the complete singleton state, initializing it when the baseline seed is missing. */
export async function loadOrInitializeValidationRetentionState(db: Db): Promise<ValidationRetentionState> {
    const row = await loadValidationRetentionState(db);
    if (row !== undefined) return row;

    await db.insert(validationRetentionState).values({ singleton: true }).onConflictDoNothing();
    const repaired = await loadValidationRetentionState(db);
    if (repaired === undefined) {
        throw new Error('validation retention singleton is missing after repair');
    }
    return repaired;
}

/** Load the raw floor used only by physical-partition and dependent-fact cleanup. */
export async function loadOrInitializeValidationRawFloor(db: Db): Promise<number> {
    return (await loadOrInitializeValidationRetentionState(db)).rawFloorLedgerIndex;
}

/** Load the classified floor used as the exclusive validation-admission floor. */
export async function loadOrInitializeValidationClassifiedFloor(db: Db): Promise<number> {
    return (await loadOrInitializeValidationRetentionState(db)).classifiedFloorLedgerIndex;
}

/** Initialize both rollup cursors once. The exclusive retention lock serializes this cutover. */
export async function initializeValidationRollupCursor(db: Db, hourStart: Date): Promise<void> {
    await db
        .update(validationRetentionState)
        .set({
            nextRollupHourStart: hourStart,
            initialRollupHourStart: hourStart,
            updatedAt: sql`now()`,
        })
        .where(
            and(
                eq(validationRetentionState.singleton, true),
                isNull(validationRetentionState.nextRollupHourStart),
                isNull(validationRetentionState.initialRollupHourStart),
            ),
        );
}

/** Advance the classified admission floor monotonically with one partition's committed work. */
export async function advanceValidationClassifiedFloor(db: Db, classifiedFloorLedgerIndex: number): Promise<void> {
    await db
        .update(validationRetentionState)
        .set({
            classifiedFloorLedgerIndex: sql`greatest(
                ${validationRetentionState.classifiedFloorLedgerIndex},
                ${classifiedFloorLedgerIndex}
            )`,
            updatedAt: sql`now()`,
        })
        .where(eq(validationRetentionState.singleton, true));
}

/** Advance the next immutable hour cursor monotonically after publishing its complete prefix. */
export async function advanceValidationRollupCursor(db: Db, nextRollupHourStart: Date): Promise<void> {
    await db
        .update(validationRetentionState)
        .set({
            nextRollupHourStart: sql`greatest(${validationRetentionState.nextRollupHourStart}, ${nextRollupHourStart})`,
            updatedAt: sql`now()`,
        })
        .where(eq(validationRetentionState.singleton, true));
}

/** Advance the raw floor monotonically after a contiguous partition drop in the same transaction. */
export async function advanceValidationRawFloor(db: Db, rawFloorLedgerIndex: number): Promise<void> {
    await db
        .update(validationRetentionState)
        .set({
            rawFloorLedgerIndex: sql`greatest(${validationRetentionState.rawFloorLedgerIndex}, ${rawFloorLedgerIndex})`,
            updatedAt: sql`now()`,
        })
        .where(eq(validationRetentionState.singleton, true));
}

// Private DB helpers
//
async function loadValidationRetentionState(db: Db): Promise<ValidationRetentionState | undefined> {
    const [row] = await db
        .select({
            rawFloorLedgerIndex: validationRetentionState.rawFloorLedgerIndex,
            classifiedFloorLedgerIndex: validationRetentionState.classifiedFloorLedgerIndex,
            nextRollupHourStart: validationRetentionState.nextRollupHourStart,
            initialRollupHourStart: validationRetentionState.initialRollupHourStart,
        })
        .from(validationRetentionState)
        .where(eq(validationRetentionState.singleton, true));
    return row;
}
