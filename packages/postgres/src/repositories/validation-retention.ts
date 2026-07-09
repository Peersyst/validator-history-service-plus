import { eq, sql } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { validationRetentionState } from '../schema/index.ts';

// Two-key advisory locks avoid sharing a global bigint namespace with unrelated application locks.
const VALIDATION_RETENTION_LOCK_NAMESPACE = 1_448_362_067;
const VALIDATION_RETENTION_LOCK_ID = 1;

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

/** Load the singleton raw floor, creating its initial zero-valued row when needed. */
export async function loadValidationRawFloor(db: Db): Promise<number> {
    await db.insert(validationRetentionState).values({ singleton: true }).onConflictDoNothing();
    const [row] = await db
        .select({ rawFloorLedgerIndex: validationRetentionState.rawFloorLedgerIndex })
        .from(validationRetentionState)
        .where(eq(validationRetentionState.singleton, true));
    if (row === undefined) {
        throw new Error('validation retention singleton is missing after initialization');
    }
    return row.rawFloorLedgerIndex;
}

/** Advance the raw floor monotonically after contiguous partition drops in the same transaction. */
export async function advanceValidationRawFloor(db: Db, rawFloorLedgerIndex: number): Promise<void> {
    await db
        .update(validationRetentionState)
        .set({
            rawFloorLedgerIndex: sql`greatest(${validationRetentionState.rawFloorLedgerIndex}, ${rawFloorLedgerIndex})`,
            updatedAt: sql`now()`,
        })
        .where(eq(validationRetentionState.singleton, true));
}
