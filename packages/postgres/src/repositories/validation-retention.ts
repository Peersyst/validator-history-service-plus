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

/** Load the singleton raw floor, initializing it when the baseline seed is missing. */
export async function loadOrInitializeValidationRawFloor(db: Db): Promise<number> {
    const load = async () => {
        const [row] = await db
            .select({ rawFloorLedgerIndex: validationRetentionState.rawFloorLedgerIndex })
            .from(validationRetentionState)
            .where(eq(validationRetentionState.singleton, true));
        return row;
    };
    const row = await load();
    if (row !== undefined) return row.rawFloorLedgerIndex;

    await db.insert(validationRetentionState).values({ singleton: true }).onConflictDoNothing();
    const repaired = await load();
    if (repaired === undefined) {
        throw new Error('validation retention singleton is missing after repair');
    }
    return repaired.rawFloorLedgerIndex;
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
