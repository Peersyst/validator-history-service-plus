import { sql } from 'drizzle-orm';
import { bigint, boolean, check, pgTable, timestamp } from 'drizzle-orm/pg-core';

const maxSafeIntegerSql = sql.raw(String(Number.MAX_SAFE_INTEGER));

// Singleton fence shared by validation admission and raw-partition compaction. Zero is the initial
// sentinel. The first complete compaction may initialize the floor to the oldest retained partition's
// lower bound, and every later committed DROP advances it monotonically.
export const validationRetentionState = pgTable(
    'validation_retention_state',
    {
        singleton: boolean('singleton').primaryKey().default(true),
        rawFloorLedgerIndex: bigint('raw_floor_ledger_index', { mode: 'number' }).notNull().default(0),
        updatedAt: timestamp('updated_at', { withTimezone: true }).notNull().defaultNow(),
    },
    (t) => [
        check('validation_retention_state_singleton', sql`${t.singleton} = true`),
        check('validation_retention_state_floor_nonneg', sql`${t.rawFloorLedgerIndex} >= 0`),
        check('validation_retention_state_floor_safe', sql`${t.rawFloorLedgerIndex} <= ${maxSafeIntegerSql}`),
    ],
);
