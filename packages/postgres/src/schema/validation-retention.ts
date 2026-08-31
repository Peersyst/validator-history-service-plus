import { sql } from 'drizzle-orm';
import { bigint, boolean, check, pgTable, timestamp } from 'drizzle-orm/pg-core';

const maxSafeIntegerSql = sql.raw(String(Number.MAX_SAFE_INTEGER));

// Singleton fences for validation classification and physical raw-partition retention. The classified
// floor controls admission, while the raw floor records only which raw history still physically exists.
export const validationRetentionState = pgTable(
    'validation_retention_state',
    {
        singleton: boolean('singleton').primaryKey().default(true),
        rawFloorLedgerIndex: bigint('raw_floor_ledger_index', { mode: 'number' }).notNull().default(0),
        classifiedFloorLedgerIndex: bigint('classified_floor_ledger_index', { mode: 'number' }).notNull().default(0),
        nextRollupHourStart: timestamp('next_rollup_hour_start', { withTimezone: true }),
        initialRollupHourStart: timestamp('initial_rollup_hour_start', { withTimezone: true }),
        updatedAt: timestamp('updated_at', { withTimezone: true }).notNull().defaultNow(),
    },
    (t) => [
        check('validation_retention_state_singleton', sql`${t.singleton} = true`),
        check('validation_retention_state_floor_nonneg', sql`${t.rawFloorLedgerIndex} >= 0`),
        check('validation_retention_state_floor_safe', sql`${t.rawFloorLedgerIndex} <= ${maxSafeIntegerSql}`),
        check('validation_retention_state_classified_floor_nonneg', sql`${t.classifiedFloorLedgerIndex} >= 0`),
        check(
            'validation_retention_state_classified_floor_safe',
            sql`${t.classifiedFloorLedgerIndex} <= ${maxSafeIntegerSql}`,
        ),
        check(
            'validation_retention_state_floor_order',
            sql`${t.rawFloorLedgerIndex} <= ${t.classifiedFloorLedgerIndex}`,
        ),
        check(
            'validation_retention_state_next_rollup_hour_utc',
            sql`
                ${t.nextRollupHourStart} is null
                or ${t.nextRollupHourStart} at time zone 'UTC'
                    = date_trunc('hour', ${t.nextRollupHourStart} at time zone 'UTC')
            `,
        ),
        check(
            'validation_retention_state_initial_rollup_hour_utc',
            sql`
                ${t.initialRollupHourStart} is null
                or ${t.initialRollupHourStart} at time zone 'UTC'
                    = date_trunc('hour', ${t.initialRollupHourStart} at time zone 'UTC')
            `,
        ),
    ],
);
