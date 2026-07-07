import { sql } from 'drizzle-orm';
import { pgTable, text, integer, timestamp, primaryKey, index, check } from 'drizzle-orm/pg-core';
import { validator } from './validators.ts';

// The single sanctioned derived-data exception. Every other current-state, agreement, or scoring
// figure is derived in SQL from irreducible facts, but raw validations are dropped by partition
// retention, so their per-validator, per-hour tally is the irreducible fact that survives the drop.
// Each column is a decomposable integer count, never a ratio, rate, or score: agreement and miss
// figures stay derivable in SQL by combining these counts with UNL membership. The BRIN on
// hour_start keeps retention deletes and time scans cheap, as it does for collector_event.
// The arr_* buckets count only status='full' validations against their matched ledger close, since
// partial validations have no arrival breakdown by design.
export const validationRollupHourly = pgTable(
    'validation_rollup_hourly',
    {
        validatorMasterKey: text('validator_master_key')
            .notNull()
            .references(() => validator.masterKey),
        hourStart: timestamp('hour_start', { withTimezone: true }).notNull(),
        signedFull: integer('signed_full').notNull(),
        signedPartial: integer('signed_partial').notNull(),
        divergent: integer('divergent').notNull(),
        ledgersObserved: integer('ledgers_observed').notNull(),
        arrLt500ms: integer('arr_lt_500ms').notNull(),
        arrLt1s: integer('arr_lt_1s').notNull(),
        arrLt2s: integer('arr_lt_2s').notNull(),
        arrLt4s: integer('arr_lt_4s').notNull(),
        arrLt8s: integer('arr_lt_8s').notNull(),
        arrLt30s: integer('arr_lt_30s').notNull(),
        arrGte30s: integer('arr_gte_30s').notNull(),
        arrUnknown: integer('arr_unknown').notNull(),
    },
    (t) => [
        primaryKey({ columns: [t.validatorMasterKey, t.hourStart] }),
        index('validation_rollup_hourly_hour_brin').using('brin', t.hourStart),
        // Every column is a decomposable tally, so a negative value can only come from a rollup
        // subtraction underflowing, which would silently corrupt every SQL agreement/miss derivation.
        check(
            'validation_rollup_hourly_counts_nonneg',
            sql`${t.signedFull} >= 0 and ${t.signedPartial} >= 0 and ${t.divergent} >= 0 and ${t.ledgersObserved} >= 0 and ${t.arrLt500ms} >= 0 and ${t.arrLt1s} >= 0 and ${t.arrLt2s} >= 0 and ${t.arrLt4s} >= 0 and ${t.arrLt8s} >= 0 and ${t.arrLt30s} >= 0 and ${t.arrGte30s} >= 0 and ${t.arrUnknown} >= 0`,
        ),
    ],
);

// Daily twin of validation_rollup_hourly with the same decomposable-count contract. Same surviving
// fact, coarser time key: the day-grained tally that outlives raw validation retention.
// The arr_* buckets count only status='full' validations against their matched ledger close, since
// partial validations have no arrival breakdown by design.
export const validationRollupDaily = pgTable(
    'validation_rollup_daily',
    {
        validatorMasterKey: text('validator_master_key')
            .notNull()
            .references(() => validator.masterKey),
        dayStart: timestamp('day_start', { withTimezone: true }).notNull(),
        signedFull: integer('signed_full').notNull(),
        signedPartial: integer('signed_partial').notNull(),
        divergent: integer('divergent').notNull(),
        ledgersObserved: integer('ledgers_observed').notNull(),
        arrLt500ms: integer('arr_lt_500ms').notNull(),
        arrLt1s: integer('arr_lt_1s').notNull(),
        arrLt2s: integer('arr_lt_2s').notNull(),
        arrLt4s: integer('arr_lt_4s').notNull(),
        arrLt8s: integer('arr_lt_8s').notNull(),
        arrLt30s: integer('arr_lt_30s').notNull(),
        arrGte30s: integer('arr_gte_30s').notNull(),
        arrUnknown: integer('arr_unknown').notNull(),
    },
    (t) => [
        primaryKey({ columns: [t.validatorMasterKey, t.dayStart] }),
        index('validation_rollup_daily_day_brin').using('brin', t.dayStart),
        // Every column is a decomposable tally, so a negative value can only come from a rollup
        // subtraction underflowing, which would silently corrupt every SQL agreement/miss derivation.
        check(
            'validation_rollup_daily_counts_nonneg',
            sql`${t.signedFull} >= 0 and ${t.signedPartial} >= 0 and ${t.divergent} >= 0 and ${t.ledgersObserved} >= 0 and ${t.arrLt500ms} >= 0 and ${t.arrLt1s} >= 0 and ${t.arrLt2s} >= 0 and ${t.arrLt4s} >= 0 and ${t.arrLt8s} >= 0 and ${t.arrLt30s} >= 0 and ${t.arrGte30s} >= 0 and ${t.arrUnknown} >= 0`,
        ),
    ],
);
