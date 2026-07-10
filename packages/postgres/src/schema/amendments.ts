import { sql } from 'drizzle-orm';
import { pgTable, text, bigint, boolean, timestamp, primaryKey, uniqueIndex, index, check } from 'drizzle-orm/pg-core';
import { validator } from './validators.ts';

const maxSafeIntegerSql = sql.raw(String(Number.MAX_SAFE_INTEGER));

// Metadata dimension. Interned key-only from a vote, then enriched from the feature API.
export const amendment = pgTable(
    'amendment',
    {
        amendmentId: text('amendment_id').primaryKey(),
        name: text('name'),
    },
    (t) => [check('amendment_id_upper_hex', sql`${t.amendmentId} ~ '^[0-9A-F]{64}$'`)],
);

export const amendmentStatus = pgTable(
    'amendment_status',
    {
        amendmentId: text('amendment_id')
            .notNull()
            .references(() => amendment.amendmentId),
        changedAt: timestamp('changed_at', { withTimezone: true }).notNull(),
        enabled: boolean('enabled').notNull(),
    },
    (t) => [primaryKey({ columns: [t.amendmentId, t.changedAt] })],
);

export const amendmentVote = pgTable(
    'amendment_vote',
    {
        validatorMasterKey: text('validator_master_key')
            .notNull()
            .references(() => validator.masterKey),
        amendmentId: text('amendment_id')
            .notNull()
            .references(() => amendment.amendmentId),
        changedAt: timestamp('changed_at', { withTimezone: true }).notNull(),
        vote: boolean('vote').notNull(), // true = yes, false = an observed no
        flagLedgerIndex: bigint('flag_ledger_index', { mode: 'number' }).notNull(),
    },
    (t) => [
        primaryKey({ columns: [t.validatorMasterKey, t.amendmentId, t.changedAt] }),
        uniqueIndex('amendment_vote_one_per_flag').on(t.validatorMasterKey, t.amendmentId, t.flagLedgerIndex),
        index('amendment_vote_flag_idx').on(t.flagLedgerIndex, t.amendmentId),
        check(
            'amendment_vote_flag_ledger_index_safe_positive',
            sql`${t.flagLedgerIndex} > 0 and ${t.flagLedgerIndex} <= ${maxSafeIntegerSql}`,
        ),
    ],
);
