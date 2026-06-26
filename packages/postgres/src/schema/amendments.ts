import { pgTable, text, bigint, boolean, timestamp, primaryKey } from 'drizzle-orm/pg-core';
import { validator } from './validators.ts';

// Metadata dimension. Interned key-only from a vote, then enriched from the feature API.
export const amendment = pgTable('amendment', {
    amendmentId: text('amendment_id').primaryKey(),
    name: text('name'),
});

export const amendmentStatus = pgTable(
    'amendment_status',
    {
        amendmentId: text('amendment_id')
            .notNull()
            .references(() => amendment.amendmentId),
        changedAt: timestamp('changed_at', { withTimezone: true }).notNull(),
        enabled: boolean('enabled'),
        supported: boolean('supported'),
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
    (t) => [primaryKey({ columns: [t.validatorMasterKey, t.amendmentId, t.changedAt] })],
);
