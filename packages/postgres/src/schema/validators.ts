import { sql } from 'drizzle-orm';
import { pgTable, text, bigint, timestamp, primaryKey, index, check } from 'drizzle-orm/pg-core';

const maxSafeIntegerSql = sql.raw(String(Number.MAX_SAFE_INTEGER));

// Thin identity anchor. first_seen is write-once. last_seen is derived from observations.
export const validator = pgTable('validator', {
    masterKey: text('master_key').primaryKey(),
    firstSeen: timestamp('first_seen', { withTimezone: true }).notNull(),
});

// One row per observed validation. No FK to ledger because validations can arrive first.
// signing_time stays nullable because malformed messages can omit it.
export const validation = pgTable(
    'validation',
    {
        validatorMasterKey: text('validator_master_key')
            .notNull()
            .references(() => validator.masterKey),
        ledgerIndex: bigint('ledger_index', { mode: 'number' }).notNull(),
        ledgerHash: text('ledger_hash').notNull(),
        status: text('status', { enum: ['full', 'partial'] }).notNull(),
        signingTime: timestamp('signing_time', { withTimezone: true }),
        arrivalTime: timestamp('arrival_time', { withTimezone: true }).notNull(),
    },
    (t) => [
        primaryKey({ columns: [t.validatorMasterKey, t.ledgerIndex, t.ledgerHash] }),
        index('validation_ledger_brin').using('brin', t.ledgerIndex),
        check(
            'validation_ledger_index_safe_positive',
            sql`${t.ledgerIndex} > 0 and ${t.ledgerIndex} <= ${maxSafeIntegerSql}`,
        ),
        check('validation_ledger_hash_upper_hex', sql`${t.ledgerHash} ~ '^[0-9A-F]{64}$'`),
        check('validation_status_check', sql`${t.status} in ('full', 'partial')`),
    ],
);

// The flag ledger is the durable identity of a version signal, so it keys the row. changed_at stays
// useful time data but is not identity: two different flag ledgers can share one changed_at and both
// must survive. A separate one-per-flag unique index would be redundant with this primary key.
export const validatorStatus = pgTable(
    'validator_status',
    {
        masterKey: text('master_key')
            .notNull()
            .references(() => validator.masterKey),
        changedAt: timestamp('changed_at', { withTimezone: true }).notNull(),
        version: text('version').notNull(),
        flagLedgerIndex: bigint('flag_ledger_index', { mode: 'number' }).notNull(),
    },
    (t) => [
        primaryKey({ columns: [t.masterKey, t.flagLedgerIndex] }),
        index('validator_status_flag_idx').on(t.flagLedgerIndex),
        check(
            'validator_status_flag_ledger_index_safe_positive',
            sql`${t.flagLedgerIndex} > 0 and ${t.flagLedgerIndex} <= ${maxSafeIntegerSql}`,
        ),
    ],
);
