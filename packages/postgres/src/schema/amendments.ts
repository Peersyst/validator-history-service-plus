import { desc, sql } from 'drizzle-orm';
import {
    pgTable,
    pgView,
    text,
    bigint,
    boolean,
    timestamp,
    primaryKey,
    foreignKey,
    index,
    check,
} from 'drizzle-orm/pg-core';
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
        majorityAt: timestamp('majority_at', { withTimezone: true }),
    },
    (t) => [primaryKey({ columns: [t.amendmentId, t.changedAt] })],
);

// One complete amendment vote-set header per validator per flag ledger. The header is evidence that
// a complete vote set was observed (including an empty one, which has zero entries). The flag ledger
// is the durable identity, so it keys the row. The `changed_at` column stays non-identity time data.
export const amendmentVote = pgTable(
    'amendment_vote',
    {
        validatorMasterKey: text('validator_master_key')
            .notNull()
            .references(() => validator.masterKey),
        flagLedgerIndex: bigint('flag_ledger_index', { mode: 'number' }).notNull(),
        changedAt: timestamp('changed_at', { withTimezone: true }).notNull(),
    },
    (t) => [
        primaryKey({ columns: [t.validatorMasterKey, t.flagLedgerIndex] }),
        index('amendment_vote_flag_idx').on(t.flagLedgerIndex),
        check(
            'amendment_vote_flag_ledger_index_safe_positive',
            sql`${t.flagLedgerIndex} > 0 and ${t.flagLedgerIndex} <= ${maxSafeIntegerSql}`,
        ),
    ],
);

// One row per yes vote in a complete vote set. Presence here is a yes. Absence from the parent vote set
// is a no. The composite foreign key ties every entry to its header, so entries cannot outlive the set,
// and the amendment foreign key keeps yes votes interned. No row is ever written for a no vote.
export const amendmentVoteEntry = pgTable(
    'amendment_vote_entry',
    {
        validatorMasterKey: text('validator_master_key').notNull(),
        flagLedgerIndex: bigint('flag_ledger_index', { mode: 'number' }).notNull(),
        amendmentId: text('amendment_id')
            .notNull()
            .references(() => amendment.amendmentId),
    },
    (t) => [
        // Explicit short names: the auto-generated composite FK and PK names both exceed the Postgres
        // 63-char identifier limit and truncate to the same string, which aborts the migration with a
        // duplicate-constraint error. Naming them keeps the constraints distinct and stable.
        primaryKey({
            name: 'amendment_vote_entry_pk',
            columns: [t.validatorMasterKey, t.flagLedgerIndex, t.amendmentId],
        }),
        foreignKey({
            name: 'amendment_vote_entry_ballot_fk',
            columns: [t.validatorMasterKey, t.flagLedgerIndex],
            foreignColumns: [amendmentVote.validatorMasterKey, amendmentVote.flagLedgerIndex],
        }),
        index('amendment_vote_entry_amendment_idx').on(t.amendmentId),
    ],
);

/** The newest observed status row per amendment: enabled state and any on-chain majority start. */
export const amendmentStatusCurrent = pgView('amendment_status_current').as((qb) =>
    qb
        .selectDistinctOn([amendmentStatus.amendmentId])
        .from(amendmentStatus)
        .orderBy(amendmentStatus.amendmentId, desc(amendmentStatus.changedAt)),
);

/** The newest complete vote-set header per validator: the ballot in force right now. */
export const amendmentVoteCurrent = pgView('amendment_vote_current').as((qb) =>
    qb
        .selectDistinctOn([amendmentVote.validatorMasterKey])
        .from(amendmentVote)
        .orderBy(amendmentVote.validatorMasterKey, desc(amendmentVote.flagLedgerIndex)),
);
