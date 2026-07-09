import { sql } from 'drizzle-orm';
import { pgTable, bigint, integer, boolean, timestamp, index, text, primaryKey, check } from 'drizzle-orm/pg-core';

export const ledger = pgTable(
    'ledger',
    {
        ledgerIndex: bigint('ledger_index', { mode: 'number' }).primaryKey(),
        closeTime: timestamp('close_time', { withTimezone: true }).notNull(),
        ledgerHash: text('ledger_hash').notNull(),
        txnCount: integer('txn_count').notNull(),
        forkDetected: boolean('fork_detected').notNull().default(false),
    },
    (t) => [index('ledger_close_brin').using('brin', t.closeTime)],
);

// Every independently confirmed hash is retained, including the canonical hash. The ledger row is the
// first branch that reached quorum; its fork flag is raised when any other branch is present.
export const ledgerBranch = pgTable(
    'ledger_branch',
    {
        ledgerIndex: bigint('ledger_index', { mode: 'number' })
            .notNull()
            .references(() => ledger.ledgerIndex, { onDelete: 'cascade' }),
        ledgerHash: text('ledger_hash').notNull(),
        closeTime: timestamp('close_time', { withTimezone: true }).notNull(),
        txnCount: integer('txn_count').notNull(),
    },
    (t) => [
        primaryKey({ columns: [t.ledgerIndex, t.ledgerHash] }),
        index('ledger_branch_close_brin').using('brin', t.closeTime),
        check('ledger_branch_txn_count_nonneg', sql`${t.txnCount} >= 0`),
    ],
);
