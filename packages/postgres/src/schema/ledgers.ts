import { pgTable, bigint, integer, boolean, timestamp, index, text } from 'drizzle-orm/pg-core';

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
