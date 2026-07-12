import { sql } from 'drizzle-orm';
import { pgTable, pgView, bigint, boolean, timestamp, index, text, primaryKey, check } from 'drizzle-orm/pg-core';
import { validator } from './validators.ts';

const maxSafeIntegerSql = sql.raw(String(Number.MAX_SAFE_INTEGER));

/** Every independently corroborated ledger branch observed by this deployment. */
export const ledgerBranch = pgTable(
    'ledger_branch',
    {
        ledgerIndex: bigint('ledger_index', { mode: 'number' }).notNull(),
        ledgerHash: text('ledger_hash').notNull(),
        closeTime: timestamp('close_time', { withTimezone: true }).notNull(),
        txnCount: bigint('txn_count', { mode: 'number' }).notNull(),
        firstCorroboratedAt: timestamp('first_corroborated_at', { withTimezone: true }).notNull(),
        // Parent ledger hash from the header, filled by exact-hash `ledger` RPC enrichment. Null until
        // ancestry is fetched, so a failed enrichment never suppresses the corroborated branch fact.
        parentHash: text('parent_hash'),
    },
    (t) => [
        primaryKey({ columns: [t.ledgerIndex, t.ledgerHash] }),
        index('ledger_branch_close_brin').using('brin', t.closeTime),
        check(
            'ledger_branch_ledger_index_safe_positive',
            sql`${t.ledgerIndex} > 0 and ${t.ledgerIndex} <= ${maxSafeIntegerSql}`,
        ),
        check('ledger_branch_hash_upper_hex', sql`${t.ledgerHash} ~ '^[0-9A-F]{64}$'`),
        check(
            'ledger_branch_parent_hash_upper_hex',
            sql`${t.parentHash} is null or ${t.parentHash} ~ '^[0-9A-F]{64}$'`,
        ),
        check('ledger_branch_txn_count_nonneg', sql`${t.txnCount} >= 0`),
    ],
);

/** One row per observed ledger index, exposing branch metadata only when the index has one branch. */
export const ledger = pgView('ledger', {
    ledgerIndex: bigint('ledger_index', { mode: 'number' }).notNull(),
    closeTime: timestamp('close_time', { withTimezone: true }),
    ledgerHash: text('ledger_hash'),
    txnCount: bigint('txn_count', { mode: 'number' }),
    firstCorroboratedAt: timestamp('first_corroborated_at', { withTimezone: true }),
    branchCount: bigint('branch_count', { mode: 'number' }).notNull(),
    forkDetected: boolean('fork_detected').notNull(),
}).as(sql`
    select
        ledger_index,
        case when count(*) = 1 then min(close_time) end as close_time,
        case when count(*) = 1 then min(ledger_hash) end as ledger_hash,
        case when count(*) = 1 then min(txn_count) end as txn_count,
        case when count(*) = 1 then min(first_corroborated_at) end as first_corroborated_at,
        count(*)::bigint as branch_count,
        count(*) > 1 as fork_detected
    from ledger_branch
    group by ledger_index
`);

/** Branch-grain evidence for ledger indexes where more than one branch was independently corroborated. */
export const ledgerFork = pgView('ledger_fork', {
    ledgerIndex: bigint('ledger_index', { mode: 'number' }).notNull(),
    ledgerHash: text('ledger_hash').notNull(),
    closeTime: timestamp('close_time', { withTimezone: true }).notNull(),
    txnCount: bigint('txn_count', { mode: 'number' }).notNull(),
    firstCorroboratedAt: timestamp('first_corroborated_at', { withTimezone: true }).notNull(),
    branchCount: bigint('branch_count', { mode: 'number' }).notNull(),
}).as(sql`
    select
        branch.ledger_index,
        branch.ledger_hash,
        branch.close_time,
        branch.txn_count,
        branch.first_corroborated_at,
        fork.branch_count
    from ledger_branch as branch
    join (
        select ledger_index, count(*)::bigint as branch_count
        from ledger_branch
        group by ledger_index
        having count(*) > 1
    ) as fork on fork.ledger_index = branch.ledger_index
`);

/** Sparse durable validation evidence retained only for ledger indexes where a fork was observed. */
export const ledgerForkValidation = pgTable(
    'ledger_fork_validation',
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
        index('ledger_fork_validation_ledger_brin').using('brin', t.ledgerIndex),
        check(
            'ledger_fork_validation_ledger_index_safe_positive',
            sql`${t.ledgerIndex} > 0 and ${t.ledgerIndex} <= ${maxSafeIntegerSql}`,
        ),
        check('ledger_fork_validation_ledger_hash_upper_hex', sql`${t.ledgerHash} ~ '^[0-9A-F]{64}$'`),
        check('ledger_fork_validation_status_check', sql`${t.status} in ('full', 'partial')`),
    ],
);
