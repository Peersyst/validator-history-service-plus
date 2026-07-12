import { describe, expect, it } from '@jest/globals';
import { getTableConfig, getViewConfig } from 'drizzle-orm/pg-core';
import { ledger, ledgerBranch, ledgerFork, ledgerForkValidation } from '../src/schema/index.ts';

describe('ledger persistence schema', () => {
    it('uses corroborated branch identity without a summary-table foreign key', () => {
        const config = getTableConfig(ledgerBranch);
        const [primaryKey] = config.primaryKeys;

        expect(primaryKey?.columns.map((column) => column.name)).toEqual(['ledger_index', 'ledger_hash']);
        expect(config.foreignKeys).toHaveLength(0);
        expect(config.columns.map((column) => column.name)).toEqual([
            'ledger_index',
            'ledger_hash',
            'close_time',
            'txn_count',
            'first_corroborated_at',
            'parent_hash',
        ]);
        expect(config.checks.map((constraint) => constraint.name)).toEqual(
            expect.arrayContaining([
                'ledger_branch_ledger_index_safe_positive',
                'ledger_branch_hash_upper_hex',
                'ledger_branch_parent_hash_upper_hex',
                'ledger_branch_txn_count_nonneg',
            ]),
        );
        const parentHash = config.columns.find((column) => column.name === 'parent_hash');
        expect(parentHash?.notNull).toBe(false);
    });

    it('exposes one index-grain summary view and one branch-grain fork view', () => {
        expect(getViewConfig(ledger).name).toBe('ledger');
        expect([
            ledger.ledgerIndex.name,
            ledger.closeTime.name,
            ledger.ledgerHash.name,
            ledger.txnCount.name,
            ledger.firstCorroboratedAt.name,
            ledger.branchCount.name,
            ledger.forkDetected.name,
        ]).toEqual([
            'ledger_index',
            'close_time',
            'ledger_hash',
            'txn_count',
            'first_corroborated_at',
            'branch_count',
            'fork_detected',
        ]);
        expect(ledger.ledgerHash.notNull).toBe(false);
        expect(ledger.closeTime.notNull).toBe(false);
        expect(ledger.txnCount.notNull).toBe(false);
        expect(ledger.firstCorroboratedAt.notNull).toBe(false);
        expect(ledger.branchCount.notNull).toBe(true);
        expect(ledger.forkDetected.notNull).toBe(true);

        expect(getViewConfig(ledgerFork).name).toBe('ledger_fork');
        expect([
            ledgerFork.ledgerIndex.name,
            ledgerFork.ledgerHash.name,
            ledgerFork.closeTime.name,
            ledgerFork.txnCount.name,
            ledgerFork.firstCorroboratedAt.name,
            ledgerFork.branchCount.name,
        ]).toEqual(['ledger_index', 'ledger_hash', 'close_time', 'txn_count', 'first_corroborated_at', 'branch_count']);
        expect(ledgerFork.ledgerHash.notNull).toBe(true);
        expect(ledgerFork.firstCorroboratedAt.notNull).toBe(true);
        expect(ledgerFork.branchCount.notNull).toBe(true);
    });

    it('stores sparse fork validations with raw-validation identity and only the validator foreign key', () => {
        const config = getTableConfig(ledgerForkValidation);
        const [primaryKey] = config.primaryKeys;
        const [foreignKey] = config.foreignKeys;

        expect(primaryKey?.columns.map((column) => column.name)).toEqual([
            'validator_master_key',
            'ledger_index',
            'ledger_hash',
        ]);
        expect(config.foreignKeys).toHaveLength(1);
        expect(foreignKey?.reference().foreignColumns.map((column) => column.name)).toEqual(['master_key']);
        expect(config.checks.map((constraint) => constraint.name)).toEqual(
            expect.arrayContaining([
                'ledger_fork_validation_ledger_index_safe_positive',
                'ledger_fork_validation_ledger_hash_upper_hex',
                'ledger_fork_validation_status_check',
            ]),
        );
    });
});
