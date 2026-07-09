import { describe, expect, it } from '@jest/globals';
import { getTableConfig } from 'drizzle-orm/pg-core';
import { ledgerBranch } from '../src/schema/index.ts';

describe('ledger branch schema', () => {
    it('uses the composite branch identity and canonical-ledger cascade', () => {
        const config = getTableConfig(ledgerBranch);
        const [primaryKey] = config.primaryKeys;
        const [foreignKey] = config.foreignKeys;

        expect(primaryKey?.columns.map((column) => column.name)).toEqual(['ledger_index', 'ledger_hash']);
        expect(foreignKey?.reference().columns.map((column) => column.name)).toEqual(['ledger_index']);
        expect(foreignKey === undefined ? undefined : getTableConfig(foreignKey.reference().foreignTable).name).toBe(
            'ledger',
        );
        expect(foreignKey?.reference().foreignColumns.map((column) => column.name)).toEqual(['ledger_index']);
        expect(foreignKey?.onDelete).toBe('cascade');
    });

    it('stores branch close metadata and guards negative transaction counts', () => {
        const config = getTableConfig(ledgerBranch);

        expect(config.columns.map((column) => column.name)).toEqual([
            'ledger_index',
            'ledger_hash',
            'close_time',
            'txn_count',
        ]);
        expect(config.checks.map((constraint) => constraint.name)).toContain('ledger_branch_txn_count_nonneg');
    });
});
