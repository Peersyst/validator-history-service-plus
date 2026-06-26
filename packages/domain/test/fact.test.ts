import { describe, it, expect } from '@jest/globals';
import { parseLedgerHash, parseLedgerIndex, type FactForTable, type FactShape } from '../src/index.ts';

const canonicalLedgerHash = 'A'.repeat(64);

function ledgerIndex(value: number) {
    return parseLedgerIndex(value);
}

function ledgerHash(value: string) {
    return parseLedgerHash(value);
}

describe('fact', () => {
    it('fact envelope is constructible and carries its fields', () => {
        const shape: FactShape = 'sample';
        const fact: FactForTable<'validation'> = {
            table: 'validation',
            shape,
            observedAt: new Date('2026-06-25T00:00:00.000Z'),
            payload: {
                validatorMasterKey: 'V1',
                ledgerIndex: ledgerIndex(42),
                ledgerHash: ledgerHash(canonicalLedgerHash),
                status: 'full',
                arrivalTime: new Date('2026-06-25T00:00:01.000Z'),
            },
        };

        expect(fact.table).toBe('validation');
        expect(fact.shape).toBe('sample');
        expect(fact.observedAt.toISOString()).toBe('2026-06-25T00:00:00.000Z');
        expect(fact.payload.ledgerIndex).toBe(42);
    });

    it('changelog shape is a valid envelope shape', () => {
        const fact: FactForTable<'collector_event'> = {
            table: 'collector_event',
            shape: 'changelog',
            observedAt: new Date(),
            payload: {
                observedAt: new Date('2026-06-25T00:00:00.000Z'),
                kind: 'writer_backpressure',
            },
        };

        expect(fact.shape).toBe('changelog');
    });
});
