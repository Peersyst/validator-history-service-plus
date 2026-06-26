import { describe, expect, it } from '@jest/globals';
import { InvalidLedgerIndexError, ledgerIndexToNumber, parseLedgerIndex, type InvalidLedgerIndexReason } from '../src/index.ts';

function expectInvalidLedgerIndex(input: unknown, reason: InvalidLedgerIndexReason): void {
    try {
        parseLedgerIndex(input);
    } catch (error: unknown) {
        expect(error).toBeInstanceOf(InvalidLedgerIndexError);
        expect(error).toMatchObject({ _tag: 'InvalidLedgerIndex', reason });
        return;
    }

    throw new Error('expected ledger index parse to fail');
}

describe('parseLedgerIndex', () => {
    it('accepts positive safe integers', () => {
        const parsed = parseLedgerIndex(42);

        expect(ledgerIndexToNumber(parsed)).toBe(42);
    });

    it('rejects invalid ledger index inputs with stable reasons', () => {
        expectInvalidLedgerIndex('42', 'not_number');
        expectInvalidLedgerIndex(1.5, 'not_integer');
        expectInvalidLedgerIndex(Number.MAX_SAFE_INTEGER + 1, 'not_safe_integer');
        expectInvalidLedgerIndex(0, 'not_positive');
    });
});
