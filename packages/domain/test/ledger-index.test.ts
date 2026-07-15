import { describe, expect, it } from '@jest/globals';
import {
    InvalidLedgerIndexError,
    ledgerIndexToNumber,
    parseLedgerIndex,
    Result,
    type InvalidLedgerIndexReason,
} from '../src/index.ts';

function expectInvalidLedgerIndex(input: unknown, reason: InvalidLedgerIndexReason): void {
    const result = parseLedgerIndex(input);
    if (!Result.isError(result)) {
        throw new Error('expected ledger index parse to fail');
    }
    expect(result.error).toBeInstanceOf(InvalidLedgerIndexError);
    expect(result.error).toMatchObject({ _tag: 'InvalidLedgerIndex', reason });
}

describe('parseLedgerIndex', () => {
    it('accepts positive safe integers', () => {
        const result = parseLedgerIndex(42);
        if (Result.isError(result)) {
            throw result.error;
        }

        expect(ledgerIndexToNumber(result.value)).toBe(42);
    });

    it('rejects invalid ledger index inputs with stable reasons', () => {
        expectInvalidLedgerIndex('42', 'not_number');
        expectInvalidLedgerIndex(1.5, 'not_integer');
        expectInvalidLedgerIndex(Number.MAX_SAFE_INTEGER + 1, 'not_safe_integer');
        expectInvalidLedgerIndex(0, 'not_positive');
    });
});
