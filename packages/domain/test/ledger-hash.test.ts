import { describe, expect, it } from '@jest/globals';
import {
    InvalidLedgerHashError,
    ledgerHashToString,
    parseLedgerHash,
    Result,
    type InvalidLedgerHashReason,
} from '../src/index.ts';

const canonicalLedgerHash = 'A'.repeat(64);

function expectInvalidLedgerHash(input: unknown, reason: InvalidLedgerHashReason): void {
    const result = parseLedgerHash(input);
    if (!Result.isError(result)) {
        throw new Error('expected ledger hash parse to fail');
    }
    expect(result.error).toBeInstanceOf(InvalidLedgerHashError);
    expect(result.error).toMatchObject({ _tag: 'InvalidLedgerHash', reason });
}

describe('parseLedgerHash', () => {
    it('accepts canonical uppercase hex ledger hashes', () => {
        const result = parseLedgerHash(canonicalLedgerHash);
        if (Result.isError(result)) {
            throw result.error;
        }

        expect(ledgerHashToString(result.value)).toBe(canonicalLedgerHash);
    });

    it('rejects non-canonical ledger hashes', () => {
        expectInvalidLedgerHash(42, 'not_string');
        expectInvalidLedgerHash('A'.repeat(63), 'invalid_format');
        expectInvalidLedgerHash('a'.repeat(64), 'invalid_format');
        expectInvalidLedgerHash('G'.repeat(64), 'invalid_format');
    });
});
