import { describe, expect, it } from '@jest/globals';
import { InvalidLedgerHashError, ledgerHashToString, parseLedgerHash, type InvalidLedgerHashReason } from '../src/index.ts';

const canonicalLedgerHash = 'A'.repeat(64);

function expectInvalidLedgerHash(input: unknown, reason: InvalidLedgerHashReason): void {
    try {
        parseLedgerHash(input);
    } catch (error: unknown) {
        expect(error).toBeInstanceOf(InvalidLedgerHashError);
        expect(error).toMatchObject({ _tag: 'InvalidLedgerHash', reason });
        return;
    }

    throw new Error('expected ledger hash parse to fail');
}

describe('parseLedgerHash', () => {
    it('accepts canonical uppercase hex ledger hashes', () => {
        const parsed = parseLedgerHash(canonicalLedgerHash);

        expect(ledgerHashToString(parsed)).toBe(canonicalLedgerHash);
    });

    it('rejects non-canonical ledger hashes', () => {
        expectInvalidLedgerHash(42, 'not_string');
        expectInvalidLedgerHash('A'.repeat(63), 'invalid_format');
        expectInvalidLedgerHash('a'.repeat(64), 'invalid_format');
        expectInvalidLedgerHash('G'.repeat(64), 'invalid_format');
    });
});
