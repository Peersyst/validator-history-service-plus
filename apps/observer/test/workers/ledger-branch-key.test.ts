import { describe, expect, it } from '@jest/globals';
import { Result, parseLedgerHash } from '@vhs-plus/domain';
import { ledgerBranchKey } from '../../src/workers/ledger-branch-key.ts';

describe('ledgerBranchKey', () => {
    it('pins the branch identity format: hash, closeTime millis, and txnCount joined by NUL', () => {
        const hash = parseLedgerHash('A'.repeat(64));
        if (Result.isError(hash)) throw hash.error;
        const closeTime = new Date('2026-07-10T12:00:00.000Z');

        const key = ledgerBranchKey({ ledgerHash: hash.value, closeTime, txnCount: 42 });

        expect(closeTime.getTime()).toBe(1783684800000);
        expect(key).toBe(['A'.repeat(64), '1783684800000', '42'].join('\0'));
    });
});
