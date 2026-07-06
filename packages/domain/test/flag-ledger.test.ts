import { describe, expect, it } from '@jest/globals';
import { flagLedgerIndexForValidation, isPreFlagLedgerValidation, type LedgerIndex } from '../src/index.ts';

function ledgerIndex(value: number): LedgerIndex {
    return value as LedgerIndex;
}

describe('flag ledger cadence', () => {
    it('detects a pre-flag validation at the first flag boundary', () => {
        expect(isPreFlagLedgerValidation(ledgerIndex(255))).toBe(true);
        expect(flagLedgerIndexForValidation(ledgerIndex(255))).toBe(256);
        expect(isPreFlagLedgerValidation(ledgerIndex(256))).toBe(false);
    });

    it('detects a pre-flag validation at a higher period, not just the first boundary', () => {
        // 511 -> flag 512, 512 -> not pre-flag: the modulo holds every 256 ledgers, not only at 255/256.
        expect(isPreFlagLedgerValidation(ledgerIndex(511))).toBe(true);
        expect(flagLedgerIndexForValidation(ledgerIndex(511))).toBe(512);
        expect(isPreFlagLedgerValidation(ledgerIndex(512))).toBe(false);

        // A far higher period behaves identically.
        expect(isPreFlagLedgerValidation(ledgerIndex(90111))).toBe(true); // 90111 + 1 = 90112 = 352 * 256
        expect(flagLedgerIndexForValidation(ledgerIndex(90111))).toBe(90112);
        expect(isPreFlagLedgerValidation(ledgerIndex(90112))).toBe(false);
    });
});
