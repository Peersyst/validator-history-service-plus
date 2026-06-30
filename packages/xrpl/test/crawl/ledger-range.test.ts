import { describe, expect, it } from '@jest/globals';
import { ledgerInRange } from '../../src/crawl/ledger-range.ts';

describe('ledgerInRange', () => {
    it('is true when the newest ledgers are within the threshold', () => {
        expect(ledgerInRange('100-200', '150-250', 100000)).toBe(true);
        expect(ledgerInRange('100-200', '100-200', 100000)).toBe(true);
    });

    it('is false when the newest ledgers differ by more than the threshold', () => {
        expect(ledgerInRange('100-200', '100000-200000', 100000)).toBe(false);
    });

    it('is false when either side has no parseable coverage', () => {
        expect(ledgerInRange('100-200', 'empty', 100000)).toBe(false);
        expect(ledgerInRange(null, '100-200', 100000)).toBe(false);
        expect(ledgerInRange('100-200', null, 100000)).toBe(false);
    });
});
