import { describe, expect, it } from '@jest/globals';
import { ledgerInRange, parseCompleteLedgers } from '../../src/crawl/ledger-range.ts';

describe('parseCompleteLedgers', () => {
    it('parses a single contiguous range', () => {
        expect(parseCompleteLedgers('32570-12345678')).toEqual({
            oldest: 32570,
            newest: 12345678,
            rangeCount: 1,
            ledgerCount: 12345678 - 32570 + 1,
        });
    });

    it('parses a gapped range and sums span sizes (count < span)', () => {
        // spans: 9 + 11 = 20 ledgers across the gap.
        expect(parseCompleteLedgers('100-108,200-210')).toEqual({
            oldest: 100,
            newest: 210,
            rangeCount: 2,
            ledgerCount: 20,
        });
    });

    it('parses a bare number as a single-ledger range (rippled RangeSet singleton form)', () => {
        expect(parseCompleteLedgers('100')).toEqual({
            oldest: 100,
            newest: 100,
            rangeCount: 1,
            ledgerCount: 1,
        });
    });

    it('parses a mix of singleton and dashed parts', () => {
        expect(parseCompleteLedgers('32569,32571-105323658')).toEqual({
            oldest: 32569,
            newest: 105323658,
            rangeCount: 2,
            ledgerCount: 1 + (105323658 - 32571 + 1),
        });
    });

    it('returns null for empty, "empty", null and undefined', () => {
        expect(parseCompleteLedgers('')).toBeNull();
        expect(parseCompleteLedgers('empty')).toBeNull();
        expect(parseCompleteLedgers('EMPTY')).toBeNull();
        expect(parseCompleteLedgers(null)).toBeNull();
        expect(parseCompleteLedgers(undefined)).toBeNull();
    });

    it('returns null for malformed input rather than throwing', () => {
        expect(parseCompleteLedgers('abc')).toBeNull();
        expect(parseCompleteLedgers('200-100')).toBeNull(); // end < start
        expect(parseCompleteLedgers('1-2-3')).toBeNull();
        expect(parseCompleteLedgers('-5')).toBeNull();
        expect(parseCompleteLedgers('0x10-20')).toBeNull();
        expect(parseCompleteLedgers('1e3-1001')).toBeNull();
        expect(parseCompleteLedgers('0-')).toBeNull();
    });

    it('parses many ranges without spreading them into a function call', () => {
        const input = Array.from({ length: 200000 }, (_, index) => `${index}`).join(',');

        expect(parseCompleteLedgers(input)).toEqual({
            oldest: 0,
            newest: 199999,
            rangeCount: 200000,
            ledgerCount: 200000,
        });
    });
});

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
