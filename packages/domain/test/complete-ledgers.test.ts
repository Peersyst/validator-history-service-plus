import { describe, expect, it } from '@jest/globals';
import { parseCompleteLedgers } from '../src/index.ts';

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

    it('returns null for empty, "empty", null and undefined', () => {
        expect(parseCompleteLedgers('')).toBeNull();
        expect(parseCompleteLedgers('empty')).toBeNull();
        expect(parseCompleteLedgers('EMPTY')).toBeNull();
        expect(parseCompleteLedgers(null)).toBeNull();
        expect(parseCompleteLedgers(undefined)).toBeNull();
    });

    it('returns null for malformed input rather than throwing', () => {
        expect(parseCompleteLedgers('abc')).toBeNull();
        expect(parseCompleteLedgers('100')).toBeNull();
        expect(parseCompleteLedgers('200-100')).toBeNull(); // end < start
        expect(parseCompleteLedgers('1-2-3')).toBeNull();
        expect(parseCompleteLedgers('-5')).toBeNull();
        expect(parseCompleteLedgers('0x10-20')).toBeNull();
        expect(parseCompleteLedgers('1e3-1001')).toBeNull();
        expect(parseCompleteLedgers('0-')).toBeNull();
    });
});
