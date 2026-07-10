import { describe, expect, it } from '@jest/globals';
import { MAX_RIPPLE_TIME_SECONDS, rippleTimeToDate } from '../src/time.ts';

describe('rippleTimeToDate', () => {
    it('pins the Ripple epoch to 2000-01-01T00:00:00Z', () => {
        expect(rippleTimeToDate(0).toISOString()).toBe('2000-01-01T00:00:00.000Z');
    });

    it('converts a captured signing_time to the observer wall clock', () => {
        // signing_time from the captured full validation fixture.
        expect(rippleTimeToDate(836253971).toISOString()).toBe('2026-07-01T20:46:11.000Z');
    });

    it('defines the largest Ripple time representable by JavaScript Date', () => {
        expect(rippleTimeToDate(MAX_RIPPLE_TIME_SECONDS).toISOString()).toBe('+275760-09-13T00:00:00.000Z');
        expect(Number.isNaN(rippleTimeToDate(MAX_RIPPLE_TIME_SECONDS + 1).getTime())).toBe(true);
    });
});
