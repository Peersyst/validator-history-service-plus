import { describe, expect, it } from '@jest/globals';
import { rippleTimeToDate } from '../../src/streams/time.ts';

describe('rippleTimeToDate', () => {
    it('pins the Ripple epoch to 2000-01-01T00:00:00Z', () => {
        expect(rippleTimeToDate(0).toISOString()).toBe('2000-01-01T00:00:00.000Z');
    });

    it('converts a captured signing_time to the observer wall clock', () => {
        // signing_time from the captured full validation fixture.
        expect(rippleTimeToDate(836253971).toISOString()).toBe('2026-07-01T20:46:11.000Z');
    });
});
