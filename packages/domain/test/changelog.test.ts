import { describe, expect, it } from '@jest/globals';
import { firstObservationOrChanged } from '../src/index.ts';

describe('firstObservationOrChanged', () => {
    it('accepts first observations and changed values only', () => {
        expect(firstObservationOrChanged(undefined, '2.0.0')).toBe(true);
        expect(firstObservationOrChanged('2.0.0', '2.1.0')).toBe(true);
        expect(firstObservationOrChanged('2.0.0', '2.0.0')).toBe(false);
    });
});
