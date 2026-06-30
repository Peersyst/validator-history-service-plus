import { describe, expect, it } from '@jest/globals';
import { firstObservationOrChanged } from '../src/index.ts';

describe('firstObservationOrChanged', () => {
    it('is true for a first observed value and for a real change, false when unchanged', () => {
        expect(firstObservationOrChanged(undefined, '2.0.0')).toBe(true);
        expect(firstObservationOrChanged('2.0.0', '2.1.0')).toBe(true);
        expect(firstObservationOrChanged('2.0.0', '2.0.0')).toBe(false);
    });
});
