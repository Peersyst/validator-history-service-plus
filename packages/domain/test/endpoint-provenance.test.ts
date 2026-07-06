import { describe, expect, it } from '@jest/globals';
import { endpointObservationReplaces } from '../src/index.ts';

const direct = { direct: true };
const listed = { direct: false };

describe('endpointObservationReplaces', () => {
    it('lets a direct observation replace a stored listing (upgrade to first-hand)', () => {
        expect(endpointObservationReplaces(listed, direct)).toBe(true);
    });

    it('does not let a listing downgrade a stored direct observation', () => {
        expect(endpointObservationReplaces(direct, listed)).toBe(false);
    });

    it('lets a later direct observation replace a stored direct one (newer wins within provenance)', () => {
        expect(endpointObservationReplaces(direct, direct)).toBe(true);
    });

    it('lets a later listing replace a stored listing (newer wins within provenance)', () => {
        expect(endpointObservationReplaces(listed, listed)).toBe(true);
    });
});
