import { describe, expect, it } from '@jest/globals';
import { observationProvenanceReplaces } from '../src/index.ts';

const direct = { direct: true };
const listed = { direct: false };

describe('observationProvenanceReplaces', () => {
    it('lets any observation establish a value when none is remembered yet', () => {
        expect(observationProvenanceReplaces(undefined, direct)).toBe(true);
        expect(observationProvenanceReplaces(undefined, listed)).toBe(true);
    });

    it('lets a direct observation replace a stored listing (upgrade to first-hand)', () => {
        expect(observationProvenanceReplaces(listed, direct)).toBe(true);
    });

    it('never lets a listing downgrade a directly observed value', () => {
        expect(observationProvenanceReplaces(direct, listed)).toBe(false);
    });

    it('lets equal provenance replace, so the newer sighting wins within direct or within listed', () => {
        expect(observationProvenanceReplaces(direct, direct)).toBe(true);
        expect(observationProvenanceReplaces(listed, listed)).toBe(true);
    });
});
