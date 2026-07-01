import { describe, expect, it } from '@jest/globals';
import { normalizeVersion } from '../../src/crawl/version.ts';

describe('normalizeVersion', () => {
    it('strips a rippled-/xrpld- name prefix, keeping the version number', () => {
        expect(normalizeVersion('rippled-3.1.3')).toBe('3.1.3');
        expect(normalizeVersion('xrpld-3.2.0')).toBe('3.2.0');
    });

    it('keeps a bare version number unchanged', () => {
        expect(normalizeVersion('3.1.3')).toBe('3.1.3');
    });

    it('preserves a release-candidate or beta suffix while stripping the prefix', () => {
        expect(normalizeVersion('rippled-2.0.0-rc1')).toBe('2.0.0-rc1');
        expect(normalizeVersion('xrpld-2.2.0-b1')).toBe('2.2.0-b1');
        expect(normalizeVersion('2.0.0-rc1')).toBe('2.0.0-rc1');
    });

    it('returns null for missing or empty input', () => {
        expect(normalizeVersion(null)).toBeNull();
        expect(normalizeVersion(undefined)).toBeNull();
        expect(normalizeVersion('  ')).toBeNull();
    });

    it('leaves an unrecognized value (no name-<number> prefix) unchanged', () => {
        expect(normalizeVersion('weird')).toBe('weird');
    });
});
