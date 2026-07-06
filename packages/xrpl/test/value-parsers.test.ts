import { describe, expect, it } from '@jest/globals';
import { asRecord, readHexField, toNonEmptyStringOrNull } from '../src/value-parsers.ts';

describe('asRecord', () => {
    it('narrows a plain object to a record', () => {
        const value = { a: 1 };
        expect(asRecord(value)).toBe(value);
    });

    it('rejects arrays, keeping array wire shapes out of the record path', () => {
        expect(asRecord([])).toBeNull();
        expect(asRecord([1, 2, 3])).toBeNull();
    });

    it('rejects non-objects and null', () => {
        expect(asRecord(null)).toBeNull();
        expect(asRecord(undefined)).toBeNull();
        expect(asRecord('object')).toBeNull();
        expect(asRecord(42)).toBeNull();
        expect(asRecord(true)).toBeNull();
    });
});

describe('readHexField', () => {
    it('returns the field uppercased when it is even-length hex', () => {
        expect(readHexField({ Sig: 'abcd12' }, 'Sig')).toBe('ABCD12');
        expect(readHexField({ Sig: 'ABCD12' }, 'Sig')).toBe('ABCD12');
    });

    it('rejects an odd-length hex string', () => {
        expect(readHexField({ Sig: 'abc' }, 'Sig')).toBeNull();
    });

    it('rejects a non-hex string', () => {
        expect(readHexField({ Sig: 'xyz1' }, 'Sig')).toBeNull();
    });

    it('rejects a non-string or absent field', () => {
        expect(readHexField({ Sig: 1234 }, 'Sig')).toBeNull();
        expect(readHexField({ Sig: null }, 'Sig')).toBeNull();
        expect(readHexField({}, 'Sig')).toBeNull();
    });
});

describe('toNonEmptyStringOrNull', () => {
    it('returns a non-empty string unchanged', () => {
        expect(toNonEmptyStringOrNull('value')).toBe('value');
    });

    it('rejects an empty string', () => {
        expect(toNonEmptyStringOrNull('')).toBeNull();
    });

    it('rejects non-strings', () => {
        expect(toNonEmptyStringOrNull(0)).toBeNull();
        expect(toNonEmptyStringOrNull(null)).toBeNull();
        expect(toNonEmptyStringOrNull(undefined)).toBeNull();
        expect(toNonEmptyStringOrNull(['a'])).toBeNull();
    });
});
