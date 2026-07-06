import { describe, expect, it } from '@jest/globals';
import {
    asRecord,
    readHexField,
    toIntOrNull,
    toNonEmptyStringOrNull,
    toNumberOrNull,
    toStringArrayOrNull,
} from '../src/value-parsers.ts';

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

describe('toStringArrayOrNull', () => {
    it('passes an all-string array through', () => {
        expect(toStringArrayOrNull(['a', 'b'])).toEqual(['a', 'b']);
    });

    it('passes an empty array through', () => {
        expect(toStringArrayOrNull([])).toEqual([]);
    });

    it('rejects a non-array', () => {
        expect(toStringArrayOrNull(null)).toBeNull();
        expect(toStringArrayOrNull(undefined)).toBeNull();
        expect(toStringArrayOrNull('a')).toBeNull();
        expect(toStringArrayOrNull({ 0: 'a' })).toBeNull();
    });

    it('rejects the whole array when any entry is a non-string, never filtering silently', () => {
        expect(toStringArrayOrNull(['a', 1])).toBeNull();
        expect(toStringArrayOrNull(['a', null])).toBeNull();
    });
});

describe('toNumberOrNull', () => {
    it('passes a finite number through, including zero', () => {
        expect(toNumberOrNull(3.5)).toBe(3.5);
        expect(toNumberOrNull(0)).toBe(0);
        expect(toNumberOrNull(-12)).toBe(-12);
    });

    it('coerces a non-empty numeric string', () => {
        expect(toNumberOrNull('42')).toBe(42);
        expect(toNumberOrNull('-1.5')).toBe(-1.5);
    });

    it('rejects an empty or whitespace-only string rather than coercing it to zero', () => {
        expect(toNumberOrNull('')).toBeNull();
        expect(toNumberOrNull('   ')).toBeNull();
    });

    it('rejects non-finite numbers and their string spellings', () => {
        expect(toNumberOrNull(NaN)).toBeNull();
        expect(toNumberOrNull(Infinity)).toBeNull();
        expect(toNumberOrNull(-Infinity)).toBeNull();
        expect(toNumberOrNull('Infinity')).toBeNull();
        expect(toNumberOrNull('NaN')).toBeNull();
    });

    it('rejects non-number, non-string values', () => {
        expect(toNumberOrNull(null)).toBeNull();
        expect(toNumberOrNull(undefined)).toBeNull();
        expect(toNumberOrNull({})).toBeNull();
        expect(toNumberOrNull(['1'])).toBeNull();
    });
});

describe('toIntOrNull', () => {
    it('truncates a fractional number toward zero', () => {
        expect(toIntOrNull(7.9)).toBe(7);
        expect(toIntOrNull('-2.9')).toBe(-2);
    });

    it('passes an integer through unchanged', () => {
        expect(toIntOrNull(42)).toBe(42);
        expect(toIntOrNull(-3)).toBe(-3);
    });

    it('coerces a numeric string', () => {
        expect(toIntOrNull('15')).toBe(15);
    });

    it('rejects non-finite and non-numeric values', () => {
        expect(toIntOrNull('Infinity')).toBeNull();
        expect(toIntOrNull(NaN)).toBeNull();
        expect(toIntOrNull('abc')).toBeNull();
        expect(toIntOrNull(null)).toBeNull();
    });
});
