import { describe, expect, it } from '@jest/globals';
import {
    asRecord,
    readHexField,
    toNonEmptyStringOrNull,
    toNonNegativeSafeIntegerDecimalOrNull,
    toNonNegativeSafeIntegerNumberOrNull,
    toNumberOrNull,
    toPortOrNull,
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

describe('strict non-negative safe-integer parsers', () => {
    it('accepts only canonical decimal integer text on decimal-string fields', () => {
        expect(toNonNegativeSafeIntegerDecimalOrNull('0')).toBe(0);
        expect(toNonNegativeSafeIntegerDecimalOrNull('105308228')).toBe(105308228);
        expect(toNonNegativeSafeIntegerDecimalOrNull(String(Number.MAX_SAFE_INTEGER))).toBe(Number.MAX_SAFE_INTEGER);

        for (const value of ['0x10', '1e3', ' 1', '1 ', '', '1.5', '-1', '9007199254740992', 1]) {
            expect(toNonNegativeSafeIntegerDecimalOrNull(value)).toBeNull();
        }
    });

    it('accepts only non-negative safe integer numbers on numeric fields', () => {
        expect(toNonNegativeSafeIntegerNumberOrNull(0)).toBe(0);
        expect(toNonNegativeSafeIntegerNumberOrNull(105308231)).toBe(105308231);
        expect(toNonNegativeSafeIntegerNumberOrNull(Number.MAX_SAFE_INTEGER)).toBe(Number.MAX_SAFE_INTEGER);

        for (const value of [-1, 1.5, Number.MAX_SAFE_INTEGER + 1, NaN, Infinity, -Infinity, '1']) {
            expect(toNonNegativeSafeIntegerNumberOrNull(value)).toBeNull();
        }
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

describe('toPortOrNull', () => {
    it('accepts integer numbers and decimal digit strings in the TCP port range', () => {
        for (const value of [1, 80, 65535, '1', '80', '65535', '00080']) {
            expect(toPortOrNull(value)).toBe(Number(value));
        }
    });

    it('rejects malformed strings and values outside the TCP port range', () => {
        for (const value of [
            '',
            ' ',
            ' 80',
            '80 ',
            '+80',
            '-80',
            '80.5',
            '8e1',
            '0x50',
            '80x',
            '0',
            '65536',
            '9007199254740992',
            0,
            -1,
            80.5,
            65536,
            Number.MAX_SAFE_INTEGER + 1,
            Number.NaN,
            Number.POSITIVE_INFINITY,
            null,
            undefined,
        ]) {
            expect(toPortOrNull(value)).toBeNull();
        }
    });
});
