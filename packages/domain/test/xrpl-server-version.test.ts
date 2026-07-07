import { describe, expect, it } from '@jest/globals';
import {
    InvalidXrplServerVersionError,
    parseXrplServerVersion,
    Result,
    type InvalidXrplServerVersionReason,
} from '../src/index.ts';

function unwrap<Value, Error>(result: Result<Value, Error>): Value {
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function expectInvalidXrplServerVersion(input: unknown, reason: InvalidXrplServerVersionReason): void {
    const result = parseXrplServerVersion(input);
    if (!Result.isError(result)) {
        throw new Error('expected XRPL server version parse to fail');
    }
    expect(result.error).toBeInstanceOf(InvalidXrplServerVersionError);
    expect(result.error).toMatchObject({ _tag: 'InvalidXrplServerVersion', reason });
}

const maxUint64ServerVersion = '18446744073709551615';
const onePastMaxUint64ServerVersion = '18446744073709551616';

describe('parseXrplServerVersion', () => {
    it('bounds and canonicalizes server versions to uint64 decimal text', () => {
        expect(unwrap(parseXrplServerVersion('0'))).toBe('0');
        expect(unwrap(parseXrplServerVersion(maxUint64ServerVersion))).toBe(maxUint64ServerVersion);
        expectInvalidXrplServerVersion(onePastMaxUint64ServerVersion, 'too_large');
        expect(unwrap(parseXrplServerVersion('0123'))).toBe('123');
    });

    it('rejects invalid server versions with stable reasons', () => {
        expectInvalidXrplServerVersion(42, 'not_string');
        expectInvalidXrplServerVersion('', 'empty');
        expectInvalidXrplServerVersion('1.0', 'not_decimal');
        expectInvalidXrplServerVersion(onePastMaxUint64ServerVersion, 'too_large');
    });
});
