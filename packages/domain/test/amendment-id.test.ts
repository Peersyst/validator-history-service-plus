import { describe, expect, it } from '@jest/globals';
import {
    InvalidAmendmentIdError,
    parseAmendmentId,
    Result,
    type InvalidAmendmentIdReason,
} from '../src/index.ts';

function unwrap<Value, Error>(result: Result<Value, Error>): Value {
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function expectInvalidAmendmentId(input: unknown, reason: InvalidAmendmentIdReason): void {
    const result = parseAmendmentId(input);
    if (!Result.isError(result)) {
        throw new Error('expected amendment id parse to fail');
    }
    expect(result.error).toBeInstanceOf(InvalidAmendmentIdError);
    expect(result.error).toMatchObject({ _tag: 'InvalidAmendmentId', reason });
}

const canonicalAmendmentId = 'A'.repeat(64);

describe('parseAmendmentId', () => {
    it('parses amendment ids as uppercase 64-character hex', () => {
        expect(unwrap(parseAmendmentId('a'.repeat(64)))).toBe(canonicalAmendmentId);
        expect(unwrap(parseAmendmentId(canonicalAmendmentId))).toBe(canonicalAmendmentId);
    });

    it('rejects invalid amendment ids with stable reasons and length boundaries', () => {
        expectInvalidAmendmentId(42, 'not_string');
        expectInvalidAmendmentId('A'.repeat(63), 'bad_length');
        expectInvalidAmendmentId(`${canonicalAmendmentId}0`, 'bad_length');
        expectInvalidAmendmentId('G'.repeat(64), 'not_hex');
    });
});
