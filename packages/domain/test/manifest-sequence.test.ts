import { describe, expect, it } from '@jest/globals';
import {
    InvalidManifestSequenceError,
    InvalidUnlListSequenceError,
    MANIFEST_REVOCATION_SEQUENCE,
    manifestSequenceToNumber,
    parseManifestSequence,
    parseUnlListSequence,
    Result,
    unlListSequenceToNumber,
    type InvalidSequenceReason,
} from '../src/index.ts';

function unwrap<Value, Error>(result: Result<Value, Error>): Value {
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function expectInvalidManifestSequence(input: unknown, reason: InvalidSequenceReason): void {
    const result = parseManifestSequence(input);
    if (!Result.isError(result)) {
        throw new Error('expected manifest sequence parse to fail');
    }
    expect(result.error).toBeInstanceOf(InvalidManifestSequenceError);
    expect(result.error).toMatchObject({ _tag: 'InvalidManifestSequence', reason });
}

function expectInvalidUnlListSequence(input: unknown, reason: InvalidSequenceReason): void {
    const result = parseUnlListSequence(input);
    if (!Result.isError(result)) {
        throw new Error('expected UNL list sequence parse to fail');
    }
    expect(result.error).toBeInstanceOf(InvalidUnlListSequenceError);
    expect(result.error).toMatchObject({ _tag: 'InvalidUnlListSequence', reason });
}

describe('manifest and UNL list sequence parsers', () => {
    it('bounds manifest and UNL list sequences to uint32, including the 0xffffffff revocation boundary', () => {
        expect(manifestSequenceToNumber(unwrap(parseManifestSequence(0)))).toBe(0);
        expect(manifestSequenceToNumber(unwrap(parseManifestSequence(MANIFEST_REVOCATION_SEQUENCE)))).toBe(
            0xffffffff,
        );
        expect(unlListSequenceToNumber(unwrap(parseUnlListSequence(0)))).toBe(0);
        expect(unlListSequenceToNumber(unwrap(parseUnlListSequence(MANIFEST_REVOCATION_SEQUENCE)))).toBe(
            0xffffffff,
        );
        expectInvalidManifestSequence(-1, 'negative');
        expectInvalidManifestSequence(MANIFEST_REVOCATION_SEQUENCE + 1, 'too_large');
        expectInvalidUnlListSequence(-1, 'negative');
        expectInvalidUnlListSequence(MANIFEST_REVOCATION_SEQUENCE + 1, 'too_large');
    });

    it('rejects invalid manifest sequences with stable reasons', () => {
        expectInvalidManifestSequence('0', 'not_number');
        expectInvalidManifestSequence(1.5, 'not_integer');
        expectInvalidManifestSequence(Number.MAX_SAFE_INTEGER + 1, 'not_safe_integer');
        expectInvalidManifestSequence(-1, 'negative');
        expectInvalidManifestSequence(MANIFEST_REVOCATION_SEQUENCE + 1, 'too_large');
    });

    it('rejects invalid UNL list sequences with stable reasons', () => {
        expectInvalidUnlListSequence('0', 'not_number');
        expectInvalidUnlListSequence(1.5, 'not_integer');
        expectInvalidUnlListSequence(Number.MAX_SAFE_INTEGER + 1, 'not_safe_integer');
        expectInvalidUnlListSequence(-1, 'negative');
        expectInvalidUnlListSequence(MANIFEST_REVOCATION_SEQUENCE + 1, 'too_large');
    });
});
