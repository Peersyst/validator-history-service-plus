import { describe, expect, it } from '@jest/globals';
import {
    InvalidPublisherPublicKeyError,
    parsePublisherMasterPublicKey,
    parsePublisherSigningPublicKey,
    Result,
    type InvalidPublisherPublicKeyReason,
    type PublisherMasterPublicKey,
    type PublisherSigningPublicKey,
} from '../src/index.ts';

function unwrap<Value, Error>(result: Result<Value, Error>): Value {
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function expectInvalidPublisherPublicKeys(input: unknown, reason: InvalidPublisherPublicKeyReason): void {
    expectInvalidPublisherPublicKeyResult(parsePublisherMasterPublicKey(input), reason);
    expectInvalidPublisherPublicKeyResult(parsePublisherSigningPublicKey(input), reason);
}

function expectInvalidPublisherPublicKeyResult<Value>(
    result: Result<Value, InvalidPublisherPublicKeyError>,
    reason: InvalidPublisherPublicKeyReason,
): void {
    if (!Result.isError(result)) {
        throw new Error('expected publisher public key parse to fail');
    }
    expect(result.error).toBeInstanceOf(InvalidPublisherPublicKeyError);
    expect(result.error).toMatchObject({ _tag: 'InvalidPublisherPublicKey', reason });
}

const canonicalPublisherPublicKey = `ED${'1'.repeat(64)}`;
const canonicalPublisherSigningKey = `02${'2'.repeat(64)}`;

describe('publisher public key parsers', () => {
    it('keeps publisher master and signing key brands apart', () => {
        const master = unwrap(parsePublisherMasterPublicKey(canonicalPublisherPublicKey));
        const signing = unwrap(parsePublisherSigningPublicKey(canonicalPublisherSigningKey));

        expect(master).toBe(canonicalPublisherPublicKey);
        expect(signing).toBe(canonicalPublisherSigningKey);
        // @ts-expect-error a publisher master key must not be assignable to a publisher signing key
        const signingFromMaster: PublisherSigningPublicKey = master;
        expect(signingFromMaster).toBe(master);
        // @ts-expect-error a publisher signing key must not be assignable to a publisher master key
        const masterFromSigning: PublisherMasterPublicKey = signing;
        expect(masterFromSigning).toBe(signing);
    });

    it('parses publisher master and signing keys as uppercase 33-byte hex keys', () => {
        expect(unwrap(parsePublisherMasterPublicKey('ed' + '1'.repeat(64)))).toBe(canonicalPublisherPublicKey);
        expect(unwrap(parsePublisherSigningPublicKey('ed' + '1'.repeat(64)))).toBe(canonicalPublisherPublicKey);
        expect(unwrap(parsePublisherMasterPublicKey('02' + '1'.repeat(64)))).toBe('02' + '1'.repeat(64));
        expect(unwrap(parsePublisherSigningPublicKey('03' + '1'.repeat(64)))).toBe('03' + '1'.repeat(64));
    });

    it('normalizes full ML-DSA-44 master and signing keys to uppercase hex', () => {
        const hex = Buffer.from(Array.from({ length: 1312 }, (_, i) => i % 256)).toString('hex');
        expect(unwrap(parsePublisherMasterPublicKey(hex))).toBe(hex.toUpperCase());
        expect(unwrap(parsePublisherSigningPublicKey(hex))).toBe(hex.toUpperCase());
        expectInvalidPublisherPublicKeys(hex.slice(2), 'bad_length');
        expectInvalidPublisherPublicKeys(`${hex}00`, 'bad_length');
        expectInvalidPublisherPublicKeys(`ZZ${hex.slice(2)}`, 'not_hex');
    });

    it('rejects invalid publisher keys with stable reasons and length boundaries', () => {
        expectInvalidPublisherPublicKeys(42, 'not_string');
        expectInvalidPublisherPublicKeys(canonicalPublisherPublicKey.slice(0, 65), 'bad_length');
        expectInvalidPublisherPublicKeys(`${canonicalPublisherPublicKey}0`, 'bad_length');
        expectInvalidPublisherPublicKeys('ZZ' + '1'.repeat(64), 'not_hex');
        expectInvalidPublisherPublicKeys('11'.repeat(33), 'invalid_key_prefix');
    });
});
