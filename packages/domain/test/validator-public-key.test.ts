import { describe, expect, it } from '@jest/globals';
import { codec, encodeNodePublic } from 'ripple-address-codec';
import {
    InvalidValidatorPublicKeyError,
    parseValidatorMasterPublicKey,
    parseValidatorSigningPublicKey,
    Result,
    validatorMasterPublicKeyToString,
    validatorSigningPublicKeyToString,
    type InvalidValidatorPublicKeyReason,
    type NodePublicKey,
    type ValidatorMasterPublicKey,
    type ValidatorSigningPublicKey,
} from '../src/index.ts';

function expectInvalidValidatorPublicKey<Value>(
    parse: (input: unknown) => Result<Value, InvalidValidatorPublicKeyError>,
    input: unknown,
    reason: InvalidValidatorPublicKeyReason,
): void {
    const result = parse(input);
    if (!Result.isError(result)) {
        throw new Error('expected validator public key parse to fail');
    }
    expect(result.error).toBeInstanceOf(InvalidValidatorPublicKeyError);
    expect(result.error).toMatchObject({ _tag: 'InvalidValidatorPublicKey', reason });
}

// Captured from the public validations stream of a real node: a validator master key and the
// ephemeral signing key it validated with (both use the base58 node-public token type).
const capturedMasterKey = 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf';
const capturedSigningKey = 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc';
const invalidPrefixKey = encodeNodePublic(Buffer.alloc(33));

describe('validator public key parsers', () => {
    it('keeps a canonical validator master key with an idempotent re-encode', () => {
        const result = parseValidatorMasterPublicKey(capturedMasterKey);
        if (Result.isError(result)) {
            throw result.error;
        }
        expect(validatorMasterPublicKeyToString(result.value)).toBe(capturedMasterKey);
    });

    it('accepts a canonical validator signing key carried in the same token format', () => {
        const result = parseValidatorSigningPublicKey(capturedSigningKey);
        if (Result.isError(result)) {
            throw result.error;
        }
        expect(validatorSigningPublicKeyToString(result.value)).toBe(capturedSigningKey);
    });

    it('accepts ML-DSA-44 master and signing keys without changing their full identity', () => {
        const bytes = Buffer.from(Array.from({ length: 1312 }, (_, i) => i % 256));
        const base58 = codec.encode(bytes, { versions: [0x1c], expectedLength: bytes.length });
        expect(parseValidatorMasterPublicKey(bytes.toString('hex'), 'hex')).toEqual(
            parseValidatorMasterPublicKey(base58),
        );
        expect(parseValidatorSigningPublicKey(bytes.toString('hex'), 'hex')).toEqual(
            parseValidatorSigningPublicKey(base58),
        );
        const parsers: readonly ((input: unknown) => Result<string, InvalidValidatorPublicKeyError>)[] = [
            parseValidatorMasterPublicKey,
            parseValidatorSigningPublicKey,
        ];
        for (const parse of parsers) {
            const result = parse(base58);
            if (Result.isError(result)) throw result.error;
            expect(result.value).toBe(base58);
            expectInvalidValidatorPublicKey(parse, bytes.toString('base64'), 'undecodable');
        }
    });

    it('keeps validator master and signing key brands apart at compile time', () => {
        const master = parseValidatorMasterPublicKey(capturedMasterKey);
        if (Result.isError(master)) {
            throw master.error;
        }
        const signing = parseValidatorSigningPublicKey(capturedSigningKey);
        if (Result.isError(signing)) {
            throw signing.error;
        }

        // @ts-expect-error a validator master key must not be assignable to a validator signing key
        const signingFromMaster: ValidatorSigningPublicKey = master.value;
        expect(signingFromMaster).toBe(capturedMasterKey);
        // @ts-expect-error a validator signing key must not be assignable to a validator master key
        const masterFromSigning: ValidatorMasterPublicKey = signing.value;
        expect(masterFromSigning).toBe(capturedSigningKey);
    });

    it('rejects invalid validator master keys with stable reasons', () => {
        expectInvalidValidatorPublicKey(parseValidatorMasterPublicKey, 123, 'not_string');
        expectInvalidValidatorPublicKey(parseValidatorMasterPublicKey, 'not-a-key', 'undecodable');
        expectInvalidValidatorPublicKey(parseValidatorMasterPublicKey, invalidPrefixKey, 'invalid_key_prefix');
        expectInvalidValidatorPublicKey(
            parseValidatorMasterPublicKey,
            'rHb9CJAWyB4rj91VRWn96DkukG4bwdtyTh',
            'undecodable',
        );
    });

    it('rejects invalid validator signing keys with stable reasons', () => {
        expectInvalidValidatorPublicKey(parseValidatorSigningPublicKey, 123, 'not_string');
        expectInvalidValidatorPublicKey(parseValidatorSigningPublicKey, 'not-a-key', 'undecodable');
        expectInvalidValidatorPublicKey(parseValidatorSigningPublicKey, invalidPrefixKey, 'invalid_key_prefix');
        expectInvalidValidatorPublicKey(
            parseValidatorSigningPublicKey,
            'rHb9CJAWyB4rj91VRWn96DkukG4bwdtyTh',
            'undecodable',
        );
    });

    it('keeps validator and node key brands apart at compile time', () => {
        const result = parseValidatorMasterPublicKey(capturedMasterKey);
        if (Result.isError(result)) {
            throw result.error;
        }
        // @ts-expect-error a validator master key must not be assignable to a node public key
        const nodeKey: NodePublicKey = result.value;
        expect(nodeKey).toBe(capturedMasterKey);
    });
});
