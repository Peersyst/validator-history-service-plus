import { describe, expect, it } from '@jest/globals';
import {
    InvalidValidatorPublicKeyError,
    parseValidatorPublicKey,
    Result,
    validatorPublicKeyToString,
    type NodePublicKey,
} from '../src/index.ts';

// Captured from the public validations stream of a real node: a validator master key and the
// ephemeral signing key it validated with (both use the base58 node-public token type).
const capturedMasterKey = 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf';
const capturedSigningKey = 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc';

describe('parseValidatorPublicKey', () => {
    it('keeps a canonical base58 validator master key (idempotent re-encode)', () => {
        const result = parseValidatorPublicKey(capturedMasterKey);
        if (Result.isError(result)) {
            throw result.error;
        }
        expect(validatorPublicKeyToString(result.value)).toBe(capturedMasterKey);
    });

    it('accepts an ephemeral signing key carried in the same token format', () => {
        const result = parseValidatorPublicKey(capturedSigningKey);
        if (Result.isError(result)) {
            throw result.error;
        }
        expect(validatorPublicKeyToString(result.value)).toBe(capturedSigningKey);
    });

    it('rejects a non-string with reason not_string', () => {
        const result = parseValidatorPublicKey(123);
        if (!Result.isError(result)) {
            throw new Error('expected parse to fail');
        }
        expect(result.error).toBeInstanceOf(InvalidValidatorPublicKeyError);
        expect(result.error).toMatchObject({ _tag: 'InvalidValidatorPublicKey', reason: 'not_string' });
    });

    it('rejects an XRPL account address with reason undecodable', () => {
        const result = parseValidatorPublicKey('rHb9CJAWyB4rj91VRWn96DkukG4bwdtyTh');
        if (!Result.isError(result)) {
            throw new Error('expected parse to fail');
        }
        expect(result.error).toMatchObject({ _tag: 'InvalidValidatorPublicKey', reason: 'undecodable' });
    });

    it('rejects an undecodable string with reason undecodable', () => {
        const result = parseValidatorPublicKey('not-a-key');
        if (!Result.isError(result)) {
            throw new Error('expected parse to fail');
        }
        expect(result.error).toMatchObject({ _tag: 'InvalidValidatorPublicKey', reason: 'undecodable' });
    });

    it('keeps the validator and node key brands apart at compile time', () => {
        const result = parseValidatorPublicKey(capturedMasterKey);
        if (Result.isError(result)) {
            throw result.error;
        }
        // @ts-expect-error a validator public key must not be assignable to a node public key
        const nodeKey: NodePublicKey = result.value;
        expect(nodeKey).toBe(capturedMasterKey);
    });
});
