import { describe, expect, it } from '@jest/globals';
import {
    InvalidNodePublicKeyError,
    nodePublicKeyToString,
    parseNodePublicKey,
    Result,
} from '../src/index.ts';
import { encodeNodePublic } from 'ripple-address-codec';

// Build a guaranteed-valid node public key from raw 33 bytes. Derive its base64 peer-listing form.
const keyBytes = new Uint8Array(33).fill(2);
const canonicalBase58 = encodeNodePublic(keyBytes);
const base64 = Buffer.from(keyBytes).toString('base64');

describe('parseNodePublicKey', () => {
    it('keeps a canonical base58 node public key (idempotent re-encode)', () => {
        const result = parseNodePublicKey(canonicalBase58);
        if (Result.isError(result)) {
            throw result.error;
        }
        expect(nodePublicKeyToString(result.value)).toBe(canonicalBase58);
    });

    it('normalizes a base64-encoded node public key to canonical base58', () => {
        const result = parseNodePublicKey(base64);
        if (Result.isError(result)) {
            throw result.error;
        }
        expect(nodePublicKeyToString(result.value)).toBe(canonicalBase58);
    });

    it('rejects a non-string with reason not_string', () => {
        const result = parseNodePublicKey(123);
        if (!Result.isError(result)) {
            throw new Error('expected parse to fail');
        }
        expect(result.error).toBeInstanceOf(InvalidNodePublicKeyError);
        expect(result.error).toMatchObject({ _tag: 'InvalidNodePublicKey', reason: 'not_string' });
    });

    it('rejects an undecodable string with reason undecodable', () => {
        const result = parseNodePublicKey('not-a-key');
        if (!Result.isError(result)) {
            throw new Error('expected parse to fail');
        }
        expect(result.error).toMatchObject({ _tag: 'InvalidNodePublicKey', reason: 'undecodable' });
    });
});
