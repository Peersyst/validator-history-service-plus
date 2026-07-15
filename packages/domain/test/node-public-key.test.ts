import { describe, expect, it } from '@jest/globals';
import {
    InvalidNodePublicKeyError,
    nodePublicKeyToString,
    parseNodePublicKey,
    Result,
    type InvalidNodePublicKeyReason,
} from '../src/index.ts';
import { encodeNodePublic } from 'ripple-address-codec';

function expectInvalidNodePublicKey(input: unknown, reason: InvalidNodePublicKeyReason): void {
    const result = parseNodePublicKey(input);
    if (!Result.isError(result)) {
        throw new Error('expected node public key parse to fail');
    }
    expect(result.error).toBeInstanceOf(InvalidNodePublicKeyError);
    expect(result.error).toMatchObject({ _tag: 'InvalidNodePublicKey', reason });
}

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

    it('rejects a base64 peer key with invalid characters', () => {
        expectInvalidNodePublicKey(`${base64}!`, 'undecodable');
    });

    it('rejects a base64 peer key with malformed padding', () => {
        expectInvalidNodePublicKey(`${base64}=`, 'undecodable');
    });

    it('rejects invalid node public keys with stable reasons and byte-length boundaries', () => {
        expectInvalidNodePublicKey(123, 'not_string');
        expectInvalidNodePublicKey('not-a-key', 'undecodable');
        expectInvalidNodePublicKey(Buffer.alloc(32, 2).toString('base64'), 'undecodable');
        expectInvalidNodePublicKey(Buffer.alloc(34, 2).toString('base64'), 'undecodable');
        expectInvalidNodePublicKey(encodeNodePublic(Buffer.alloc(33)), 'invalid_key_prefix');
        expectInvalidNodePublicKey(Buffer.alloc(33).toString('base64'), 'invalid_key_prefix');
    });
});
