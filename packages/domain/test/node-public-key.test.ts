import { describe, expect, it } from '@jest/globals';
import {
    InvalidNodePublicKeyError,
    nodePublicKeyToBytes,
    nodePublicKeyToString,
    parseNodePublicKey,
    Result,
    type InvalidNodePublicKeyReason,
} from '../src/index.ts';
import { codec, encodeNodePublic } from 'ripple-address-codec';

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
        expect(nodePublicKeyToBytes(result.value)).toEqual(keyBytes);
    });

    it('normalizes a base64-encoded node public key to canonical base58', () => {
        const result = parseNodePublicKey(base64);
        if (Result.isError(result)) {
            throw result.error;
        }
        expect(nodePublicKeyToString(result.value)).toBe(canonicalBase58);
    });

    it.each([0x00, 0xed])('normalizes ML-DSA-44 encodings with first byte %s to one full identity', (firstByte) => {
        const bytes = Buffer.from(Array.from({ length: 1312 }, (_, i) => (firstByte + i * 37) % 256));
        const base58 = codec.encode(bytes, { versions: [0x1c], expectedLength: bytes.length });
        for (const encoded of [base58, bytes.toString('base64')]) {
            const result = parseNodePublicKey(encoded);
            if (Result.isError(result)) throw result.error;
            expect(nodePublicKeyToString(result.value)).toBe(base58);
            expect(Buffer.from(nodePublicKeyToBytes(result.value))).toEqual(bytes);
        }
    });

    it('rejects unsupported lengths, bad checksums, and non-node token types for long keys', () => {
        for (const length of [1311, 1313, 1952, 2592]) {
            const bytes = Buffer.alloc(length, 2);
            expectInvalidNodePublicKey(bytes.toString('base64'), 'undecodable');
            expectInvalidNodePublicKey(
                codec.encode(bytes, { versions: [0x1c], expectedLength: length }),
                'undecodable',
            );
        }
        const bytes = Buffer.alloc(1312, 2);
        const base58 = codec.encode(bytes, { versions: [0x1c], expectedLength: bytes.length });
        expectInvalidNodePublicKey(`${base58.slice(0, -1)}${base58.endsWith('r') ? 'p' : 'r'}`, 'undecodable');
        expectInvalidNodePublicKey(
            codec.encode(bytes, { versions: [0x23], expectedLength: bytes.length }),
            'undecodable',
        );
        expectInvalidNodePublicKey('r'.repeat(100_000), 'undecodable');
    });

    it('rejects non-canonical base64 padding bits on ML-DSA-44 keys', () => {
        const base64 = Buffer.alloc(1312, 2).toString('base64');
        const nonCanonical = `${base64.slice(0, -4)}Ah==`;
        expect(Buffer.from(nonCanonical, 'base64')).toEqual(Buffer.from(base64, 'base64'));
        expectInvalidNodePublicKey(nonCanonical, 'undecodable');
        expectInvalidNodePublicKey(base64.slice(0, -2), 'undecodable');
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
