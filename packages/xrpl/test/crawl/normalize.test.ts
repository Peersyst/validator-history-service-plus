import { describe, expect, it } from '@jest/globals';
import { encodeNodePublic } from 'ripple-address-codec';
import { defaultNormalizeKey } from '../../src/crawl/normalize.ts';

// The production normalization path from raw `/crawl` key strings to branded NodePublicKey identity. These
// tests pin `defaultNormalizeKey` directly, not through a fake normalizer: crawler tests inject an
// identity stub, so this file is the only guard that garbage keys cannot become node identities.
//
// Build a guaranteed-valid node public key from 33 bytes with a valid secp256k1 prefix (0x02).
// `/crawl` carries the crawled node's own key as this canonical base58 and peer keys as base64.
const keyBytes = new Uint8Array(33).fill(2);
const canonicalBase58 = encodeNodePublic(keyBytes);
const base64Peer = Buffer.from(keyBytes).toString('base64');

describe('defaultNormalizeKey', () => {
    it('brands a canonical base58 node key as its identical canonical form', () => {
        // Success branch: the parsed value passes through as the branded identity, not null. An
        // inverted ternary would return null here and silently drop every real node.
        expect(defaultNormalizeKey(canonicalBase58)).toBe(canonicalBase58);
    });

    it('normalizes a base64 peer-listing key to canonical base58 identity', () => {
        // What normalize adds over the raw string: the base64 `overlay.active` form and the base58
        // `pubkey_node` form collapse to one canonical identity, so the same node is not double-counted.
        expect(defaultNormalizeKey(base64Peer)).toBe(canonicalBase58);
    });

    it('returns null for an undecodable key string', () => {
        // Error branch: an inverted ternary would turn this garbage into a node identity.
        expect(defaultNormalizeKey('not-a-key')).toBeNull();
    });

    it('returns null for an empty key string', () => {
        expect(defaultNormalizeKey('')).toBeNull();
    });

    it('returns null for a well-encoded key with an invalid algorithm prefix', () => {
        // Decodable base58 of the right length but a zero prefix byte: valid encoding, not a valid
        // node key. Normalize collapses every domain rejection reason to a single null.
        expect(defaultNormalizeKey(encodeNodePublic(Buffer.alloc(33)))).toBeNull();
    });
});
