import { describe, expect, it } from '@jest/globals';
import { parseNodePublicKey, Result } from '@vhs-plus/domain';
import { encodeNodePublic } from 'ripple-address-codec';
import { generateProbeKeypair } from '../../src/probe/keypair.ts';

describe('generateProbeKeypair', () => {
    it('returns a parseable base58 node public key', () => {
        const { nodePublicKeyBase58 } = generateProbeKeypair();
        const parsed = parseNodePublicKey(nodePublicKeyBase58);
        expect(Result.isError(parsed)).toBe(false);
        if (!Result.isError(parsed)) {
            expect(parsed.value).toBe(nodePublicKeyBase58);
        }
    });

    it('returns a usable secp256k1 handshake keypair matching the base58 key', () => {
        const { keypair, nodePublicKeyBase58 } = generateProbeKeypair();
        // 33-byte public key => 66 hex chars, with a secp256k1 prefix (0x02 or 0x03).
        expect(keypair.publicKey).toHaveLength(66);
        expect(['02', '03']).toContain(keypair.publicKey.slice(0, 2).toUpperCase());
        expect(encodeNodePublic(Buffer.from(keypair.publicKey, 'hex'))).toBe(nodePublicKeyBase58);
    });

    it('generates a fresh keypair on each call', () => {
        expect(generateProbeKeypair().nodePublicKeyBase58).not.toBe(generateProbeKeypair().nodePublicKeyBase58);
    });
});
