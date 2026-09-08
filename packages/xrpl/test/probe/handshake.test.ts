import { describe, expect, it } from '@jest/globals';
import { parseNodePublicKey, Result, type NodePublicKey } from '@vhs-plus/domain';
import { deriveKeypair } from 'ripple-keypairs';
import {
    buildUpgradeRequest,
    computeSessionSignature,
    parseHandshakeResponse,
    type HandshakeKeypair,
} from '../../src/probe/handshake.ts';
import { generateProbeKeypair } from '../../src/probe/keypair.ts';
import { createSigningKey } from '../signing.ts';

const finished = Buffer.from(Array.from({ length: 12 }, (_, i) => i + 1));
const peerFinished = Buffer.from(Array.from({ length: 12 }, (_, i) => 12 - i));

function nodeKey(value: string): NodePublicKey {
    const result = parseNodePublicKey(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

// A peer identity that signs the same TLS Finished mix (the mix is symmetric across the two ends).
function peerIdentity(): { keypair: HandshakeKeypair; base58: string; canonicalKey: NodePublicKey; signature: string } {
    const { keypair, nodePublicKeyBase58 } = generateProbeKeypair();
    const signature = computeSessionSignature({ finished, peerFinished, keypair });
    return { keypair, base58: nodePublicKeyBase58, canonicalKey: nodeKey(nodePublicKeyBase58), signature };
}

function mlDsaResponse() {
    const key = createSigningKey('ml-dsa-44');
    // Independently calculated SHA512Half(SHA512(finished) XOR SHA512(peerFinished)).
    const sharedValueHex = '6d51aea95f591d61c4ebc0efbf53882a2032e63fd3228b1e96cce7840beccde5';
    return {
        expectedKey: nodeKey(key.base58),
        finished: Buffer.from(finished),
        peerFinished: Buffer.from(peerFinished),
        responseHead: response('HTTP/1.1 101 Switching Protocols', {
            'Public-Key': key.base58,
            'Session-Signature': Buffer.from(key.sign(sharedValueHex), 'hex').toString('base64'),
        }),
    };
}

function response(statusLine: string, headers: Record<string, string>): string {
    const lines = [statusLine, ...Object.entries(headers).map(([name, value]) => `${name}: ${value}`)];
    return `${lines.join('\r\n')}\r\n\r\n`;
}

describe('computeSessionSignature', () => {
    it('has a deterministic known-answer signature over the mix', () => {
        // Fixed secp256k1 seed => deterministic (RFC 6979) DER signature over sha512Half of the 64-byte mix.
        const keypair = deriveKeypair('sn259rEFXrQrWyx3Q7XneWcwV6dfL');
        const signature = computeSessionSignature({ finished, peerFinished, keypair });
        expect(signature).toBe(
            'MEQCIA8j5xpazN6x68gBmgqe5KaEjdo/7GUVNl0aUbsrN02EAiAT5ZezfZxcg/F8Oxs8G6I922Vj2YzcglBDfdQLgMqVQA==',
        );
    });

    it('verifies against the signer node public key', () => {
        const { canonicalKey, base58, signature } = peerIdentity();
        const outcome = parseHandshakeResponse({
            responseHead: response('HTTP/1.1 101 Switching Protocols', {
                'Public-Key': base58,
                'Session-Signature': signature,
            }),
            expectedKey: canonicalKey,
            finished,
            peerFinished,
        });
        expect(outcome).toEqual({ kind: 'accepted', serverPublicKey: canonicalKey });
    });

    it('rejects an all-zero mix (identical Finished messages)', () => {
        const keypair = deriveKeypair('sn259rEFXrQrWyx3Q7XneWcwV6dfL');
        const same = Buffer.from([9, 9, 9, 9]);
        expect(() => computeSessionSignature({ finished: same, peerFinished: same, keypair })).toThrow();
    });
});

describe('buildUpgradeRequest', () => {
    const base = { nodePublicKeyBase58: 'nABC', sessionSignature: 'SIGN' };

    it('includes Network-ID when networkId is non-null and never Network-Time', () => {
        const request = buildUpgradeRequest({ ...base, networkId: 0 });
        expect(request).toContain('\r\nNetwork-ID: 0\r\n');
        expect(request).not.toContain('Network-Time');
        expect(request).toContain('\r\nConnection: Upgrade\r\n');
        expect(request).toContain('\r\nUpgrade: XRPL/2.1, XRPL/2.2\r\n');
        expect(request).toContain('\r\nConnect-As: Peer\r\n');
        expect(request).toContain('\r\nCrawl: private\r\n');
        expect(request).toContain('\r\nPublic-Key: nABC\r\n');
        expect(request).toContain('\r\nSession-Signature: SIGN\r\n');
        expect(request.endsWith('\r\n\r\n')).toBe(true);
    });

    it('omits Network-ID when networkId is null', () => {
        const request = buildUpgradeRequest({ ...base, networkId: null });
        expect(request).not.toContain('Network-ID');
        expect(request).not.toContain('Network-Time');
    });
});

describe('parseHandshakeResponse', () => {
    it('verifies a generated ML-DSA-44 peer signature over the TLS shared value', () => {
        const args = mlDsaResponse();
        expect(parseHandshakeResponse(args)).toEqual({ kind: 'accepted', serverPublicKey: args.expectedKey });
    });

    it.each(['changed_tls', 'zero_mix', 'wrong_identity', 'changed_signature', 'invalid_base64'])(
        'rejects an ML-DSA-44 handshake with %s',
        (failure) => {
            const args = mlDsaResponse();
            if (failure === 'changed_tls') args.finished[0] = (args.finished[0] ?? 0) ^ 1;
            if (failure === 'zero_mix') args.peerFinished = args.finished;
            if (failure === 'wrong_identity') args.expectedKey = peerIdentity().canonicalKey;
            if (failure === 'changed_signature') {
                args.responseHead = args.responseHead.replace(/(Session-Signature: )[^\r]+/i, '$1AA==');
            }
            if (failure === 'invalid_base64') {
                args.responseHead = args.responseHead.replace(/(Session-Signature: )/i, '$1!');
            }
            expect(parseHandshakeResponse(args)).toEqual({ kind: 'rejected', reason: 'identity_mismatch' });
        },
    );

    it('accepts a 101 with the matching key and a valid signature', () => {
        const { canonicalKey, base58, signature } = peerIdentity();
        const outcome = parseHandshakeResponse({
            responseHead: response('HTTP/1.1 101 Switching Protocols', {
                'Public-Key': base58,
                'Session-Signature': signature,
            }),
            expectedKey: canonicalKey,
            finished,
            peerFinished,
        });
        expect(outcome).toEqual({ kind: 'accepted', serverPublicKey: canonicalKey });
    });

    it('rejects a 101 whose Public-Key is not the expected key', () => {
        const { base58, signature } = peerIdentity();
        const other = generateProbeKeypair();
        const outcome = parseHandshakeResponse({
            responseHead: response('HTTP/1.1 101 Switching Protocols', {
                'Public-Key': base58,
                'Session-Signature': signature,
            }),
            expectedKey: nodeKey(other.nodePublicKeyBase58),
            finished,
            peerFinished,
        });
        expect(outcome).toEqual({ kind: 'rejected', reason: 'identity_mismatch' });
    });

    it('rejects a 101 with a bad signature', () => {
        const { canonicalKey, base58 } = peerIdentity();
        // A different keypair's signature does not verify against the expected node key.
        const wrongSig = computeSessionSignature({ finished, peerFinished, keypair: generateProbeKeypair().keypair });
        const outcome = parseHandshakeResponse({
            responseHead: response('HTTP/1.1 101 Switching Protocols', {
                'Public-Key': base58,
                'Session-Signature': wrongSig,
            }),
            expectedKey: canonicalKey,
            finished,
            peerFinished,
        });
        expect(outcome).toEqual({ kind: 'rejected', reason: 'identity_mismatch' });
    });

    it('returns peer-full on 503', () => {
        const { canonicalKey } = peerIdentity();
        const outcome = parseHandshakeResponse({
            responseHead: response('HTTP/1.1 503 Service Unavailable', {}),
            expectedKey: canonicalKey,
            finished,
            peerFinished,
        });
        expect(outcome).toEqual({ kind: 'peer-full' });
    });

    it('rejects any other status', () => {
        const { canonicalKey } = peerIdentity();
        const outcome = parseHandshakeResponse({
            responseHead: response('HTTP/1.1 400 Bad Request', {}),
            expectedKey: canonicalKey,
            finished,
            peerFinished,
        });
        expect(outcome).toEqual({ kind: 'rejected', reason: 'http_400' });
    });
});
