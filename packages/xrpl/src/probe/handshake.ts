// XRPL peer-protocol handshake: the session-signature crypto, the HTTP/1.1 upgrade request, and the
// response parse with identity verification. Confirmed against rippled `Handshake.cpp`: each TLS
// Finished message is hashed with full SHA-512 (64 bytes), the two cookies are XORed into the `mix`,
// and the shared value is `sha512Half(mix)`. `ripple-keypairs.sign` for secp256k1 hashes its message
// with `sha512Half` before signing, so signing `mix` reproduces rippled's `signDigest(sharedValue)`.
import { createHash } from 'node:crypto';
import { parseNodePublicKey, Result, type NodePublicKey } from '@vhs-plus/domain';
import { decodeNodePublic } from 'ripple-address-codec';
import { sign } from 'ripple-keypairs';
import { verifySafely } from '../keys.ts';

/** An ephemeral node keypair in ripple-keypairs hex form. */
export interface HandshakeKeypair {
    readonly publicKey: string;
    readonly privateKey: string;
}

/**
 * Compute the base64 session signature over the TLS Finished mix. `mix = SHA512(finished) XOR
 * SHA512(peerFinished)`; an all-zero mix (identical Finished messages) is rejected. The DER secp256k1
 * signature is returned base64-encoded for the `Session-Signature` header.
 */
export function computeSessionSignature(args: {
    readonly finished: Uint8Array;
    readonly peerFinished: Uint8Array;
    readonly keypair: HandshakeKeypair;
}): string {
    const mix = computeMix(args.finished, args.peerFinished);
    if (isAllZero(mix)) {
        throw new Error('TLS Finished mix is all zero');
    }
    const derHex = sign(mix.toString('hex'), args.keypair.privateKey);
    return Buffer.from(derHex, 'hex').toString('base64');
}

/**
 * Build the raw HTTP/1.1 upgrade request. Emits exactly the headers rippled needs to accept a peer
 * crawler: `Network-ID` only when `networkId !== null`, and never `Network-Time`.
 */
export function buildUpgradeRequest(args: {
    readonly nodePublicKeyBase58: string;
    readonly sessionSignature: string;
    readonly networkId: number | null;
}): string {
    const lines = [
        'GET / HTTP/1.1',
        'Connection: Upgrade',
        'Upgrade: XRPL/2.1, XRPL/2.2',
        'Connect-As: Peer',
        'Crawl: private',
    ];
    if (args.networkId !== null) {
        lines.push(`Network-ID: ${args.networkId}`);
    }
    lines.push(`Public-Key: ${args.nodePublicKeyBase58}`);
    lines.push(`Session-Signature: ${args.sessionSignature}`);
    return `${lines.join('\r\n')}\r\n\r\n`;
}

/** Result of parsing the peer's handshake response head. */
export type HandshakeOutcome =
    | { readonly kind: 'accepted'; readonly serverPublicKey: NodePublicKey }
    | { readonly kind: 'peer-full'; readonly peerIps: readonly string[] }
    | { readonly kind: 'rejected'; readonly reason: string };

/**
 * Parse the response head. On 101 the server `Public-Key` must equal `expectedKey` and the response
 * `Session-Signature` must verify over the same mix; any failure is `rejected` with reason
 * `identity_mismatch`, so a success RTT is never attributed to the wrong node. HTTP 503 is `peer-full`
 * with any advertised `peer-ips`; every other status is `rejected`.
 */
export function parseHandshakeResponse(args: {
    readonly responseHead: string;
    readonly expectedKey: NodePublicKey;
    readonly finished: Uint8Array;
    readonly peerFinished: Uint8Array;
}): HandshakeOutcome {
    const parsed = parseResponseHead(args.responseHead);
    if (parsed === null) {
        return { kind: 'rejected', reason: 'malformed_response' };
    }
    const { statusCode, headers } = parsed;
    if (statusCode === 503) {
        return { kind: 'peer-full', peerIps: parsePeerIps(headers['peer-ips']) };
    }
    if (statusCode !== 101) {
        return { kind: 'rejected', reason: `http_${statusCode}` };
    }

    const serverKeyResult = parseNodePublicKey(headers['public-key']);
    if (Result.isError(serverKeyResult)) {
        return { kind: 'rejected', reason: 'identity_mismatch' };
    }
    const serverPublicKey = serverKeyResult.value;
    if (serverPublicKey !== args.expectedKey) {
        return { kind: 'rejected', reason: 'identity_mismatch' };
    }
    const signature = headers['session-signature'];
    if (signature === undefined || !verifyServerSignature(serverPublicKey, signature, args.finished, args.peerFinished)) {
        return { kind: 'rejected', reason: 'identity_mismatch' };
    }
    return { kind: 'accepted', serverPublicKey };
}

/** Verify the server's session signature over the mix using the server's node public key. */
function verifyServerSignature(
    serverPublicKey: NodePublicKey,
    signatureBase64: string,
    finished: Uint8Array,
    peerFinished: Uint8Array,
): boolean {
    const mix = computeMix(finished, peerFinished);
    if (isAllZero(mix)) {
        return false;
    }
    let publicKeyHex: string;
    let signatureHex: string;
    try {
        publicKeyHex = Buffer.from(decodeNodePublic(serverPublicKey)).toString('hex');
        signatureHex = Buffer.from(signatureBase64, 'base64').toString('hex');
    } catch {
        return false;
    }
    return verifySafely(mix.toString('hex'), signatureHex, publicKeyHex);
}

/** `mix = SHA512(finished) XOR SHA512(peerFinished)` (64 bytes). Shared by signing and verifying. */
function computeMix(finished: Uint8Array, peerFinished: Uint8Array): Buffer {
    const a = createHash('sha512').update(finished).digest();
    const b = createHash('sha512').update(peerFinished).digest();
    const mix = Buffer.alloc(a.length);
    for (let i = 0; i < a.length; i += 1) {
        mix[i] = (a[i] ?? 0) ^ (b[i] ?? 0);
    }
    return mix;
}

function isAllZero(buf: Buffer): boolean {
    return buf.every((byte) => byte === 0);
}

/** Parse the status code and lowercased headers of an HTTP response head (up to the blank line). */
function parseResponseHead(responseHead: string): { readonly statusCode: number; readonly headers: HeaderMap } | null {
    const lines = responseHead.split(/\r\n/);
    const statusLine = lines[0];
    if (statusLine === undefined) {
        return null;
    }
    const match = /^HTTP\/1\.\d\s+(\d{3})/.exec(statusLine);
    if (match === null) {
        return null;
    }
    const headers: Record<string, string> = {};
    for (let i = 1; i < lines.length; i += 1) {
        const line = lines[i];
        if (line === undefined || line === '') {
            break;
        }
        const separator = line.indexOf(':');
        if (separator === -1) {
            continue;
        }
        const name = line.slice(0, separator).trim().toLowerCase();
        const value = line.slice(separator + 1).trim();
        // First value wins so a duplicated header cannot be overridden by a later spoofed line.
        if (!(name in headers)) {
            headers[name] = value;
        }
    }
    return { statusCode: Number(match[1]), headers };
}

type HeaderMap = Record<string, string>;

/** Parse a comma-separated `Peer-IPs` header value into a trimmed, non-empty list. */
function parsePeerIps(value: string | undefined): readonly string[] {
    if (value === undefined) {
        return [];
    }
    return value
        .split(',')
        .map((entry) => entry.trim())
        .filter((entry) => entry.length > 0);
}
