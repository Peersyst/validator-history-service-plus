import { Result } from 'better-result';
import { codec } from 'ripple-address-codec';

export type PublicKeyAlgorithm = 'secp256k1' | 'ed25519' | 'ml-dsa-44';
export type PublicKeyEncoding = 'base58' | 'base64' | 'hex';
export type PublicKeyDecodeReason = 'undecodable' | 'bad_length' | 'not_hex' | 'invalid_key_prefix';

/** Key material only. Node, validator, and publisher identities keep their separate brands. */
export interface DecodedPublicKey {
    readonly algorithm: PublicKeyAlgorithm;
    readonly bytes: Uint8Array;
}

// XLS-295 keeps the XRPL node-public token for ML-DSA-44's 1312-byte payload.
// https://github.com/XRPLF/XRPL-Standards/discussions/295
const NODE_PUBLIC_TOKEN = 0x1c;
const ML_DSA_44_PUBLIC_KEY_BYTES = 1312;
const MAX_BASE58_KEY_LENGTH = 1800;
const canonicalBase64Pattern = /^(?:[A-Za-z0-9+/]{4})*(?:[A-Za-z0-9+/]{3}=|[A-Za-z0-9+/]{2}==)?$/;

/** Decode the wire encoding, then identify the algorithm by its exact length and prefix. */
export function decodePublicKey(
    input: string,
    encoding: PublicKeyEncoding,
): Result<DecodedPublicKey, PublicKeyDecodeReason> {
    let bytes: Uint8Array;
    switch (encoding) {
        case 'base58':
            if (input.length === 0 || input.length > MAX_BASE58_KEY_LENGTH) return Result.err('undecodable');
            try {
                bytes = codec.decode(input, { versions: [NODE_PUBLIC_TOKEN] }).bytes;
            } catch {
                return Result.err('undecodable');
            }
            break;
        case 'base64':
            if ((input.length !== 44 && input.length !== 1752) || !canonicalBase64Pattern.test(input)) {
                return Result.err('undecodable');
            }
            bytes = Buffer.from(input, 'base64');
            if (Buffer.from(bytes).toString('base64') !== input) return Result.err('undecodable');
            break;
        case 'hex':
            if (input.length !== 66 && input.length !== ML_DSA_44_PUBLIC_KEY_BYTES * 2) {
                return Result.err('bad_length');
            }
            if (!/^[0-9A-Fa-f]+$/.test(input)) return Result.err('not_hex');
            bytes = Buffer.from(input, 'hex');
            break;
    }
    if (bytes.length === ML_DSA_44_PUBLIC_KEY_BYTES) return Result.ok({ algorithm: 'ml-dsa-44', bytes });
    if (bytes.length !== 33) return Result.err('undecodable');
    if (bytes[0] === 0xed) return Result.ok({ algorithm: 'ed25519', bytes });
    if (bytes[0] === 0x02 || bytes[0] === 0x03) return Result.ok({ algorithm: 'secp256k1', bytes });
    return Result.err('invalid_key_prefix');
}

/** Encode validated material without changing the full public key. */
export function encodePublicKey(key: DecodedPublicKey, encoding: PublicKeyEncoding): string {
    switch (encoding) {
        case 'base58':
            return codec.encode(key.bytes, { versions: [NODE_PUBLIC_TOKEN], expectedLength: key.bytes.length });
        case 'base64':
            return Buffer.from(key.bytes).toString('base64');
        case 'hex':
            return Buffer.from(key.bytes).toString('hex').toUpperCase();
    }
}
