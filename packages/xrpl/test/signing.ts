import { createHash, generateKeyPairSync, sign as signNative } from 'node:crypto';
import type { PublicKeyAlgorithm } from '@vhs-plus/domain';
import { codec } from 'ripple-address-codec';
import { deriveKeypair, generateSeed, sign } from 'ripple-keypairs';

export interface SigningKey {
    readonly hex: string;
    readonly base58: string;
    readonly sign: (messageHex: string, digest?: boolean) => string;
}

/** Generate test keys and signatures without saved fixtures. */
export function createSigningKey(algorithm: PublicKeyAlgorithm): SigningKey {
    if (algorithm === 'ml-dsa-44') {
        const pair = generateKeyPairSync('ml-dsa-44');
        const publicJwk = pair.publicKey.export({ format: 'jwk' });
        if (typeof publicJwk.pub !== 'string') throw new Error('ML-DSA key has no public bytes');
        const bytes = Buffer.from(publicJwk.pub, 'base64url');
        return {
            hex: bytes.toString('hex').toUpperCase(),
            base58: codec.encode(bytes, { versions: [0x1c], expectedLength: bytes.length }),
            sign: (messageHex, digest = false) => {
                const message = Buffer.from(messageHex, 'hex');
                const input = digest ? createHash('sha512').update(message).digest().subarray(0, 32) : message;
                return signNative(null, input, pair.privateKey).toString('hex').toUpperCase();
            },
        };
    }
    const pair = deriveKeypair(generateSeed({ algorithm: algorithm === 'secp256k1' ? 'ecdsa-secp256k1' : algorithm }));
    const bytes = Buffer.from(pair.publicKey, 'hex');
    return {
        hex: pair.publicKey,
        base58: codec.encode(bytes, { versions: [0x1c], expectedLength: bytes.length }),
        sign: (messageHex) => sign(messageHex, pair.privateKey),
    };
}
