import { createHash, createPublicKey, verify as verifyNative } from 'node:crypto';
import {
    decodePublicKey,
    parseValidatorMasterPublicKey,
    parseValidatorSigningPublicKey,
    Result,
} from '@vhs-plus/domain';
import { verify } from 'ripple-keypairs';
import { XrplReasonError } from './reason-error.ts';

export type KeyDecodeReason = 'invalid_public_key';

/**
 * Neutral canonicalization failure for hex-encoded XRPL public keys. It carries no manifest or
 * validation framing so that both the manifest decoder and the STValidation verifier can wrap it into
 * their own error contracts without one leaking the other's reasons.
 */
export class XrplKeyDecodeError extends XrplReasonError<KeyDecodeReason> {}

/** Convert validator-list hex public key bytes to a canonical validator master key. */
export function validatorMasterKeyFromHex(hexPublicKey: string) {
    return validatorKeyFromHex(hexPublicKey, parseValidatorMasterPublicKey);
}

/** Convert validator-list hex public key bytes to a canonical validator signing key. */
export function validatorSigningKeyFromHex(hexPublicKey: string) {
    return validatorKeyFromHex(hexPublicKey, parseValidatorSigningPublicKey);
}

/** Canonicalize validator hex public key bytes through a domain parser (master or signing key). */
function validatorKeyFromHex<T>(
    hexPublicKey: string,
    parse: (input: unknown, encoding: 'hex') => Result<T, Error>,
): Result<T, XrplKeyDecodeError> {
    const parsed = parse(hexPublicKey, 'hex');
    if (Result.isError(parsed)) {
        return Result.err(new XrplKeyDecodeError('invalid_public_key', parsed.error.message));
    }
    return Result.ok(parsed.value);
}

/** The protocol purpose selects the signing input, not the caller's knowledge of the key algorithm. */
export type SignaturePurpose = 'message' | 'validation' | 'peer';

/** Malformed remote keys and signatures return false, including errors from cryptography libraries. */
export function verifySafely(
    messageHex: string,
    signatureHex: string,
    publicKeyHex: string,
    purpose: SignaturePurpose = 'message',
): boolean {
    try {
        const decoded = decodePublicKey(publicKeyHex, 'hex');
        if (Result.isError(decoded) || !isHexBytes(messageHex) || !isHexBytes(signatureHex)) return false;
        if (decoded.value.algorithm !== 'ml-dsa-44') {
            return verify(messageHex, signatureHex, publicKeyHex);
        }
        const key = createPublicKey({
            format: 'jwk',
            key: { kty: 'AKP', alg: 'ML-DSA-44', pub: Buffer.from(decoded.value.bytes).toString('base64url') },
        });
        const message = Buffer.from(messageHex, 'hex');
        // rippled verify() signs the full message; STValidation and peer handshakes use verifyDigest().
        // Legacy secp256k1 hashing and Ed25519 message verification stay in ripple-keypairs above.
        const signingInput =
            purpose === 'message' ? message : createHash('sha512').update(message).digest().subarray(0, 32);
        return verifyNative(null, signingInput, key, Buffer.from(signatureHex, 'hex'));
    } catch {
        return false;
    }
}

function isHexBytes(value: string): boolean {
    return value.length % 2 === 0 && /^[0-9a-fA-F]*$/.test(value);
}
