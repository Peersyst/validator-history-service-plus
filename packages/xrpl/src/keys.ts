import { parseValidatorMasterPublicKey, parseValidatorSigningPublicKey, Result } from '@vhs-plus/domain';
import { encodeNodePublic } from 'ripple-address-codec';
import { verify } from 'ripple-keypairs';

const VALIDATOR_PUBLIC_KEY_HEX_BYTES = 33;
const VALIDATOR_PUBLIC_KEY_HEX_LENGTH = VALIDATOR_PUBLIC_KEY_HEX_BYTES * 2;

export type KeyDecodeReason = 'invalid_public_key';

/**
 * Neutral canonicalization failure for hex-encoded XRPL public keys. It carries no manifest or
 * validation framing so that both the manifest decoder and the STValidation verifier can wrap it into
 * their own error contracts without one leaking the other's reasons.
 */
export class XrplKeyDecodeError extends Error {
    readonly reason: KeyDecodeReason;

    constructor(reason: KeyDecodeReason, message: string) {
        super(message);
        this.name = 'XrplKeyDecodeError';
        this.reason = reason;
    }
}

/** Convert validator-list hex public key bytes to a canonical validator master key. */
export function validatorMasterKeyFromHex(hexPublicKey: string) {
    const bytes = validatorPublicKeyBytesFromHex(hexPublicKey);
    if (Result.isError(bytes)) {
        return Result.err(bytes.error);
    }
    try {
        const base58 = encodeNodePublic(bytes.value);
        const parsed = parseValidatorMasterPublicKey(base58);
        if (Result.isError(parsed)) {
            return Result.err(new XrplKeyDecodeError('invalid_public_key', parsed.error.message));
        }
        return Result.ok(parsed.value);
    } catch (cause: unknown) {
        return Result.err(new XrplKeyDecodeError('invalid_public_key', String(cause)));
    }
}

/** Convert validator-list hex public key bytes to a canonical validator signing key. */
export function validatorSigningKeyFromHex(hexPublicKey: string) {
    const bytes = validatorPublicKeyBytesFromHex(hexPublicKey);
    if (Result.isError(bytes)) {
        return Result.err(bytes.error);
    }
    try {
        const base58 = encodeNodePublic(bytes.value);
        const parsed = parseValidatorSigningPublicKey(base58);
        if (Result.isError(parsed)) {
            return Result.err(new XrplKeyDecodeError('invalid_public_key', parsed.error.message));
        }
        return Result.ok(parsed.value);
    } catch (cause: unknown) {
        return Result.err(new XrplKeyDecodeError('invalid_public_key', String(cause)));
    }
}

function validatorPublicKeyBytesFromHex(hexPublicKey: string): Result<Buffer, XrplKeyDecodeError> {
    if (!new RegExp(`^[0-9A-Fa-f]{${VALIDATOR_PUBLIC_KEY_HEX_LENGTH}}$`).test(hexPublicKey)) {
        return Result.err(
            new XrplKeyDecodeError('invalid_public_key', 'validator public key must be exactly 66 hex characters'),
        );
    }
    return Result.ok(Buffer.from(hexPublicKey, 'hex'));
}

/** `ripple-keypairs.verify` throws on malformed signatures or keys; remote data must map to false. */
export function verifySafely(messageHex: string, signatureHex: string, publicKeyHex: string): boolean {
    try {
        return verify(messageHex, signatureHex, publicKeyHex);
    } catch {
        return false;
    }
}
