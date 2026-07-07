import { Result, TaggedError } from 'better-result';
import { decodeNodePublic, encodeNodePublic } from 'ripple-address-codec';
import { describeType, type Parsed } from './parse.ts';
import { isValidPublicKeyPrefix } from './public-key-bytes.ts';

/** A canonical base58 XRPL validator master public key. This is the durable validator identity. */
export type ValidatorMasterPublicKey = Parsed<string, 'ValidatorMasterPublicKey'>;

/** A canonical base58 XRPL validator signing public key. This is resolution evidence, not identity. */
export type ValidatorSigningPublicKey = Parsed<string, 'ValidatorSigningPublicKey'>;

export type InvalidValidatorPublicKeyReason = 'not_string' | 'undecodable' | 'invalid_key_prefix';

const InvalidValidatorPublicKeyErrorBase = TaggedError('InvalidValidatorPublicKey')<{
    message: string;
    reason: InvalidValidatorPublicKeyReason;
    actualType: string;
}>();

/** Tagged error describing why a value is not a validator master or signing public key. */
export class InvalidValidatorPublicKeyError extends InvalidValidatorPublicKeyErrorBase {
    constructor(args: { reason: InvalidValidatorPublicKeyReason; actualType: string }) {
        super({ message: 'Validator public key must be canonical base58 validator public bytes', ...args });
        this.name = 'InvalidValidatorPublicKeyError';
    }
}

/** Parse a durable validator master key. Only this type may anchor validator rows. */
export function parseValidatorMasterPublicKey(
    input: unknown,
): Result<ValidatorMasterPublicKey, InvalidValidatorPublicKeyError> {
    const canonical = parseCanonicalNodePublic(input);
    if (Result.isError(canonical)) {
        return Result.err(canonical.error);
    }
    return Result.ok(canonical.value as ValidatorMasterPublicKey);
}

/** Parse a validator signing key. Signing keys must be resolved through manifests before persistence. */
export function parseValidatorSigningPublicKey(
    input: unknown,
): Result<ValidatorSigningPublicKey, InvalidValidatorPublicKeyError> {
    const canonical = parseCanonicalNodePublic(input);
    if (Result.isError(canonical)) {
        return Result.err(canonical.error);
    }
    return Result.ok(canonical.value as ValidatorSigningPublicKey);
}

/** Project a validator master key to its primitive persistence representation. */
export function validatorMasterPublicKeyToString(key: ValidatorMasterPublicKey): string {
    return key;
}

/** Project a validator signing key to its primitive persistence representation. */
export function validatorSigningPublicKeyToString(key: ValidatorSigningPublicKey): string {
    return key;
}

function parseCanonicalNodePublic(input: unknown): Result<string, InvalidValidatorPublicKeyError> {
    // XRPL streams carry validator master and signing keys as base58 with the node-public token type.
    // Captured stream payloads show no base64 form, so there is no base64 fallback.
    if (typeof input !== 'string') {
        return Result.err(
            new InvalidValidatorPublicKeyError({ reason: 'not_string', actualType: describeType(input) }),
        );
    }
    try {
        // Decode validates the checksum/token, re-encode normalizes. The codec does not check the
        // key algorithm, so the ed25519/secp256k1 prefix byte is validated here.
        const decoded = decodeNodePublic(input);
        if (!isValidPublicKeyPrefix(decoded[0])) {
            return Result.err(
                new InvalidValidatorPublicKeyError({ reason: 'invalid_key_prefix', actualType: describeType(input) }),
            );
        }
        return Result.ok(encodeNodePublic(decoded));
    } catch {
        return Result.err(
            new InvalidValidatorPublicKeyError({ reason: 'undecodable', actualType: describeType(input) }),
        );
    }
}
