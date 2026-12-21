import { Result, TaggedError } from 'better-result';
import { describeType, type Parsed } from './parse.ts';
import { decodePublicKey, encodePublicKey } from './public-key.ts';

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
    encoding: 'base58' | 'hex' = 'base58',
): Result<ValidatorMasterPublicKey, InvalidValidatorPublicKeyError> {
    return Result.map(parseCanonicalValidatorPublicKey(input, encoding), (key) => key as ValidatorMasterPublicKey);
}

/** Parse a validator signing key. Signing keys must be resolved through manifests before persistence. */
export function parseValidatorSigningPublicKey(
    input: unknown,
    encoding: 'base58' | 'hex' = 'base58',
): Result<ValidatorSigningPublicKey, InvalidValidatorPublicKeyError> {
    return Result.map(parseCanonicalValidatorPublicKey(input, encoding), (key) => key as ValidatorSigningPublicKey);
}

/** Project a validator master key to its primitive persistence representation. */
export function validatorMasterPublicKeyToString(key: ValidatorMasterPublicKey): string {
    return key;
}

/** Project a validator signing key to its primitive persistence representation. */
export function validatorSigningPublicKeyToString(key: ValidatorSigningPublicKey): string {
    return key;
}

function parseCanonicalValidatorPublicKey(
    input: unknown,
    encoding: 'base58' | 'hex',
): Result<string, InvalidValidatorPublicKeyError> {
    // Streams use base58; manifests, UNL and NegativeUNL use hex. Neither uses crawl's base64 key form.
    if (typeof input !== 'string') {
        return Result.err(
            new InvalidValidatorPublicKeyError({ reason: 'not_string', actualType: describeType(input) }),
        );
    }
    const decoded = decodePublicKey(input, encoding);
    if (Result.isError(decoded)) {
        return Result.err(
            new InvalidValidatorPublicKeyError({
                reason: decoded.error === 'invalid_key_prefix' ? decoded.error : 'undecodable',
                actualType: describeType(input),
            }),
        );
    }
    return Result.ok(encodePublicKey(decoded.value, 'base58'));
}
