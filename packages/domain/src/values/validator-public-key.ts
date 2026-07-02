import { Result, TaggedError } from 'better-result';
import { decodeNodePublic, encodeNodePublic } from 'ripple-address-codec';
import { describeType, type Parsed } from './parse.ts';

/** A canonical base58 XRPL validator public key that has passed {@link parseValidatorPublicKey}. */
export type ValidatorPublicKey = Parsed<string, 'ValidatorPublicKey'>;

export type InvalidValidatorPublicKeyReason = 'not_string' | 'undecodable';

const InvalidValidatorPublicKeyErrorBase = TaggedError('InvalidValidatorPublicKey')<{
    message: string;
    reason: InvalidValidatorPublicKeyReason;
    actualType: string;
}>();

/** Tagged error describing why a value is not a validator public key (the `err` variant of {@link parseValidatorPublicKey}). */
export class InvalidValidatorPublicKeyError extends InvalidValidatorPublicKeyErrorBase {
    constructor(args: { reason: InvalidValidatorPublicKeyReason; actualType: string }) {
        super({ message: 'Validator public key must be canonical base58 validator public bytes', ...args });
        this.name = 'InvalidValidatorPublicKeyError';
    }
}

/**
 * Parse a boundary validator public key into the canonical base58 form. XRPL streams carry
 * validator master and signing keys as base58 with the node-public token type, so the codec
 * decode + re-encode is the source of canonical-key truth. Captured stream payloads show no
 * base64 form, so there is no base64 fallback.
 *
 * This intentionally duplicates the codec mechanics of `NodePublicKey`: both keys share the same
 * base58 token type, but they represent different identities (a validator vs a peer node), so
 * they are kept as separate values and must never be merged into one key type.
 */
export function parseValidatorPublicKey(input: unknown): Result<ValidatorPublicKey, InvalidValidatorPublicKeyError> {
    if (typeof input !== 'string') {
        return Result.err(
            new InvalidValidatorPublicKeyError({ reason: 'not_string', actualType: describeType(input) }),
        );
    }
    try {
        // Decode validates the checksum/prefix, re-encode normalizes.
        return Result.ok(encodeNodePublic(decodeNodePublic(input)) as ValidatorPublicKey);
    } catch {
        return Result.err(
            new InvalidValidatorPublicKeyError({ reason: 'undecodable', actualType: describeType(input) }),
        );
    }
}

/** Project a validator public key to its primitive persistence representation. */
export function validatorPublicKeyToString(key: ValidatorPublicKey): string {
    return key;
}
