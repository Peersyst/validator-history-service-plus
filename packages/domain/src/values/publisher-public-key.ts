import { Result, TaggedError } from 'better-result';
import { describeType, type Parsed } from './parse.ts';
import { isValidPublicKeyPrefix } from './public-key-bytes.ts';

/** Canonical uppercase hexadecimal XRPL validator-list publisher master public key bytes. */
export type PublisherMasterPublicKey = Parsed<string, 'PublisherMasterPublicKey'>;

/** Canonical uppercase hexadecimal XRPL validator-list publisher signing public key bytes. */
export type PublisherSigningPublicKey = Parsed<string, 'PublisherSigningPublicKey'>;

export type InvalidPublisherPublicKeyReason = 'not_string' | 'bad_length' | 'not_hex' | 'invalid_key_prefix';

const InvalidPublisherPublicKeyErrorBase = TaggedError('InvalidPublisherPublicKey')<{
    message: string;
    reason: InvalidPublisherPublicKeyReason;
    actualType: string;
}>();

export class InvalidPublisherPublicKeyError extends InvalidPublisherPublicKeyErrorBase {
    constructor(args: { reason: InvalidPublisherPublicKeyReason; actualType: string }) {
        super({ message: 'Publisher public key must be 33-byte uppercase hexadecimal public key bytes', ...args });
        this.name = 'InvalidPublisherPublicKeyError';
    }
}

/** Parse and normalize a durable publisher master identity key carried by validator-list JSON. */
export function parsePublisherMasterPublicKey(
    input: unknown,
): Result<PublisherMasterPublicKey, InvalidPublisherPublicKeyError> {
    const parsed = parseCanonicalPublisherPublicKey(input);
    if (Result.isError(parsed)) {
        return Result.err(parsed.error);
    }
    return Result.ok(parsed.value as PublisherMasterPublicKey);
}

/** Parse and normalize a publisher manifest signing key carried by validator-list JSON. */
export function parsePublisherSigningPublicKey(
    input: unknown,
): Result<PublisherSigningPublicKey, InvalidPublisherPublicKeyError> {
    const parsed = parseCanonicalPublisherPublicKey(input);
    if (Result.isError(parsed)) {
        return Result.err(parsed.error);
    }
    return Result.ok(parsed.value as PublisherSigningPublicKey);
}

export function publisherMasterPublicKeyToString(publicKey: PublisherMasterPublicKey): string {
    return publicKey;
}

export function publisherSigningPublicKeyToString(publicKey: PublisherSigningPublicKey): string {
    return publicKey;
}

function parseCanonicalPublisherPublicKey(input: unknown): Result<string, InvalidPublisherPublicKeyError> {
    if (typeof input !== 'string') {
        return Result.err(
            new InvalidPublisherPublicKeyError({ reason: 'not_string', actualType: describeType(input) }),
        );
    }
    const normalized = input.toUpperCase();
    if (normalized.length !== 66) {
        return Result.err(
            new InvalidPublisherPublicKeyError({ reason: 'bad_length', actualType: describeType(input) }),
        );
    }
    if (!/^[0-9A-F]{66}$/.test(normalized)) {
        return Result.err(new InvalidPublisherPublicKeyError({ reason: 'not_hex', actualType: describeType(input) }));
    }
    if (!isValidPublicKeyPrefix(Number.parseInt(normalized.slice(0, 2), 16))) {
        return Result.err(
            new InvalidPublisherPublicKeyError({ reason: 'invalid_key_prefix', actualType: describeType(input) }),
        );
    }
    return Result.ok(normalized);
}
