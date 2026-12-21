import { Result, TaggedError } from 'better-result';
import { describeType, type Parsed } from './parse.ts';
import { decodePublicKey, encodePublicKey } from './public-key.ts';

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
        super({ message: 'Publisher public key must be supported uppercase hexadecimal public key bytes', ...args });
        this.name = 'InvalidPublisherPublicKeyError';
    }
}

/** Parse and normalize a durable publisher master identity key carried by validator-list JSON. */
export function parsePublisherMasterPublicKey(
    input: unknown,
): Result<PublisherMasterPublicKey, InvalidPublisherPublicKeyError> {
    return Result.map(parseCanonicalPublisherPublicKey(input), (key) => key as PublisherMasterPublicKey);
}

/** Parse and normalize a publisher manifest signing key carried by validator-list JSON. */
export function parsePublisherSigningPublicKey(
    input: unknown,
): Result<PublisherSigningPublicKey, InvalidPublisherPublicKeyError> {
    return Result.map(parseCanonicalPublisherPublicKey(input), (key) => key as PublisherSigningPublicKey);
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
    const decoded = decodePublicKey(input, 'hex');
    if (Result.isError(decoded)) {
        return Result.err(
            new InvalidPublisherPublicKeyError({
                reason: decoded.error === 'undecodable' ? 'not_hex' : decoded.error,
                actualType: describeType(input),
            }),
        );
    }
    return Result.ok(encodePublicKey(decoded.value, 'hex'));
}
