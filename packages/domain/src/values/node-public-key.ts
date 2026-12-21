import { Result, TaggedError } from 'better-result';
import { describeType, type Parsed } from './parse.ts';
import { decodePublicKey, encodePublicKey } from './public-key.ts';

/** A canonical base58 XRPL node public key that has passed {@link parseNodePublicKey}. */
export type NodePublicKey = Parsed<string, 'NodePublicKey'>;

export type InvalidNodePublicKeyReason = 'not_string' | 'undecodable' | 'invalid_key_prefix';

const InvalidNodePublicKeyErrorBase = TaggedError('InvalidNodePublicKey')<{
    message: string;
    reason: InvalidNodePublicKeyReason;
    actualType: string;
}>();

/** Tagged error describing why a value is not a node public key (the `err` variant of {@link parseNodePublicKey}). */
export class InvalidNodePublicKeyError extends InvalidNodePublicKeyErrorBase {
    constructor(args: { reason: InvalidNodePublicKeyReason; actualType: string }) {
        super({ message: 'Node public key must be canonical base58 or base64-encoded node public bytes', ...args });
        this.name = 'InvalidNodePublicKeyError';
    }
}

/** `/crawl` carries the server key as base58 and peer keys as base64. Both identify the same node. */
export function parseNodePublicKey(input: unknown): Result<NodePublicKey, InvalidNodePublicKeyError> {
    if (typeof input !== 'string') {
        return Result.err(new InvalidNodePublicKeyError({ reason: 'not_string', actualType: describeType(input) }));
    }
    let decoded = decodePublicKey(input, 'base58');
    if (Result.isError(decoded) && decoded.error === 'undecodable') {
        decoded = decodePublicKey(input, 'base64');
    }
    if (Result.isError(decoded)) {
        return Result.err(
            new InvalidNodePublicKeyError({
                reason: decoded.error === 'invalid_key_prefix' ? decoded.error : 'undecodable',
                actualType: describeType(input),
            }),
        );
    }
    return Result.ok(encodePublicKey(decoded.value, 'base58') as NodePublicKey);
}

/** Decode a validated node identity for peer-protocol signature verification. */
export function nodePublicKeyToBytes(key: NodePublicKey): Uint8Array {
    const decoded = decodePublicKey(key, 'base58');
    if (Result.isError(decoded)) throw new Error(`Invalid branded node public key: ${decoded.error}`);
    return decoded.value.bytes;
}

/** Project a node public key to its primitive persistence representation. */
export function nodePublicKeyToString(key: NodePublicKey): string {
    return key;
}
