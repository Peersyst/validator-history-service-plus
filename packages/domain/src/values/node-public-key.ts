import { Result, TaggedError } from 'better-result';
import { decodeNodePublic, encodeNodePublic } from 'ripple-address-codec';
import { describeType, type Parsed } from './parse.ts';

/** A canonical base58 XRPL node public key that has passed {@link parseNodePublicKey}. */
export type NodePublicKey = Parsed<string, 'NodePublicKey'>;

export type InvalidNodePublicKeyReason = 'not_string' | 'undecodable';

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

/**
 * Parse a boundary node public key into the canonical base58 form. `/crawl` carries the crawled
 * node's own key as base58 (`pubkey_node`) and its peers' keys as base64 (`overlay.active`). We try
 * base58 first (decode + canonical re-encode), then fall back to base64 bytes. The codec is the
 * source of canonical-key truth. We do not hand-roll base58 rules.
 *
 * This intentionally duplicates the codec mechanics of `ValidatorPublicKey`: both keys share the
 * same base58 token type, but they represent different identities (a peer node vs a validator),
 * so they are kept as separate values and must never be merged into one key type.
 */
export function parseNodePublicKey(input: unknown): Result<NodePublicKey, InvalidNodePublicKeyError> {
    if (typeof input !== 'string') {
        return Result.err(new InvalidNodePublicKeyError({ reason: 'not_string', actualType: describeType(input) }));
    }
    try {
        // Already canonical base58: decode validates the checksum/prefix, re-encode normalizes.
        return Result.ok(encodeNodePublic(decodeNodePublic(input)) as NodePublicKey);
    } catch {
        // Not base58 node public. Fall through to the base64 peer-listing form.
    }
    try {
        return Result.ok(encodeNodePublic(Buffer.from(input, 'base64')) as NodePublicKey);
    } catch {
        return Result.err(new InvalidNodePublicKeyError({ reason: 'undecodable', actualType: describeType(input) }));
    }
}

/** Project a node public key to its primitive persistence representation. */
export function nodePublicKeyToString(key: NodePublicKey): string {
    return key;
}
