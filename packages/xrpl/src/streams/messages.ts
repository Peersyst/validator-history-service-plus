import {
    parseManifestSequence,
    parseValidatorSigningPublicKey,
    Result,
    type ValidatorSigningPublicKey,
} from '@vhs-plus/domain';
import { parseXrplNetworkId } from '../network-id.ts';
import { rippleTimeToDate } from '../time.ts';
import {
    asRecord,
    toNonNegativeSafeIntegerDecimalOrNull,
    toNonNegativeSafeIntegerNumberOrNull,
    toStringOrNull,
} from '../value-parsers.ts';
import type { XrplStreamMessage } from './types.ts';

/** Envelope type for any WebSocket command response, success or error, not a stream message. */
const RESPONSE_MESSAGE_TYPE = 'response';
const VALIDATION_MESSAGE_TYPE = 'validationReceived';
const MANIFEST_MESSAGE_TYPE = 'manifestReceived';
const LEDGER_MESSAGE_TYPE = 'ledgerClosed';
const MAX_UINT32 = 0xffffffff;
const VALIDATION_PUBLIC_KEY_CACHE_CAPACITY = 1024;

/**
 * Outcome of structurally parsing one WebSocket frame. Response frames belong to the pre-subscribe
 * handshake the client owns: it matches the acknowledgement by request id (isSubscribeSuccess), and
 * the ack is consumed before dispatch begins, so the dispatcher discards every response frame
 * wholesale as ignored. Other irrelevant non-stream messages are ignored too, not errors. Malformed
 * stream payloads carry a stable rejection reason so the app can record a diagnostic event.
 */
export type ParseStreamMessageResult =
    | { readonly kind: 'message'; readonly message: XrplStreamMessage }
    | { readonly kind: 'ignored' }
    | { readonly kind: 'rejected'; readonly reason: string; readonly streamType: string | null };

/** A stateful stream parser whose internal resources share the parser instance's lifetime. */
export type StreamMessageParser = (json: unknown) => ParseStreamMessageResult;

/**
 * Read valid network context before the remaining stream payload is parsed. This lets connection
 * admission reject a wrong-network frame even when another field in that same frame is malformed.
 */
export function parseStreamNetworkId(json: unknown): number | null {
    const record = asRecord(json);
    if (
        record === null ||
        (record.type !== VALIDATION_MESSAGE_TYPE &&
            record.type !== MANIFEST_MESSAGE_TYPE &&
            record.type !== LEDGER_MESSAGE_TYPE)
    ) {
        return null;
    }
    const parsed = parseOptionalNetworkId(record);
    return parsed.kind === 'ok' ? parsed.value : null;
}

/** Return a valid contradictory network id, or null when the frame does not establish a mismatch. */
export function streamNetworkMismatchOf(json: unknown, expectedNetworkId: number | null): number | null {
    if (expectedNetworkId === null) return null;
    const actual = parseStreamNetworkId(json);
    return actual !== null && actual !== expectedNetworkId ? actual : null;
}

type ValidatorSigningPublicKeyParser = typeof parseValidatorSigningPublicKey;

function rejected(reason: string, streamType: string | null): ParseStreamMessageResult {
    return { kind: 'rejected', reason, streamType };
}

type ParsedNetworkId = { readonly kind: 'ok'; readonly value: number | null } | { readonly kind: 'rejected' };

function parseOptionalNetworkId(record: Record<string, unknown>): ParsedNetworkId {
    const raw = record.network_id;
    if (raw === undefined) {
        return { kind: 'ok', value: null };
    }
    const networkId = parseXrplNetworkId(raw);
    if (networkId === null) {
        return { kind: 'rejected' };
    }
    return { kind: 'ok', value: networkId };
}

/** Parse unknown stream JSON into a typed message. Wire-type coercions are owned here, not in domain parsers. */
export function parseStreamMessage(json: unknown): ParseStreamMessageResult {
    return parseStreamMessageWith(json, parseValidatorSigningPublicKey);
}

/**
 * Create a stream parser that reuses successful validator signing-key parses across relayed messages.
 * The parser keeps at most 1,024 successful raw key strings and never retains rejected boundary input.
 */
export function createStreamMessageParser(): StreamMessageParser {
    return createStreamMessageParserWithSigningKeyParser(parseValidatorSigningPublicKey);
}

/**
 * Package-internal composition seam for the canonical signing-key parser. It is deliberately absent
 * from the package barrel so application callers receive only the fully composed parser factory.
 */
export function createStreamMessageParserWithSigningKeyParser(
    parseCanonicalSigningKey: ValidatorSigningPublicKeyParser,
): StreamMessageParser {
    const validationPublicKeys = new Map<string, ValidatorSigningPublicKey>();

    function parseValidationPublicKey(input: unknown) {
        if (typeof input !== 'string') {
            return parseCanonicalSigningKey(input);
        }

        const cached = validationPublicKeys.get(input);
        if (cached !== undefined) {
            validationPublicKeys.delete(input);
            validationPublicKeys.set(input, cached);
            return Result.ok(cached);
        }

        const parsed = parseCanonicalSigningKey(input);
        if (Result.isError(parsed)) {
            return parsed;
        }

        validationPublicKeys.set(input, parsed.value);
        if (validationPublicKeys.size > VALIDATION_PUBLIC_KEY_CACHE_CAPACITY) {
            const oldest = validationPublicKeys.keys().next();
            if (!oldest.done) {
                validationPublicKeys.delete(oldest.value);
            }
        }
        return parsed;
    }

    return (json) => parseStreamMessageWith(json, parseValidationPublicKey);
}

function parseStreamMessageWith(
    json: unknown,
    parseValidationPublicKey: ValidatorSigningPublicKeyParser,
): ParseStreamMessageResult {
    const record = asRecord(json);
    if (record === null) {
        return rejected('not_an_object', null);
    }
    if (typeof record.type !== 'string') {
        return rejected('missing_type', null);
    }
    switch (record.type) {
        case RESPONSE_MESSAGE_TYPE:
            return { kind: 'ignored' };
        case VALIDATION_MESSAGE_TYPE:
            return parseValidationMessage(record, parseValidationPublicKey);
        case MANIFEST_MESSAGE_TYPE:
            return parseManifestMessage(record);
        case LEDGER_MESSAGE_TYPE:
            return parseLedgerMessage(record);
        default:
            return { kind: 'ignored' };
    }
}

function parseValidationMessage(
    record: Record<string, unknown>,
    parseValidationPublicKey: ValidatorSigningPublicKeyParser,
): ParseStreamMessageResult {
    const networkId = parseOptionalNetworkId(record);
    if (networkId.kind === 'rejected') {
        return rejected('invalid_network_id', VALIDATION_MESSAGE_TYPE);
    }

    const validationPublicKey = parseValidationPublicKey(record.validation_public_key);
    if (Result.isError(validationPublicKey)) {
        return rejected('invalid_validation_public_key', VALIDATION_MESSAGE_TYPE);
    }

    // The validations stream delivers ledger_index as canonical decimal text, unlike the ledger stream.
    const ledgerIndex = toNonNegativeSafeIntegerDecimalOrNull(record.ledger_index);
    if (ledgerIndex === null || ledgerIndex > MAX_UINT32) {
        return rejected('invalid_ledger_index', VALIDATION_MESSAGE_TYPE);
    }

    const ledgerHash = toStringOrNull(record.ledger_hash);
    if (ledgerHash === null) {
        return rejected('missing_ledger_hash', VALIDATION_MESSAGE_TYPE);
    }
    if (typeof record.full !== 'boolean') {
        return rejected('invalid_full', VALIDATION_MESSAGE_TYPE);
    }

    return {
        kind: 'message',
        message: {
            type: 'validation',
            raw: {
                validationPublicKey: validationPublicKey.value,
                masterKey: toStringOrNull(record.master_key),
                ledgerIndex,
                ledgerHash,
                full: record.full,
                manifest: toStringOrNull(record.manifest),
                // The serialized signed STValidation blob. Honest rippled always includes it on the
                // validations stream. The fact converter verifies it before trusting the message.
                data: toStringOrNull(record.data),
                networkId: networkId.value,
            },
        },
    };
}

function parseLedgerMessage(record: Record<string, unknown>): ParseStreamMessageResult {
    const networkId = parseOptionalNetworkId(record);
    if (networkId.kind === 'rejected') {
        return rejected('invalid_network_id', LEDGER_MESSAGE_TYPE);
    }

    const ledgerIndex = toNonNegativeSafeIntegerNumberOrNull(record.ledger_index);
    if (ledgerIndex === null || ledgerIndex > MAX_UINT32) {
        return rejected('invalid_ledger_index', LEDGER_MESSAGE_TYPE);
    }
    const ledgerHash = toStringOrNull(record.ledger_hash);
    if (ledgerHash === null) {
        return rejected('missing_ledger_hash', LEDGER_MESSAGE_TYPE);
    }
    const ledgerTime = toNonNegativeSafeIntegerNumberOrNull(record.ledger_time);
    if (ledgerTime === null || ledgerTime > MAX_UINT32 || !Number.isFinite(rippleTimeToDate(ledgerTime).getTime())) {
        return rejected('invalid_ledger_time', LEDGER_MESSAGE_TYPE);
    }
    const txnCount = toNonNegativeSafeIntegerNumberOrNull(record.txn_count);
    if (txnCount === null || txnCount > MAX_UINT32) {
        return rejected('invalid_txn_count', LEDGER_MESSAGE_TYPE);
    }

    return {
        kind: 'message',
        message: {
            type: 'ledger',
            raw: {
                ledgerIndex,
                ledgerHash,
                ledgerTime,
                txnCount,
                networkId: networkId.value,
            },
        },
    };
}

function parseManifestMessage(record: Record<string, unknown>): ParseStreamMessageResult {
    const networkId = parseOptionalNetworkId(record);
    if (networkId.kind === 'rejected') {
        return rejected('invalid_network_id', MANIFEST_MESSAGE_TYPE);
    }

    if (record.manifest !== undefined) {
        const manifest = toStringOrNull(record.manifest);
        if (manifest === null || manifest.trim().length === 0) {
            return rejected('invalid_manifest', MANIFEST_MESSAGE_TYPE);
        }
        const claimedSeq = parseManifestSequence(record.seq);
        return {
            kind: 'message',
            message: {
                type: 'manifest',
                raw: {
                    kind: 'blob',
                    manifest,
                    masterKey: toStringOrNull(record.master_key),
                    seq: Result.isError(claimedSeq) ? null : claimedSeq.value,
                    signingKey: toStringOrNull(record.signing_key),
                    domain: toStringOrNull(record.domain),
                    networkId: networkId.value,
                },
            },
        };
    }

    const masterKey = toStringOrNull(record.master_key);
    if (masterKey === null) {
        return rejected('missing_master_key', MANIFEST_MESSAGE_TYPE);
    }
    const seq = parseManifestSequence(record.seq);
    if (Result.isError(seq)) {
        return rejected('invalid_seq', MANIFEST_MESSAGE_TYPE);
    }
    const signingKey = optionalStringField(record, 'signing_key');
    if (signingKey.kind === 'rejected' || (seq.value === MAX_UINT32 && signingKey.value !== null)) {
        return rejected('invalid_signing_key', MANIFEST_MESSAGE_TYPE);
    }
    const domain = optionalStringField(record, 'domain');
    if (domain.kind === 'rejected') {
        return rejected('invalid_domain', MANIFEST_MESSAGE_TYPE);
    }

    return {
        kind: 'message',
        message: {
            type: 'manifest',
            raw: {
                kind: 'fields',
                masterKey,
                seq: seq.value,
                signingKey: signingKey.value,
                domain: domain.value,
                manifest: null,
                networkId: networkId.value,
            },
        },
    };
}

function optionalStringField(
    record: Record<string, unknown>,
    key: string,
): { readonly kind: 'ok'; readonly value: string | null } | { readonly kind: 'rejected' } {
    if (record[key] === undefined) {
        return { kind: 'ok', value: null };
    }
    return typeof record[key] === 'string' ? { kind: 'ok', value: record[key] } : { kind: 'rejected' };
}
