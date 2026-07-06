import { parseValidatorSigningPublicKey, Result } from '@vhs-plus/domain';
import { asRecord, toNumberOrNull, toStringOrNull, toUintOrNull } from '../value-parsers.ts';
import type { XrplStreamMessage } from './types.ts';

/** Envelope type for any WebSocket command response, success or error, not a stream message. */
const RESPONSE_MESSAGE_TYPE = 'response';
const VALIDATION_MESSAGE_TYPE = 'validationReceived';
const MANIFEST_MESSAGE_TYPE = 'manifestReceived';
const LEDGER_MESSAGE_TYPE = 'ledgerClosed';

/**
 * Outcome of structurally parsing one WebSocket frame. Subscribe acknowledgements are transport
 * concerns and never reach the fact dispatcher. Irrelevant non-stream messages are ignored, not
 * errors. Malformed stream payloads carry a stable rejection reason so the app can record a
 * diagnostic event.
 */
export type ParseStreamMessageResult =
    | { readonly kind: 'message'; readonly message: XrplStreamMessage }
    | { readonly kind: 'subscribe-success' }
    | { readonly kind: 'ignored' }
    | { readonly kind: 'rejected'; readonly reason: string; readonly streamType?: string | null };

function rejected(reason: string, streamType: string | null): ParseStreamMessageResult {
    return { kind: 'rejected', reason, streamType };
}

type ParsedNetworkId = { readonly kind: 'ok'; readonly value: number | null } | { readonly kind: 'rejected' };

function parseOptionalNetworkId(record: Record<string, unknown>): ParsedNetworkId {
    const raw = record.network_id;
    if (raw === undefined || raw === null) {
        return { kind: 'ok', value: null };
    }
    const networkId = toNumberOrNull(raw);
    if (networkId === null || !Number.isInteger(networkId) || networkId < 0) {
        return { kind: 'rejected' };
    }
    return { kind: 'ok', value: networkId };
}

/** Parse unknown stream JSON into a typed message. Wire-type coercions are owned here, not in domain parsers. */
export function parseStreamMessage(json: unknown): ParseStreamMessageResult {
    const record = asRecord(json);
    if (record === null) {
        return rejected('not_an_object', null);
    }
    if (typeof record.type !== 'string') {
        return rejected('missing_type', null);
    }
    switch (record.type) {
        case RESPONSE_MESSAGE_TYPE:
            return record.status === 'success' ? { kind: 'subscribe-success' } : { kind: 'ignored' };
        case VALIDATION_MESSAGE_TYPE:
            return parseValidationMessage(record);
        case MANIFEST_MESSAGE_TYPE:
            return parseManifestMessage(record);
        case LEDGER_MESSAGE_TYPE:
            return parseLedgerMessage(record);
        default:
            return { kind: 'ignored' };
    }
}

function parseValidationMessage(record: Record<string, unknown>): ParseStreamMessageResult {
    const networkId = parseOptionalNetworkId(record);
    if (networkId.kind === 'rejected') {
        return rejected('invalid_network_id', VALIDATION_MESSAGE_TYPE);
    }

    const validationPublicKey = parseValidatorSigningPublicKey(record.validation_public_key);
    if (Result.isError(validationPublicKey)) {
        return rejected('invalid_validation_public_key', VALIDATION_MESSAGE_TYPE);
    }

    // The validations stream delivers ledger_index as a decimal string, unlike the ledger stream.
    // A ledger index must be a non-negative safe integer: fractional, negative, or unsafe values are
    // rejected here so downstream null handling never trusts a truncated or imprecise index.
    const ledgerIndex = toUintOrNull(record.ledger_index);
    if (ledgerIndex === null) {
        return rejected('invalid_ledger_index', VALIDATION_MESSAGE_TYPE);
    }

    const ledgerHash = toStringOrNull(record.ledger_hash);
    if (ledgerHash === null) {
        return rejected('missing_ledger_hash', VALIDATION_MESSAGE_TYPE);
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
                full: record.full === true,
                signingTime: toNumberOrNull(record.signing_time),
                serverVersion: toStringOrNull(record.server_version),
                amendments: toStringArrayOrNull(record.amendments),
                flags: toNumberOrNull(record.flags),
                baseFee: toNumberOrNull(record.base_fee),
                reserveBase: toNumberOrNull(record.reserve_base),
                reserveInc: toNumberOrNull(record.reserve_inc),
                cookie: toStringOrNull(record.cookie),
                manifest: toStringOrNull(record.manifest),
                // The serialized signed STValidation blob. Honest rippled always includes it on the
                // validations stream; the fact converter verifies it before trusting the message.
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

    const ledgerIndex = toUintOrNull(record.ledger_index);
    if (ledgerIndex === null) {
        return rejected('invalid_ledger_index', LEDGER_MESSAGE_TYPE);
    }
    const ledgerHash = toStringOrNull(record.ledger_hash);
    if (ledgerHash === null) {
        return rejected('missing_ledger_hash', LEDGER_MESSAGE_TYPE);
    }
    const ledgerTime = toNumberOrNull(record.ledger_time);
    if (ledgerTime === null) {
        return rejected('invalid_ledger_time', LEDGER_MESSAGE_TYPE);
    }
    const txnCount = toNumberOrNull(record.txn_count);
    if (txnCount === null) {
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
                feeBase: toNumberOrNull(record.fee_base),
                reserveBase: toNumberOrNull(record.reserve_base),
                reserveInc: toNumberOrNull(record.reserve_inc),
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

    const masterKey = toStringOrNull(record.master_key);
    if (masterKey === null) {
        return rejected('missing_master_key', MANIFEST_MESSAGE_TYPE);
    }
    // A manifest sequence is a non-negative safe integer: reject fractional, negative, or unsafe
    // values here rather than passing an imprecise seq to the manifest fact converter.
    const seq = toUintOrNull(record.seq);
    if (seq === null) {
        return rejected('invalid_seq', MANIFEST_MESSAGE_TYPE);
    }

    return {
        kind: 'message',
        message: {
            type: 'manifest',
            raw: {
                masterKey,
                seq,
                signingKey: toStringOrNull(record.signing_key),
                domain: toStringOrNull(record.domain),
                manifest: toStringOrNull(record.manifest),
                networkId: networkId.value,
            },
        },
    };
}

function toStringArrayOrNull(value: unknown): readonly string[] | null {
    if (!Array.isArray(value)) {
        return null;
    }
    const strings = value.filter((entry): entry is string => typeof entry === 'string');
    return strings.length === value.length ? strings : null;
}
