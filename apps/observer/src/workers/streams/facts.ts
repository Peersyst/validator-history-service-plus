import {
    parseLedgerHash,
    parseLedgerIndex,
    parseValidatorPublicKey,
    Result,
    type ValidatorPublicKey,
} from '@vhs-plus/domain';
import { makeStreamMessageRejectedEvent, type Fact } from '@vhs-plus/facts';
import {
    normalizeStreamManifest,
    rippleTimeToDate,
    type RawLedgerClosedMessage,
    type RawManifestMessage,
    type RawValidationMessage,
    type XrplStreamMessage,
} from '@vhs-plus/xrpl';
import type { Logger } from '../../runtime/logger.ts';
import type { ValidationDeduper } from './deduper.ts';

const VALIDATION_RECEIVED_STREAM_TYPE = 'validationReceived';
const LEDGER_CLOSED_STREAM_TYPE = 'ledgerClosed';
const MANIFEST_RECEIVED_STREAM_TYPE = 'manifestReceived';

/**
 * Convert one parsed stream message into writer facts. Rejections produce a log plus one
 * `collector_event` fact with a stable reason. This converter emits validation, ledger,
 * manifest, and collector_event facts, and ignores validator status, amendment votes, and
 * ledger fee/reserve fields.
 */
export function streamMessageToFacts(args: {
    readonly message: XrplStreamMessage;
    readonly arrivalTime: Date;
    readonly deduper: ValidationDeduper;
    readonly logger: Logger;
    readonly expectedNetworkId?: number | null;
    readonly latestLedgerIndex?: number | null;
    readonly validationMaxLedgerLag?: number | null;
}): readonly Fact[] {
    switch (args.message.type) {
        case 'validation':
            return validationToFacts(args.message.raw, args);
        case 'ledger':
            return ledgerToFacts(args.message.raw, args);
        case 'manifest':
            return manifestToFacts(args.message.raw, args);
    }
}

interface ConvertContext {
    readonly arrivalTime: Date;
    readonly deduper: ValidationDeduper;
    readonly logger: Logger;
    readonly expectedNetworkId?: number | null;
    readonly latestLedgerIndex?: number | null;
    readonly validationMaxLedgerLag?: number | null;
}

function validationToFacts(raw: RawValidationMessage, ctx: ConvertContext): readonly Fact[] {
    if (networkMismatched(raw.networkId, ctx.expectedNetworkId)) {
        return [reject(ctx, VALIDATION_RECEIVED_STREAM_TYPE, 'network_id_mismatch')];
    }
    const ledgerIndex = parseLedgerIndex(raw.ledgerIndex);
    if (Result.isError(ledgerIndex)) {
        return [reject(ctx, VALIDATION_RECEIVED_STREAM_TYPE, 'invalid_ledger_index')];
    }
    if (isStaleValidationLedger(ledgerIndex.value, ctx.latestLedgerIndex, ctx.validationMaxLedgerLag)) {
        ctx.logger.debug(
            {
                module: 'streams',
                data: {
                    streamType: VALIDATION_RECEIVED_STREAM_TYPE,
                    reason: 'stale_validation_ledger',
                    ledgerIndex: ledgerIndex.value,
                    latestLedgerIndex: ctx.latestLedgerIndex,
                },
            },
            'stream validation ignored',
        );
        return [];
    }
    // Durable attribution requires the stream master key. Without a valid one the fact is rejected
    // rather than stored under a signing key.
    if (raw.masterKey === null) {
        return [reject(ctx, VALIDATION_RECEIVED_STREAM_TYPE, 'missing_master_key')];
    }
    const masterKey = parseValidatorPublicKey(raw.masterKey);
    if (Result.isError(masterKey)) {
        return [reject(ctx, VALIDATION_RECEIVED_STREAM_TYPE, 'invalid_master_key')];
    }
    const ledgerHash = parseLedgerHash(raw.ledgerHash.toUpperCase());
    if (Result.isError(ledgerHash)) {
        return [reject(ctx, VALIDATION_RECEIVED_STREAM_TYPE, 'invalid_ledger_hash')];
    }

    const status = raw.full ? 'full' : 'partial';
    // Validate first, dedup last: a rejected message must not burn the dedup key for a valid copy
    // arriving later from another node. The transient validation public key never leaves this scope.
    const accepted = ctx.deduper.firstSeen({
        validationPublicKey: raw.validationPublicKey,
        ledgerIndex: ledgerIndex.value,
        ledgerHash: ledgerHash.value,
        status,
    });
    if (!accepted) {
        return [];
    }

    return [
        {
            table: 'validation',
            observedAt: ctx.arrivalTime,
            payload: {
                validatorMasterKey: masterKey.value,
                ledgerIndex: ledgerIndex.value,
                ledgerHash: ledgerHash.value,
                status,
                signingTime: raw.signingTime === null ? null : rippleTimeToDate(raw.signingTime),
                // First observer receive time for the accepted dedup key, not writer flush time.
                arrivalTime: ctx.arrivalTime,
            },
        },
    ];
}

function ledgerToFacts(raw: RawLedgerClosedMessage, ctx: ConvertContext): readonly Fact[] {
    if (networkMismatched(raw.networkId, ctx.expectedNetworkId)) {
        return [reject(ctx, LEDGER_CLOSED_STREAM_TYPE, 'network_id_mismatch')];
    }
    const ledgerIndex = parseLedgerIndex(raw.ledgerIndex);
    if (Result.isError(ledgerIndex)) {
        return [reject(ctx, LEDGER_CLOSED_STREAM_TYPE, 'invalid_ledger_index')];
    }
    const ledgerHash = parseLedgerHash(raw.ledgerHash.toUpperCase());
    if (Result.isError(ledgerHash)) {
        return [reject(ctx, LEDGER_CLOSED_STREAM_TYPE, 'invalid_ledger_hash')];
    }

    return [
        {
            table: 'ledger',
            observedAt: ctx.arrivalTime,
            payload: {
                ledgerIndex: ledgerIndex.value,
                closeTime: rippleTimeToDate(raw.ledgerTime),
                ledgerHash: ledgerHash.value,
                txnCount: raw.txnCount,
            },
        },
    ];
}

function manifestToFacts(raw: RawManifestMessage, ctx: ConvertContext): readonly Fact[] {
    if (networkMismatched(raw.networkId, ctx.expectedNetworkId)) {
        return [reject(ctx, MANIFEST_RECEIVED_STREAM_TYPE, 'network_id_mismatch')];
    }
    const normalized = normalizeStreamManifest(raw);
    if (Result.isError(normalized)) {
        return [reject(ctx, MANIFEST_RECEIVED_STREAM_TYPE, 'invalid_manifest')];
    }
    const masterKey = parseValidatorPublicKey(normalized.value.masterKey);
    if (Result.isError(masterKey)) {
        return [reject(ctx, MANIFEST_RECEIVED_STREAM_TYPE, 'invalid_master_key')];
    }
    let signingKey: ValidatorPublicKey | null = null;
    if (normalized.value.signingKey !== null) {
        const parsed = parseValidatorPublicKey(normalized.value.signingKey);
        if (Result.isError(parsed)) {
            return [reject(ctx, MANIFEST_RECEIVED_STREAM_TYPE, 'invalid_signing_key')];
        }
        signingKey = parsed.value;
    }

    return [
        {
            table: 'manifest',
            observedAt: ctx.arrivalTime,
            payload: {
                masterKey: masterKey.value,
                seq: normalized.value.sequence,
                observedAt: ctx.arrivalTime,
                signingKey,
                domain: normalized.value.domain,
                revoked: normalized.value.revoked,
            },
        },
    ];
}

function networkMismatched(actual: number | null, expected: number | null | undefined): boolean {
    return actual !== null && expected !== null && expected !== undefined && actual !== expected;
}

function isStaleValidationLedger(
    ledgerIndex: number,
    latestLedgerIndex: number | null | undefined,
    validationMaxLedgerLag: number | null | undefined,
): boolean {
    return (
        latestLedgerIndex !== null &&
        latestLedgerIndex !== undefined &&
        validationMaxLedgerLag !== null &&
        validationMaxLedgerLag !== undefined &&
        ledgerIndex < latestLedgerIndex - validationMaxLedgerLag
    );
}

function reject(ctx: ConvertContext, streamType: string, reason: string): Fact {
    ctx.logger.warn({ module: 'streams', data: { streamType, reason } }, 'stream message rejected by fact converter');
    return makeStreamMessageRejectedEvent({ observedAt: ctx.arrivalTime, streamType, reason });
}
