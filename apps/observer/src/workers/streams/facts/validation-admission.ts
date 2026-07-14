import {
    parseLedgerHash,
    parseLedgerIndex,
    Result,
    type LedgerHash,
    type LedgerIndex,
    type ValidationStatus,
} from '@vhs-plus/domain';
import type { Fact } from '@vhs-plus/facts';
import {
    verifyValidationSignature,
    type RawValidationMessage,
    type VerifiedValidation,
    type XrplValidationVerifyError,
} from '@vhs-plus/xrpl';
import type { ValidationDedupKey } from '../deduper.ts';
import { isLedgerAboveValidationWindow, isLedgerBelowValidationWindow } from '../validation-window.ts';
import { networkMismatched, reject, VALIDATION_RECEIVED_STREAM_TYPE } from './diagnostics.ts';
import type { ValidationFactContext } from './validation.ts';
import { decodeValidationManifest } from './validation-manifest.ts';

export type ValidationVerifier = (raw: RawValidationMessage) => Result<VerifiedValidation, XrplValidationVerifyError>;

export type ValidationAdmissionDecision =
    | {
          readonly kind: 'accepted';
          readonly ledgerIndex: LedgerIndex;
          readonly ledgerHash: LedgerHash;
          readonly status: ValidationStatus;
          readonly dedupKey: ValidationDedupKey;
          readonly verified: VerifiedValidation;
      }
    | { readonly kind: 'stop'; readonly facts: readonly Fact[] };

export function admitValidation(raw: RawValidationMessage, ctx: ValidationFactContext): ValidationAdmissionDecision {
    if (networkMismatched(raw.networkId, ctx.expectedNetworkId)) {
        return { kind: 'stop', facts: [reject(ctx, VALIDATION_RECEIVED_STREAM_TYPE, 'network_id_mismatch')] };
    }
    const ledgerIndex = parseLedgerIndex(raw.ledgerIndex);
    if (Result.isError(ledgerIndex)) {
        return { kind: 'stop', facts: [reject(ctx, VALIDATION_RECEIVED_STREAM_TYPE, 'invalid_ledger_index')] };
    }
    if (isLedgerBelowValidationWindow(ledgerIndex.value, ctx.agreedLedgerIndex, ctx.validationMaxLedgerLag)) {
        ctx.logger.debug(
            {
                module: 'streams',
                data: {
                    streamType: VALIDATION_RECEIVED_STREAM_TYPE,
                    reason: 'stale_validation_ledger',
                    ledgerIndex: ledgerIndex.value,
                    agreedLedgerIndex: ctx.agreedLedgerIndex,
                },
            },
            'stream validation ignored',
        );
        return { kind: 'stop', facts: [] };
    }
    // The stale and far-future cuts are the production admission decision. They run synchronously from the
    // same agreed index as the supervisor backstop and before dedup, so rejected indexes cannot claim slots.
    if (isLedgerAboveValidationWindow(ledgerIndex.value, ctx.agreedLedgerIndex)) {
        ctx.logger.debug(
            {
                module: 'streams',
                data: {
                    streamType: VALIDATION_RECEIVED_STREAM_TYPE,
                    reason: 'far_future_validation_ledger',
                    ledgerIndex: ledgerIndex.value,
                    agreedLedgerIndex: ctx.agreedLedgerIndex,
                },
            },
            'stream validation ignored',
        );
        return { kind: 'stop', facts: [] };
    }

    const ledgerHash = parseLedgerHash(raw.ledgerHash.toUpperCase());
    if (Result.isError(ledgerHash)) {
        return { kind: 'stop', facts: [reject(ctx, VALIDATION_RECEIVED_STREAM_TYPE, 'invalid_ledger_hash')] };
    }

    const status = raw.full ? 'full' : 'partial';
    const dedupKey: ValidationDedupKey = {
        validationPublicKey: raw.validationPublicKey,
        ledgerIndex: ledgerIndex.value,
        ledgerHash: ledgerHash.value,
        status,
    };
    // Pruning is anchored to the agreed ledger index, never to this message's own unauthenticated index.
    const accepted = ctx.deduper.firstSeen(dedupKey, ctx.agreedLedgerIndex ?? null);
    if (!accepted) {
        const cachedMasterKey = ctx.signingKeys.resolve(raw.validationPublicKey)?.masterKey ?? null;
        const validationManifest = decodeValidationManifest(raw, ctx, cachedMasterKey);
        return {
            kind: 'stop',
            facts:
                validationManifest.kind === 'verified'
                    ? [{ table: 'manifest', payload: validationManifest.manifest }]
                    : [],
        };
    }

    // Signature verification runs after dedup to keep relayed-copy crypto bounded. A failed first arrival is
    // evicted synchronously so a later honest copy can still claim the same slot.
    const verify = ctx.verifyValidation ?? verifyValidationSignature;
    const verified = verify(raw);
    if (Result.isError(verified)) {
        ctx.deduper.evict(dedupKey);
        return { kind: 'stop', facts: [reject(ctx, VALIDATION_RECEIVED_STREAM_TYPE, verified.error.reason)] };
    }

    return {
        kind: 'accepted',
        ledgerIndex: ledgerIndex.value,
        ledgerHash: ledgerHash.value,
        status,
        dedupKey,
        verified: verified.value,
    };
}
