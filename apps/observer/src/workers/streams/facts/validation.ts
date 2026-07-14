import type { LedgerIndex, NodePublicKey } from '@vhs-plus/domain';
import { makeStreamValidationRejectedEvent, type Fact } from '@vhs-plus/facts';
import { rippleTimeToDate, type RawValidationMessage } from '@vhs-plus/xrpl';
import type { Logger } from '../../../runtime/logger.ts';
import type { ValidationDeduper } from '../deduper.ts';
import type { ManifestBackfill, SigningKeyResolver } from '../identity.ts';
import { admitValidation, type ValidationVerifier } from './validation-admission.ts';
import { VALIDATION_RECEIVED_STREAM_TYPE } from './diagnostics.ts';
import { projectValidationFlagFacts } from './validation-flags.ts';
import { resolveValidationIdentity } from './validation-identity.ts';

export interface ValidationFactContext {
    readonly node: NodePublicKey;
    readonly arrivalTime: Date;
    readonly deduper: ValidationDeduper;
    readonly logger: Logger;
    readonly logRejection?: (rejection: {
        readonly streamType: string;
        readonly reason: string;
        readonly message: string;
    }) => void;
    readonly expectedNetworkId: number | null;
    readonly agreedLedgerIndex: LedgerIndex | null;
    readonly validationMaxLedgerLag: number;
    readonly signingKeys: SigningKeyResolver;
    readonly manifestBackfill: ManifestBackfill;
    readonly verifyValidation?: ValidationVerifier | undefined;
}

export function validationToFacts(raw: RawValidationMessage, ctx: ValidationFactContext): readonly Fact[] {
    const admission = admitValidation(raw, ctx);
    if (admission.kind === 'stop') {
        return admission.facts;
    }

    const identity = resolveValidationIdentity(raw, admission.dedupKey, ctx);
    if (identity.kind === 'stop') {
        return identity.facts;
    }

    // Consume the authenticated signing time from the verified blob, not the untrusted JSON echo.
    const signingTime =
        admission.verified.signingTime === null ? null : rippleTimeToDate(admission.verified.signingTime);
    const changedAt = signingTime ?? ctx.arrivalTime;
    const facts: Fact[] = [];

    // Pre-quorum admission drops only the validation row. Independently valid identity and flag-signal
    // facts still follow it in the same order as an admitted validation.
    if (ctx.agreedLedgerIndex === null) {
        ctx.logger.debug(
            {
                module: 'streams',
                data: {
                    streamType: VALIDATION_RECEIVED_STREAM_TYPE,
                    reason: 'no_agreed_ledger_index',
                    ledgerIndex: admission.ledgerIndex,
                },
            },
            'stream validation dropped before agreed ledger index',
        );
        facts.push(
            makeStreamValidationRejectedEvent({
                observedAt: ctx.arrivalTime,
                nodePublicKey: ctx.node,
                reason: 'no_agreed_ledger_index',
                ledgerIndex: admission.ledgerIndex,
            }),
        );
    } else {
        facts.push({
            table: 'validation',
            payload: {
                validatorMasterKey: identity.masterKey,
                ledgerIndex: admission.ledgerIndex,
                ledgerHash: admission.ledgerHash,
                status: admission.status,
                signingTime,
                // First observer receive time for the accepted dedup key, not writer flush time.
                arrivalTime: ctx.arrivalTime,
            },
        });
    }

    facts.push(...identity.facts);
    facts.push(
        ...projectValidationFlagFacts({
            raw,
            verified: admission.verified,
            ledgerIndex: admission.ledgerIndex,
            masterKey: identity.masterKey,
            changedAt,
            ctx,
        }),
    );
    return facts;
}
