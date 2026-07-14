import {
    flagLedgerIndexForValidation,
    isPreFlagLedgerValidation,
    parseAmendmentId,
    parseXrplServerVersion,
    Result,
    type AmendmentId,
    type LedgerIndex,
    type ValidatorMasterPublicKey,
} from '@vhs-plus/domain';
import { IdentityIngestionEventReason, type Fact } from '@vhs-plus/facts';
import type { RawValidationMessage, VerifiedValidation } from '@vhs-plus/xrpl';
import { identityIngestionDiscarded, VALIDATION_RECEIVED_STREAM_TYPE } from './diagnostics.ts';
import type { ValidationFactContext } from './validation.ts';

export function projectValidationFlagFacts(args: {
    readonly raw: RawValidationMessage;
    readonly verified: VerifiedValidation;
    readonly ledgerIndex: LedgerIndex;
    readonly masterKey: ValidatorMasterPublicKey;
    readonly changedAt: Date;
    readonly ctx: ValidationFactContext;
}): readonly Fact[] {
    if (!args.raw.full) {
        return [];
    }

    // Amendment votes and server versions come from the authenticated blob, not the relayer-editable echo.
    const voteSet = args.verified.amendments;
    const serverVersion = args.verified.serverVersion;
    const preFlag = isPreFlagLedgerValidation(args.ledgerIndex);
    if (!preFlag && (serverVersion !== null || voteSet !== null)) {
        return [
            identityIngestionDiscarded(args.ctx, {
                streamType: VALIDATION_RECEIVED_STREAM_TYPE,
                masterKey: args.masterKey,
                reason: IdentityIngestionEventReason.offCadenceFlagSignal,
                message: 'flag signal discarded from stored validation',
            }),
        ];
    }
    if (!preFlag) {
        return [];
    }

    const facts: Fact[] = [];
    const flagLedgerIndex = flagLedgerIndexForValidation(args.ledgerIndex);
    if (serverVersion !== null) {
        const version = parseXrplServerVersion(serverVersion);
        if (Result.isError(version)) {
            facts.push(
                identityIngestionDiscarded(args.ctx, {
                    streamType: VALIDATION_RECEIVED_STREAM_TYPE,
                    masterKey: args.masterKey,
                    reason: IdentityIngestionEventReason.invalidServerVersion,
                    message: 'flag signal discarded from stored validation',
                }),
            );
        } else {
            facts.push({
                table: 'validator_status',
                payload: {
                    validatorMasterKey: args.masterKey,
                    changedAt: args.changedAt,
                    version: version.value,
                    flagLedgerIndex,
                },
            });
        }
    }

    // A full pre-flag validation always carries a vote decision. rippled omits an empty Amendments set, so
    // null becomes an empty observation and can record yes -> no transitions. One malformed id rejects the set.
    const amendmentIds: AmendmentId[] = [];
    for (const rawAmendment of voteSet ?? []) {
        const amendmentId = parseAmendmentId(rawAmendment);
        if (Result.isError(amendmentId)) {
            facts.push(
                identityIngestionDiscarded(args.ctx, {
                    streamType: VALIDATION_RECEIVED_STREAM_TYPE,
                    masterKey: args.masterKey,
                    reason: IdentityIngestionEventReason.invalidAmendmentId,
                    message: 'flag signal discarded from stored validation',
                }),
            );
            return facts;
        }
        amendmentIds.push(amendmentId.value);
    }
    facts.push({
        table: 'amendment_vote',
        payload: {
            validatorMasterKey: args.masterKey,
            amendmentIds,
            changedAt: args.changedAt,
            flagLedgerIndex,
        },
    });
    return facts;
}
