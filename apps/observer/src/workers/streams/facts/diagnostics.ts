import { validatorMasterPublicKeyToString, type ValidatorMasterPublicKey } from '@vhs-plus/domain';
import {
    type FactType,
    makeIdentityIngestionRejectedEvent,
    makeStreamMessageRejectedEvent,
    type Fact,
    type FactForType,
} from '@vhs-plus/facts';
import type { Logger } from '../../../runtime/logger.ts';

export const VALIDATION_RECEIVED_STREAM_TYPE = 'validationReceived';
export const LEDGER_CLOSED_STREAM_TYPE = 'ledgerClosed';
export const MANIFEST_RECEIVED_STREAM_TYPE = 'manifestReceived';

export interface RejectionContext {
    readonly arrivalTime: Date;
    readonly logger: Logger;
    readonly logRejection?: (rejection: {
        readonly streamType: string;
        readonly reason: string;
        readonly message: string;
    }) => void;
}

export function networkMismatched(actual: number | null, expected: number | null): boolean {
    return actual !== null && expected !== null && actual !== expected;
}

export function reject(
    ctx: RejectionContext,
    streamType: string,
    reason: string,
): FactForType<typeof FactType.collectorEvent> {
    const message = 'stream message rejected by fact converter';
    if (ctx.logRejection === undefined) {
        ctx.logger.warn({ module: 'streams', data: { streamType, reason } }, message);
    } else {
        ctx.logRejection({ streamType, reason, message });
    }
    return makeStreamMessageRejectedEvent({ observedAt: ctx.arrivalTime, streamType, reason });
}

// A discarded flag signal or a mismatched identity claim leaves the base fact of the message stored,
// so this is not a message rejection: it warns and emits an identity diagnostic keyed on the
// implicated master, not stream_message_rejected.
export function identityIngestionDiscarded(
    ctx: { readonly arrivalTime: Date; readonly logger: Logger },
    args: {
        readonly streamType: string;
        readonly masterKey: ValidatorMasterPublicKey;
        readonly reason: string;
        readonly message: string;
    },
): Fact {
    ctx.logger.warn({ module: 'streams', data: { streamType: args.streamType, reason: args.reason } }, args.message);
    return makeIdentityIngestionRejectedEvent({
        observedAt: ctx.arrivalTime,
        subject: validatorMasterPublicKeyToString(args.masterKey),
        reason: args.reason,
    });
}
