import { Result, parseAmendmentId, type AmendmentFeatureObservation, type AmendmentId } from '@vhs-plus/domain';
import { XrplReasonError } from '../reason-error.ts';
import { toNetClockDateOrNull } from '../time.ts';
import { asRecord } from '../value-parsers.ts';
import { fetchFeatureRpc, type FeatureRpcError } from './feature.ts';
import {
    mapRpcTransportError,
    postJsonRpcRoot,
    type HttpRequester,
    type JsonRpcPostArgs,
    type JsonRpcRequestBody,
    type JsonRpcRootError,
} from './rpc.ts';
import { unwrapRpcResult } from './unwrap-result.ts';

/** Fixed keylet of the on-ledger Amendments singleton. */
export const AMENDMENTS_KEYLET_INDEX = '7DB0788C020F02780A673DC74757F23823FA3014C1866E72CC4CD8B226CD6EF4';

export type AmendmentRpcReason = 'amendment_rpc_failed' | 'amendment_rpc_invalid';

export class AmendmentRpcError extends XrplReasonError<AmendmentRpcReason> {}

interface AmendmentLedgerState {
    readonly enabled: readonly AmendmentId[];
    readonly majorities: ReadonlyMap<AmendmentId, Date>;
}

/**
 * Fetch the server's amendment catalog and enrich it with authoritative state from the validated
 * on-ledger Amendments singleton. The feature RPC supplies names; ledger_entry exclusively supplies
 * enabled state and majority start times.
 */
export async function fetchAmendmentRpc(
    args: JsonRpcPostArgs,
    requester?: HttpRequester,
): Promise<Result<readonly AmendmentFeatureObservation[], AmendmentRpcError>> {
    const features = await fetchFeatureRpc(args, requester);
    if (Result.isError(features)) {
        return Result.err(mapFeatureError(features.error));
    }

    const ledgerResponse = await postJsonRpcRoot(args, amendmentsLedgerEntryRequestBody(), requester);
    if (Result.isError(ledgerResponse)) {
        return Result.err(mapAmendmentTransportError(ledgerResponse.error));
    }

    const ledgerState = parseAmendmentLedgerState(ledgerResponse.value);
    if (Result.isError(ledgerState)) {
        return Result.err(ledgerState.error);
    }

    return Result.ok(mergeAmendmentState(features.value, ledgerState.value));
}

function amendmentsLedgerEntryRequestBody(): JsonRpcRequestBody {
    return {
        method: 'ledger_entry',
        params: [{ index: AMENDMENTS_KEYLET_INDEX, ledger_index: 'validated' }],
    };
}

function parseAmendmentLedgerState(root: Record<string, unknown>): Result<AmendmentLedgerState, AmendmentRpcError> {
    // entryNotFound is a valid empty answer for the Amendments singleton, not an RPC failure: the
    // object does not exist until the first amendment gains majority, so nothing is enabled and
    // nothing holds majority. Recognized before the shared envelope helper would reject the present
    // result.error.
    const rawResult = asRecord(root.result);
    if (rawResult !== null && rawResult.error === 'entryNotFound') {
        const validated = validateOptionalValidated(rawResult);
        if (Result.isError(validated)) {
            return Result.err(validated.error);
        }
        return Result.ok({ enabled: [], majorities: new Map() });
    }

    const unwrapped = unwrapRpcResult(root, {
        label: 'amendments ledger_entry',
        invalid: (message) => new AmendmentRpcError('amendment_rpc_invalid', message),
        failed: (message) => new AmendmentRpcError('amendment_rpc_failed', message),
    });
    if (Result.isError(unwrapped)) {
        return Result.err(unwrapped.error);
    }
    const result = unwrapped.value;

    const validated = validateOptionalValidated(result);
    if (Result.isError(validated)) {
        return Result.err(validated.error);
    }
    if (result.index !== AMENDMENTS_KEYLET_INDEX) {
        return invalid('amendments ledger_entry RPC must echo the Amendments keylet index');
    }

    const node = asRecord(result.node);
    if (node === null) {
        return invalid('amendments ledger_entry RPC result must include a node object');
    }
    if (node.LedgerEntryType !== 'Amendments') {
        return invalid('amendments ledger_entry RPC node must be an Amendments object');
    }
    if (node.index !== undefined && node.index !== AMENDMENTS_KEYLET_INDEX) {
        return invalid('amendments ledger_entry RPC node has an unexpected keylet index');
    }

    if (!Array.isArray(node.Amendments)) {
        return invalid('Amendments object must include an Amendments array');
    }
    const enabled: AmendmentId[] = [];
    const enabledSeen = new Set<AmendmentId>();
    for (const value of node.Amendments) {
        const amendmentId = parseAmendmentId(value);
        if (Result.isError(amendmentId)) {
            return invalid(amendmentId.error.message);
        }
        if (enabledSeen.has(amendmentId.value)) {
            return invalid('Amendments array must not contain duplicate amendment ids');
        }
        enabledSeen.add(amendmentId.value);
        enabled.push(amendmentId.value);
    }

    const rawMajorities = node.Majorities;
    if (rawMajorities !== undefined && !Array.isArray(rawMajorities)) {
        return invalid('Amendments Majorities must be an array when present');
    }
    const majorities = new Map<AmendmentId, Date>();
    for (const value of rawMajorities ?? []) {
        const wrapper = asRecord(value);
        const majority = wrapper === null ? null : asRecord(wrapper.Majority);
        if (majority === null) {
            return invalid('Majorities entry must include a Majority object');
        }

        const amendmentId = parseAmendmentId(majority.Amendment);
        if (Result.isError(amendmentId)) {
            return invalid(amendmentId.error.message);
        }
        if (majorities.has(amendmentId.value)) {
            return invalid('Majorities must not contain duplicate amendment ids');
        }

        const closeTime = toNetClockDateOrNull(majority.CloseTime);
        if (closeTime === null) {
            return invalid('Majority CloseTime must be whole XRPL epoch seconds');
        }
        majorities.set(amendmentId.value, closeTime);
    }

    return Result.ok({ enabled, majorities });
}

function validateOptionalValidated(result: Record<string, unknown>): Result<void, AmendmentRpcError> {
    if (result.validated === undefined) {
        return Result.ok(undefined);
    }
    return result.validated === true
        ? Result.ok(undefined)
        : invalid('amendments ledger_entry RPC must return validated data');
}

function mergeAmendmentState(
    features: readonly AmendmentFeatureObservation[],
    ledgerState: AmendmentLedgerState,
): readonly AmendmentFeatureObservation[] {
    const enabled = new Set(ledgerState.enabled);
    const merged = new Map<AmendmentId, AmendmentFeatureObservation>();

    for (const feature of features) {
        merged.set(feature.amendmentId, {
            amendmentId: feature.amendmentId,
            name: feature.name,
            enabled: enabled.has(feature.amendmentId),
            majorityAt: ledgerState.majorities.get(feature.amendmentId) ?? null,
        });
    }

    for (const amendmentId of ledgerState.enabled) {
        if (!merged.has(amendmentId)) {
            merged.set(amendmentId, {
                amendmentId,
                name: null,
                enabled: true,
                majorityAt: ledgerState.majorities.get(amendmentId) ?? null,
            });
        }
    }
    for (const [amendmentId, majorityAt] of ledgerState.majorities) {
        if (!merged.has(amendmentId)) {
            merged.set(amendmentId, { amendmentId, name: null, enabled: false, majorityAt });
        }
    }

    return [...merged.values()];
}

function mapFeatureError(error: FeatureRpcError): AmendmentRpcError {
    const reason = error.reason === 'feature_rpc_invalid' ? 'amendment_rpc_invalid' : 'amendment_rpc_failed';
    return new AmendmentRpcError(reason, `feature RPC: ${error.message}`);
}

function mapAmendmentTransportError(error: JsonRpcRootError): AmendmentRpcError {
    return mapRpcTransportError(
        error,
        'amendments ledger_entry RPC response is too large',
        { failed: 'amendment_rpc_failed', invalid: 'amendment_rpc_invalid' },
        AmendmentRpcError,
    );
}

function invalid<T>(message: string): Result<T, AmendmentRpcError> {
    return Result.err(new AmendmentRpcError('amendment_rpc_invalid', message));
}
