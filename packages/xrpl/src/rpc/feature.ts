import { Result, parseAmendmentId, type AmendmentFeatureObservation } from '@vhs-plus/domain';
import { XrplReasonError } from '../reason-error.ts';
import { toNetClockDateOrNull } from '../time.ts';
import { asRecord, toNonEmptyStringOrNull } from '../value-parsers.ts';
import {
    mapRpcTransportError,
    postJsonRpcRoot,
    type HttpRequester,
    type JsonRpcPostArgs,
    type JsonRpcRequestBody,
    type JsonRpcRootError,
} from './rpc.ts';
import { unwrapRpcResult } from './unwrap-result.ts';

export type FeatureRpcReason = 'feature_rpc_failed' | 'feature_rpc_invalid';

export class FeatureRpcError extends XrplReasonError<FeatureRpcReason> {}

/**
 * Fetch server-local amendment catalog metadata. Consumers that need authoritative enabled and
 * majority state must use fetchAmendmentRpc, which reconciles this response with ledger_entry.
 */
export async function fetchFeatureRpc(
    args: JsonRpcPostArgs,
    requester?: HttpRequester,
): Promise<Result<readonly AmendmentFeatureObservation[], FeatureRpcError>> {
    const response = await postJsonRpcRoot(args, featureRequestBody(), requester);
    if (Result.isError(response)) {
        return Result.err(mapFeatureTransportError(response.error));
    }
    return parseFeatureResult(response.value);
}

function featureRequestBody(): JsonRpcRequestBody {
    // Public Ripple endpoints can answer through Clio. Ask for the current ledger so Clio forwards
    // this server-local catalog request to rippled instead of answering from its linked libxrpl,
    // which can lag the rippled release and omit newly supported amendments.
    return { method: 'feature', params: [{ ledger_index: 'current' }] };
}

function parseFeatureResult(
    root: Record<string, unknown>,
): Result<readonly AmendmentFeatureObservation[], FeatureRpcError> {
    const unwrapped = unwrapRpcResult(root, {
        label: 'feature',
        invalid: (message) => new FeatureRpcError('feature_rpc_invalid', message),
        failed: (message) => new FeatureRpcError('feature_rpc_failed', message),
    });
    if (Result.isError(unwrapped)) {
        return Result.err(unwrapped.error);
    }
    const result = unwrapped.value;

    const features = asRecord(result.features);
    if (features === null) {
        return invalid('feature RPC result must include a features object');
    }

    const amendments: AmendmentFeatureObservation[] = [];
    for (const [amendmentIdValue, featureValue] of Object.entries(features)) {
        const amendmentId = parseAmendmentId(amendmentIdValue);
        if (Result.isError(amendmentId)) {
            return invalid(amendmentId.error.message);
        }

        const feature = asRecord(featureValue);
        if (feature === null) {
            return invalid('feature entry must be an object');
        }

        // Do not coerce feature flags: a coerced default would fabricate a status transition.
        if (typeof feature.enabled !== 'boolean') {
            return invalid('feature entry must include a boolean enabled flag');
        }

        const majorityAt = parseMajorityAt(feature);
        if (Result.isError(majorityAt)) {
            return Result.err(majorityAt.error);
        }

        amendments.push({
            amendmentId: amendmentId.value,
            name: toNonEmptyStringOrNull(feature.name),
            enabled: feature.enabled,
            majorityAt: majorityAt.value,
        });
    }

    return Result.ok(amendments);
}

function parseMajorityAt(feature: Record<string, unknown>): Result<Date | null, FeatureRpcError> {
    if (!Object.hasOwn(feature, 'majority')) {
        return Result.ok(null);
    }
    const majorityAt = toNetClockDateOrNull(feature.majority);
    if (majorityAt === null) {
        return invalid('feature majority must be whole XRPL epoch seconds');
    }
    return Result.ok(majorityAt);
}

function mapFeatureTransportError(error: JsonRpcRootError): FeatureRpcError {
    return mapRpcTransportError(
        error,
        'feature RPC response is too large',
        { failed: 'feature_rpc_failed', invalid: 'feature_rpc_invalid' },
        FeatureRpcError,
    );
}

function invalid<T>(message: string): Result<T, FeatureRpcError> {
    return Result.err(new FeatureRpcError('feature_rpc_invalid', message));
}
