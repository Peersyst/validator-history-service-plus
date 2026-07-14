import { Result, parseAmendmentId, type AmendmentFeatureObservation } from '@vhs-plus/domain';
import { XrplReasonError } from '../reason-error.ts';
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

/** Fetch public amendment feature status from one answering XRPL server. */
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
    return { method: 'feature', params: [{}] };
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

        amendments.push({
            amendmentId: amendmentId.value,
            name: toNonEmptyStringOrNull(feature.name),
            enabled: feature.enabled,
        });
    }

    return Result.ok(amendments);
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
