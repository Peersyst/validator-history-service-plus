import { Result, parseAmendmentId, type AmendmentFeatureObservation } from '@vhs-plus/domain';
import { asRecord, toNonEmptyStringOrNull } from '../value-parsers.ts';
import { postJsonRpcRoot, type HttpRequester, type JsonRpcRequestBody, type JsonRpcRootError } from './rpc.ts';

export type FeatureRpcReason = 'feature_rpc_failed' | 'feature_rpc_invalid';

export class FeatureRpcError extends Error {
    readonly reason: FeatureRpcReason;

    constructor(reason: FeatureRpcReason, message: string) {
        super(message);
        this.name = 'FeatureRpcError';
        this.reason = reason;
    }
}

/** Fetch public amendment feature status from one answering XRPL server. */
export async function fetchFeatureRpc(
    args: { readonly url: string; readonly timeoutMs: number; readonly signal?: AbortSignal },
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
    const result = asRecord(root.result);
    if (result === null) {
        return invalid('feature RPC result must be an object');
    }

    if (result.error !== undefined) {
        return Result.err(new FeatureRpcError('feature_rpc_failed', `feature RPC returned ${String(result.error)}`));
    }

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
    switch (error.kind) {
        case 'http_error':
            return new FeatureRpcError('feature_rpc_failed', `HTTP ${error.statusCode}`);
        case 'too_large':
            return new FeatureRpcError('feature_rpc_failed', 'feature RPC response is too large');
        case 'stream_error':
            return new FeatureRpcError('feature_rpc_failed', String(error.cause));
        case 'request_failed':
            return new FeatureRpcError('feature_rpc_failed', String(error.cause));
        case 'invalid_json':
            return new FeatureRpcError('feature_rpc_invalid', String(error.cause));
        case 'non_object':
            return new FeatureRpcError('feature_rpc_invalid', 'RPC response must be an object');
    }
}

function invalid<T>(message: string): Result<T, FeatureRpcError> {
    return Result.err(new FeatureRpcError('feature_rpc_invalid', message));
}
