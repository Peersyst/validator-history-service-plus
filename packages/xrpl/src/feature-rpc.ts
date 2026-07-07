import { Result, parseAmendmentId, type AmendmentFeatureObservation } from '@vhs-plus/domain';
import { request } from 'undici';
import { fetchBoundedBody, type HttpRequester } from './response-body.ts';
import { asRecord, toNonEmptyStringOrNull } from './value-parsers.ts';

export type FeatureRpcReason = 'feature_rpc_failed' | 'feature_rpc_invalid';

export class FeatureRpcError extends Error {
    readonly reason: FeatureRpcReason;

    constructor(reason: FeatureRpcReason, message: string) {
        super(message);
        this.name = 'FeatureRpcError';
        this.reason = reason;
    }
}

// A feature RPC response is a bounded amendment map; anything near this bound is hostile.
const MAX_RESPONSE_BYTES = 1_000_000;

const defaultRequester: HttpRequester = (url, options) => request(url, options);

/** Fetch public amendment feature status from one answering XRPL server. */
export async function fetchFeatureRpc(
    args: { readonly url: string; readonly timeoutMs: number; readonly signal?: AbortSignal },
    requester: HttpRequester = defaultRequester,
): Promise<Result<readonly AmendmentFeatureObservation[], FeatureRpcError>> {
    const response = await postRpc(args, requester);
    if (Result.isError(response)) {
        return Result.err(response.error);
    }
    return parseFeatureResult(response.value);
}

async function postRpc(
    args: { readonly url: string; readonly timeoutMs: number; readonly signal?: AbortSignal },
    requester: HttpRequester,
): Promise<Result<Record<string, unknown>, FeatureRpcError>> {
    try {
        const timeout = AbortSignal.timeout(args.timeoutMs);
        const signal = args.signal === undefined ? timeout : AbortSignal.any([args.signal, timeout]);
        if (signal.aborted) {
            return Result.err(new FeatureRpcError('feature_rpc_failed', 'request aborted'));
        }

        const response = await requester(args.url, {
            method: 'POST',
            body: JSON.stringify({ method: 'feature', params: [{}] }),
            headers: { 'content-type': 'application/json' },
            signal,
        });
        const boundedBody = await fetchBoundedBody(response, MAX_RESPONSE_BYTES);
        if (boundedBody.kind === 'http_error') {
            return Result.err(new FeatureRpcError('feature_rpc_failed', `HTTP ${boundedBody.statusCode}`));
        }
        if (boundedBody.kind === 'too_large') {
            return Result.err(new FeatureRpcError('feature_rpc_failed', 'feature RPC response is too large'));
        }
        if (boundedBody.kind === 'stream_error') {
            return Result.err(new FeatureRpcError('feature_rpc_failed', String(boundedBody.cause)));
        }

        return parseRpcJson(boundedBody.body.toString('utf8'));
    } catch (cause: unknown) {
        return Result.err(new FeatureRpcError('feature_rpc_failed', String(cause)));
    }
}

function parseRpcJson(json: string): Result<Record<string, unknown>, FeatureRpcError> {
    try {
        const parsed = asRecord(JSON.parse(json));
        if (parsed === null) {
            return invalid('RPC response must be an object');
        }
        return Result.ok(parsed);
    } catch (cause: unknown) {
        return invalid(String(cause));
    }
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
        if (typeof feature.supported !== 'boolean') {
            return invalid('feature entry must include a boolean supported flag');
        }

        amendments.push({
            amendmentId: amendmentId.value,
            name: toNonEmptyStringOrNull(feature.name),
            enabled: feature.enabled,
            supported: feature.supported,
        });
    }

    return Result.ok(amendments);
}

function invalid<T>(message: string): Result<T, FeatureRpcError> {
    return Result.err(new FeatureRpcError('feature_rpc_invalid', message));
}
