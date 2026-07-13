import { Result } from '@vhs-plus/domain';
import { composeAbortSignal, defaultRequester, fetchBoundedBody, type HttpRequester } from '../response-body.ts';
import { parseJsonRecord } from '../value-parsers.ts';

export type { HttpRequester } from '../response-body.ts';

export type JsonRpcRootError =
    | { readonly kind: 'http_error'; readonly statusCode: number }
    | { readonly kind: 'too_large' }
    | { readonly kind: 'stream_error'; readonly cause: unknown }
    | { readonly kind: 'request_failed'; readonly cause: unknown }
    | { readonly kind: 'invalid_json'; readonly cause: unknown }
    | { readonly kind: 'non_object' };

export interface JsonRpcPostArgs {
    readonly url: string;
    readonly timeoutMs: number;
    readonly signal?: AbortSignal;
}

export interface JsonRpcRequestBody {
    readonly method: string;
    readonly params?: readonly object[];
}

export type PublicRpcEndpointFetch<T, E> = (args: JsonRpcPostArgs) => Promise<Result<T, E>>;

export interface PublicRpcResponseAttempt<T, E> {
    readonly url: string;
    readonly result: Result<T, E>;
}

export type PublicRpcResponseCollection<T, E> =
    | { readonly kind: 'completed'; readonly attempts: readonly PublicRpcResponseAttempt<T, E>[] }
    | { readonly kind: 'aborted'; readonly attempts: readonly PublicRpcResponseAttempt<T, E>[] };

// A ledger-state JSON-RPC response should be small. Anything near this bound is hostile.
const MAX_RESPONSE_BYTES = 1_000_000;

export async function postJsonRpcRoot(
    args: JsonRpcPostArgs,
    body: JsonRpcRequestBody,
    requester: HttpRequester = defaultRequester,
): Promise<Result<Record<string, unknown>, JsonRpcRootError>> {
    const signal = composeAbortSignal(args.timeoutMs, args.signal);
    if (signal.aborted) {
        return Result.err({ kind: 'request_failed', cause: new Error('request aborted') });
    }

    let responseBody: Buffer;
    try {
        const response = await requester(args.url, {
            method: 'POST',
            body: JSON.stringify(body),
            headers: { 'content-type': 'application/json' },
            signal,
        });
        const boundedBody = await fetchBoundedBody(response, MAX_RESPONSE_BYTES);
        if (boundedBody.kind !== 'ok') {
            return Result.err(boundedBody);
        }
        responseBody = boundedBody.body;
    } catch (cause: unknown) {
        return Result.err({ kind: 'request_failed', cause });
    }

    return parseJsonRoot(responseBody.toString('utf8'));
}

/**
 * Try a configured public XRPL RPC URL pool with one request shape. This owns only the endpoint-loop
 * mechanics: URL ordering, shared timeout/signal args, optional first-success short-circuit, and
 * shutdown abort checks. Callers keep worker-specific selection, logging, and collector events local.
 */
export async function collectPublicRpcResponses<T, E>(args: {
    readonly urls: readonly string[];
    readonly timeoutMs: number;
    readonly signal: AbortSignal;
    readonly fetch: PublicRpcEndpointFetch<T, E>;
    readonly stopAfterFirstSuccess?: boolean;
}): Promise<PublicRpcResponseCollection<T, E>> {
    const attempts: PublicRpcResponseAttempt<T, E>[] = [];
    for (const url of args.urls) {
        if (args.signal.aborted) {
            return { kind: 'aborted', attempts };
        }

        const result = await args.fetch({ url, timeoutMs: args.timeoutMs, signal: args.signal });
        if (args.signal.aborted) {
            return { kind: 'aborted', attempts };
        }

        attempts.push({ url, result });
        if (args.stopAfterFirstSuccess === true && !Result.isError(result)) {
            break;
        }
    }
    return { kind: 'completed', attempts };
}

function parseJsonRoot(json: string): Result<Record<string, unknown>, JsonRpcRootError> {
    const parsed = parseJsonRecord(json);
    return parsed.kind === 'ok' ? Result.ok(parsed.record) : Result.err(parsed);
}

/**
 * Classify a transport-layer JSON-RPC failure into a severity and message. Each caller maps the
 * severity onto its own tagged error family (a `*_rpc_failed` vs `*_rpc_invalid` reason) and passes
 * the family-specific `too_large` wording, so this owns the one shared six-arm switch without
 * collapsing the per-family error classes.
 */
export function classifyJsonRpcRootError(
    error: JsonRpcRootError,
    tooLargeMessage: string,
): { readonly severity: 'failed' | 'invalid'; readonly message: string } {
    switch (error.kind) {
        case 'http_error':
            return { severity: 'failed', message: `HTTP ${error.statusCode}` };
        case 'too_large':
            return { severity: 'failed', message: tooLargeMessage };
        case 'stream_error':
            return { severity: 'failed', message: String(error.cause) };
        case 'request_failed':
            return { severity: 'failed', message: String(error.cause) };
        case 'invalid_json':
            return { severity: 'invalid', message: String(error.cause) };
        case 'non_object':
            return { severity: 'invalid', message: 'RPC response must be an object' };
    }
}

/**
 * Map a transport-layer JSON-RPC failure onto a caller's two-reason error family. Owns the shared
 * severity-to-reason step so each RPC module keeps only its reason names and error class.
 */
export function mapRpcTransportError<R extends string, E>(
    error: JsonRpcRootError,
    tooLargeMessage: string,
    reasons: { readonly failed: R; readonly invalid: R },
    makeError: new (reason: R, message: string) => E,
): E {
    const { severity, message } = classifyJsonRpcRootError(error, tooLargeMessage);
    return new makeError(reasons[severity], message);
}
