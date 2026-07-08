import { Result } from '@vhs-plus/domain';
import { request } from 'undici';
import { fetchBoundedBody, type HttpRequester } from '../response-body.ts';
import { asRecord } from '../value-parsers.ts';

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

// A ledger-state JSON-RPC response should be small. Anything near this bound is hostile.
const MAX_RESPONSE_BYTES = 1_000_000;

export const defaultRequester: HttpRequester = (url, options) => request(url, options);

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

function composeAbortSignal(timeoutMs: number, signal?: AbortSignal): AbortSignal {
    const timeout = AbortSignal.timeout(timeoutMs);
    return signal === undefined ? timeout : AbortSignal.any([signal, timeout]);
}

function parseJsonRoot(json: string): Result<Record<string, unknown>, JsonRpcRootError> {
    let parsed: unknown;
    try {
        parsed = JSON.parse(json);
    } catch (cause: unknown) {
        return Result.err({ kind: 'invalid_json', cause });
    }

    const root = asRecord(parsed);
    if (root === null) {
        return Result.err({ kind: 'non_object' });
    }
    return Result.ok(root);
}
