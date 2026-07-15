import { Result } from '@vhs-plus/domain';
import { request, type Dispatcher } from 'undici';

export type HttpResponseBody = Dispatcher.ResponseData['body'];

export type ResponseBodyError =
    | { readonly kind: 'too_large' }
    | { readonly kind: 'stream_error'; readonly cause: unknown };

/** The subset of an HTTP response the bounded-fetch envelope needs: status, size hint, and body. */
export interface BoundedHttpResponse {
    readonly statusCode: number;
    readonly headers: Record<string, string | string[] | undefined>;
    readonly body: HttpResponseBody;
}

/**
 * Narrow request interface over undici's `request`, injected so the UNL and manifest fetchers can be
 * driven by plain fakes in tests instead of real sockets, and so a caller (observer shutdown) can
 * cancel an in-flight fetch through the signal it passes.
 */
export type HttpRequester = (
    url: string,
    options: {
        readonly method: 'GET' | 'POST';
        readonly body?: string;
        readonly headers?: Record<string, string>;
        readonly signal: AbortSignal;
    },
) => Promise<BoundedHttpResponse>;

/** The default {@link HttpRequester}: undici's `request`, used unless a test injects a fake. */
export const defaultRequester: HttpRequester = (url, options) => request(url, options);

/**
 * Compose a per-fetch timeout with an optional caller signal (observer shutdown) so a fetch is
 * cancelled by whichever fires first. Shared by the public XRPL fetch surfaces that use this request
 * interface. (The crawl fetcher keeps its own retry-aware variant.)
 */
export function composeAbortSignal(timeoutMs: number, signal?: AbortSignal): AbortSignal {
    const timeout = AbortSignal.timeout(timeoutMs);
    return signal === undefined ? timeout : AbortSignal.any([signal, timeout]);
}

/** Outcome of bounded response validation and reading, or a reason each caller maps to its own error. */
export type BoundedBodyResult =
    | { readonly kind: 'ok'; readonly body: Buffer }
    | { readonly kind: 'http_error'; readonly statusCode: number }
    | { readonly kind: 'too_large' }
    | { readonly kind: 'stream_error'; readonly cause: unknown };

/**
 * The untrusted-response envelope shared by every public XRPL surface: reject a non-2xx status, reject
 * an over-cap body announced by content-length before buffering it, then buffer within the byte
 * bound. On every rejection the socket is drained so the connection can be reused. The reason is
 * returned as data. Each caller maps it to its own module error.
 */
export async function validateAndReadBoundedResponseBody(
    response: BoundedHttpResponse,
    maxBytes: number,
): Promise<BoundedBodyResult> {
    if (response.statusCode < 200 || response.statusCode >= 300) {
        await dumpResponseBody(response.body);
        return { kind: 'http_error', statusCode: response.statusCode };
    }
    const contentLength = response.headers['content-length'];
    if (typeof contentLength === 'string' && Number(contentLength) > maxBytes) {
        await dumpResponseBody(response.body);
        return { kind: 'too_large' };
    }
    const body = await readBoundedResponseBody(response.body, maxBytes);
    if (Result.isError(body)) {
        return body.error;
    }
    return { kind: 'ok', body: body.value };
}

/**
 * Buffer an untrusted HTTP response body, aborting and draining the socket once it exceeds
 * maxBytes. Public XRPL surfaces are untrusted, so every fetch path must bound what it buffers.
 */
export async function readBoundedResponseBody(
    body: HttpResponseBody,
    maxBytes: number,
): Promise<Result<Buffer, ResponseBodyError>> {
    const chunks: Buffer[] = [];
    let totalBytes = 0;

    return new Promise((resolve) => {
        let settled = false;

        const cleanup = () => {
            body.off('data', onData);
            body.off('end', onEnd);
            body.off('error', onError);
        };
        const settle = (result: Result<Buffer, ResponseBodyError>) => {
            if (settled) {
                return;
            }
            settled = true;
            cleanup();
            resolve(result);
        };
        const settleTooLarge = async () => {
            if (settled) {
                return;
            }
            settled = true;
            cleanup();
            await dumpResponseBody(body);
            resolve(Result.err({ kind: 'too_large' }));
        };
        const onData = (chunk: Buffer | Uint8Array | string) => {
            const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
            totalBytes += buffer.byteLength;
            if (totalBytes > maxBytes) {
                body.pause();
                void settleTooLarge();
                return;
            }
            chunks.push(buffer);
        };
        const onEnd = () => settle(Result.ok(Buffer.concat(chunks, totalBytes)));
        const onError = (cause: unknown) => {
            settle(Result.err({ kind: 'stream_error', cause }));
        };

        body.on('data', onData);
        body.once('end', onEnd);
        body.once('error', onError);
        body.resume();
    });
}

export async function dumpResponseBody(body: { readonly dump: () => Promise<void> }): Promise<void> {
    try {
        await body.dump();
    } catch {
        return;
    }
}
