import { Agent } from 'undici';
import { parseCrawlResponse } from './crawl-response.ts';
import { hostForUrl } from './ip.ts';
import type { CrawlFetcher, CrawlFetchResult } from './types.ts';

/** Low-level HTTP GET seam: fetch a URL and return parsed JSON, or throw. Injected for testing. */
export type HttpGet = (url: string, signal: AbortSignal) => Promise<unknown>;

/** Closeable production crawl fetcher plus its owned HTTP resources. */
export interface CrawlFetcherHandle {
    readonly fetchCrawl: CrawlFetcher;
    close(): Promise<void>;
}

/** Current and legacy rippled peer-port defaults, tried in this order when a seed has no port. */
const DEFAULT_PORTS: readonly [number, number] = [2459, 51235];
const DEFAULT_TIMEOUT_MS = 6000;
const MAX_CRAWL_RESPONSE_BYTES = 10 * 1024 * 1024;

/**
 * Build the production crawl fetcher. rippled serves `/crawl` over HTTPS with a self-signed cert on
 * the peer port, so TLS verification is disabled via an undici Agent. The returned handle owns that
 * Agent and must be closed by the app lifecycle.
 */
export function createCrawlFetcherHandle(opts: { readonly timeoutMs?: number } = {}): CrawlFetcherHandle {
    const { httpGet, close } = createDefaultHttpGet();
    return {
        fetchCrawl: createCrawlFetcher(
            opts.timeoutMs === undefined ? { httpGet } : { httpGet, timeoutMs: opts.timeoutMs },
        ),
        close,
    };
}

/**
 * Build a crawl fetcher around an injected HTTP seam. A port-less host is tried on 2459 then 51235
 * (first success wins). An explicit port is used directly. A per-request timeout is combined with
 * the caller's signal so shutdown still cancels in-flight fetches.
 */
export function createCrawlFetcher(opts: { readonly httpGet: HttpGet; readonly timeoutMs?: number }): CrawlFetcher {
    const timeoutMs = opts.timeoutMs ?? DEFAULT_TIMEOUT_MS;
    const httpGet = opts.httpGet;

    return async (host, port, signal): Promise<CrawlFetchResult> => {
        const candidates = port === undefined ? DEFAULT_PORTS : [port];
        let sawTimeout = false;
        for (const candidate of candidates) {
            const timeout = AbortSignal.timeout(timeoutMs);
            const composite = AbortSignal.any([signal, timeout]);
            try {
                const json = await httpGet(`https://${hostForUrl(host)}:${candidate}/crawl`, composite);
                const node = parseCrawlResponse(json);
                if (node !== null) {
                    return { ok: true, node };
                }
            } catch (error) {
                if (signal.aborted) {
                    throw error; // external (shutdown) abort: propagate, do not treat as a crawl timeout
                }
                if (timeout.aborted) {
                    sawTimeout = true;
                }
            }
        }
        return { ok: false, reason: sawTimeout ? 'timeout' : 'error' };
    };
}

/** Read and parse a `/crawl` response as JSON while enforcing a byte limit on the response body. */
export async function readCrawlResponseJson(
    response: Response,
    maxBytes: number = MAX_CRAWL_RESPONSE_BYTES,
): Promise<unknown> {
    const contentLength = response.headers.get('content-length');
    if (contentLength !== null) {
        const bytes = Number(contentLength);
        if (Number.isFinite(bytes) && bytes > maxBytes) {
            await response.body?.cancel();
            throw new Error('crawl response body too large');
        }
    }

    if (response.body === null) {
        return JSON.parse(await response.text());
    }

    const reader = response.body.getReader();
    const decoder = new TextDecoder();
    let totalBytes = 0;
    let text = '';

    for (;;) {
        const { done, value } = await reader.read();
        if (done) {
            break;
        }
        totalBytes += value.byteLength;
        if (totalBytes > maxBytes) {
            await reader.cancel();
            throw new Error('crawl response body too large');
        }
        text += decoder.decode(value, { stream: true });
    }

    text += decoder.decode();
    return JSON.parse(text);
}

function createDefaultHttpGet(): { readonly httpGet: HttpGet; close(): Promise<void> } {
    const dispatcher = new Agent({ connect: { rejectUnauthorized: false } });
    return {
        httpGet: async (url, signal) => {
            // Node's global fetch accepts an undici `dispatcher` at runtime, but the global RequestInit
            // type carries it via the @types/node-bundled undici-types, which version-skews against the
            // installed undici Agent. Cast through unknown to bridge the two Dispatcher declarations.
            // `redirect: 'error'` keeps a malicious peer from 302-redirecting the crawl to a private
            // address the IP blocklist never saw.
            const response = await fetch(url, { dispatcher, signal, redirect: 'error' } as unknown as RequestInit);
            if (!response.ok) {
                throw new Error(`crawl http ${response.status}`);
            }
            return readCrawlResponseJson(response);
        },
        async close() {
            await dispatcher.close();
        },
    };
}
