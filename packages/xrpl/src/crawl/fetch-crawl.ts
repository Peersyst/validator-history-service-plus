import { Agent, request, type Dispatcher } from 'undici';
import { Result } from '@vhs-plus/domain';
import { parseCrawlResponse } from './crawl-response.ts';
import { hostForUrl } from '../ip.ts';
import { dumpResponseBody, readBoundedResponseBody } from '../response-body.ts';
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
export function createCrawlFetcherHandle(
    opts: { readonly timeoutMs?: number; readonly dispatcher?: Dispatcher } = {},
): CrawlFetcherHandle {
    // `dispatcher` is a test seam: production leaves it unset so the self-signed-cert Agent is built.
    const { httpGet, close } = createDefaultHttpGet(opts.dispatcher);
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
                    return { ok: true, node, peerPort: candidate };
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

function createDefaultHttpGet(dispatcher?: Dispatcher): { readonly httpGet: HttpGet; close(): Promise<void> } {
    // rippled serves `/crawl` over HTTPS with a self-signed cert on the peer port, so TLS verification
    // is disabled on the owned Agent. A test may inject a mock dispatcher instead.
    const agent = dispatcher ?? new Agent({ connect: { rejectUnauthorized: false } });
    return {
        httpGet: async (url, signal) => {
            const response = await request(url, { dispatcher: agent, signal });
            // undici request() never follows redirects, so a non-2xx status (a 3xx redirect included)
            // is a hard failure here. Not following redirects is load-bearing for the IP blocklist: it
            // stops a malicious peer from 302-redirecting the crawl to a private address the blocklist
            // never saw.
            if (response.statusCode < 200 || response.statusCode >= 300) {
                await dumpResponseBody(response.body);
                throw new Error(`crawl http ${response.statusCode}`);
            }
            // Cheap precheck: reject an over-cap body announced by content-length before buffering it.
            const contentLength = response.headers['content-length'];
            if (typeof contentLength === 'string' && Number(contentLength) > MAX_CRAWL_RESPONSE_BYTES) {
                await dumpResponseBody(response.body);
                throw new Error('crawl response body too large');
            }
            // The HttpGet seam is throw-based; callers map a thrown error to { ok: false }.
            const body = await readBoundedResponseBody(response.body, MAX_CRAWL_RESPONSE_BYTES);
            if (Result.isError(body)) {
                throw new Error(
                    body.error.kind === 'too_large' ? 'crawl response body too large' : String(body.error.cause),
                );
            }
            return JSON.parse(body.value.toString('utf8'));
        },
        async close() {
            await agent.close();
        },
    };
}
