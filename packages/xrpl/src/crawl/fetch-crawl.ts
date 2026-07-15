import { Agent, request, type Dispatcher } from 'undici';
import { parseCrawlResponse } from './crawl-response.ts';
import { hostForUrl } from '../ip.ts';
import { validateAndReadBoundedResponseBody } from '../response-body.ts';
import { parseJsonRecord } from '../value-parsers.ts';
import type { CrawlFetcher, CrawlFetchResult } from './types.ts';

/** Low-level injectable HTTP getter: fetch a URL and return parsed JSON, or throw. */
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
    // `dispatcher` is injected for tests; production leaves it unset so the self-signed-cert Agent is built.
    const { httpGet, close } = createDefaultHttpGet(opts.dispatcher);
    return {
        fetchCrawl: createCrawlFetcher(
            opts.timeoutMs === undefined ? { httpGet } : { httpGet, timeoutMs: opts.timeoutMs },
        ),
        close,
    };
}

/**
 * Build a crawl fetcher around an injected HTTP getter. A port-less host is tried on 2459 then 51235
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
            // undici request() never follows redirects. The shared bounded-body envelope drains every
            // rejected response, while this adapter keeps crawl-specific throw-based error wording.
            const boundedBody = await validateAndReadBoundedResponseBody(response, MAX_CRAWL_RESPONSE_BYTES);
            if (boundedBody.kind === 'http_error') {
                throw new Error(`crawl http ${boundedBody.statusCode}`);
            }
            if (boundedBody.kind === 'too_large') {
                throw new Error('crawl response body too large');
            }
            if (boundedBody.kind === 'stream_error') {
                throw new Error(String(boundedBody.cause));
            }

            const parsed = parseJsonRecord(boundedBody.body.toString('utf8'));
            if (parsed.kind === 'invalid_json') {
                throw new Error('crawl response body is not valid JSON', { cause: parsed.cause });
            }
            if (parsed.kind === 'non_object') {
                throw new Error('crawl response body is not a JSON object');
            }
            return parsed.record;
        },
        async close() {
            await agent.close();
        },
    };
}
