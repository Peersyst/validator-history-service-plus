import { Agent } from 'undici';
import { parseCrawlResponse } from './crawl-response.ts';
import { hostForUrl } from './ip.ts';
import type { CrawlFetcher, CrawlFetchResult } from './types.ts';

/** Low-level HTTP GET seam: fetch a URL and return parsed JSON, or throw. Injected for testing. */
export type HttpGet = (url: string, signal: AbortSignal) => Promise<unknown>;

/** Current and legacy rippled peer-port defaults, tried in this order when a seed has no port. */
const DEFAULT_PORTS: readonly [number, number] = [2459, 51235];
const DEFAULT_TIMEOUT_MS = 6000;

/**
 * Build the production crawl fetcher. rippled serves `/crawl` over HTTPS with a self-signed cert on
 * the peer port, so TLS verification is disabled via an undici Agent. A port-less host is tried on
 * 2459 then 51235 (first success wins). An explicit port is used directly. A per-request timeout is
 * combined with the caller's signal so shutdown still cancels in-flight fetches.
 */
export function createCrawlFetcher(opts: { httpGet?: HttpGet; timeoutMs?: number } = {}): CrawlFetcher {
    const timeoutMs = opts.timeoutMs ?? DEFAULT_TIMEOUT_MS;
    const httpGet = opts.httpGet ?? defaultHttpGet();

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

function defaultHttpGet(): HttpGet {
    const dispatcher = new Agent({ connect: { rejectUnauthorized: false } });
    return async (url, signal) => {
        // Node's global fetch accepts an undici `dispatcher` at runtime, but the global RequestInit
        // type carries it via the @types/node-bundled undici-types, which version-skews against the
        // installed undici Agent. Cast through unknown to bridge the two Dispatcher declarations.
        const response = await fetch(url, { dispatcher, signal } as unknown as RequestInit);
        if (!response.ok) {
            throw new Error(`crawl http ${response.status}`);
        }
        return response.json();
    };
}
