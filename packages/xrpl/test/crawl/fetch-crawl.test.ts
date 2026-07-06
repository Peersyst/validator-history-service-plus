import { describe, expect, it } from '@jest/globals';
import {
    createCrawlFetcher,
    createCrawlFetcherHandle,
    readCrawlResponseJson,
    type HttpGet,
} from '../../src/crawl/fetch-crawl.ts';

const validBody = {
    server: { pubkey_node: 'nX', complete_ledgers: '1-2' },
    overlay: { active: [] },
};

describe('createCrawlFetcher', () => {
    it('uses the advertised port directly without guessing', async () => {
        const calls: string[] = [];
        const httpGet: HttpGet = async (url) => {
            calls.push(url);
            return validBody;
        };
        const fetcher = createCrawlFetcher({ httpGet });
        const res = await fetcher('host', 51235, new AbortController().signal);
        expect(res.ok).toBe(true);
        expect(calls).toEqual(['https://host:51235/crawl']);
    });

    it('brackets an IPv6 host in the request URL', async () => {
        const calls: string[] = [];
        const httpGet: HttpGet = async (url) => {
            calls.push(url);
            return validBody;
        };
        const fetcher = createCrawlFetcher({ httpGet });
        const res = await fetcher('2606:4700:4700::1111', 51235, new AbortController().signal);
        expect(res.ok).toBe(true);
        expect(calls).toEqual(['https://[2606:4700:4700::1111]:51235/crawl']);
    });

    it('guesses 2459 then falls back to 51235 for a port-less seed', async () => {
        const calls: string[] = [];
        const httpGet: HttpGet = async (url) => {
            calls.push(url);
            if (url.includes(':2459')) {
                throw new Error('refused');
            }
            return validBody;
        };
        const fetcher = createCrawlFetcher({ httpGet });
        const res = await fetcher('host', undefined, new AbortController().signal);
        expect(res.ok).toBe(true);
        expect(calls).toEqual(['https://host:2459/crawl', 'https://host:51235/crawl']);
    });

    it('returns error when all attempts fail with non-timeout errors', async () => {
        const httpGet: HttpGet = async () => {
            throw new Error('refused');
        };
        const fetcher = createCrawlFetcher({ httpGet });
        const res = await fetcher('host', undefined, new AbortController().signal);
        expect(res).toEqual({ ok: false, reason: 'error' });
    });

    it('rethrows an external (shutdown) abort instead of reporting it as a crawl timeout', async () => {
        const controller = new AbortController();
        controller.abort(new Error('shutting down'));
        const httpGet: HttpGet = async () => {
            // The composite signal is already aborted by the caller's signal, so the GET rejects.
            throw new Error('aborted');
        };
        const fetcher = createCrawlFetcher({ httpGet });
        // signal.aborted is true, so the loop rethrows rather than swallowing it as a failed attempt.
        await expect(fetcher('host', 51235, controller.signal)).rejects.toThrow('aborted');
    });

    it('reports a timeout when the per-request timeout fires and the caller signal stays clear', async () => {
        // The GET never resolves on its own; it rejects only when the composite (timeout) signal fires.
        const httpGet: HttpGet = (_url, signal) =>
            new Promise((_resolve, reject) => {
                signal.addEventListener('abort', () => reject(new Error('composite aborted')), { once: true });
            });
        const fetcher = createCrawlFetcher({ httpGet, timeoutMs: 5 });
        const res = await fetcher('host', 51235, new AbortController().signal);
        // timeout.aborted (not signal.aborted) drives sawTimeout, so the terminal reason is 'timeout'.
        expect(res).toEqual({ ok: false, reason: 'timeout' });
    });
});

describe('createCrawlFetcherHandle', () => {
    it('fails the attempt instead of following a redirect response', async () => {
        const realFetch = globalThis.fetch;
        globalThis.fetch = (async (_url: unknown, init?: RequestInit) => {
            if (init?.redirect === 'error') {
                // undici throws when the server answers a redirect and redirects are disallowed.
                throw new TypeError('fetch failed');
            }
            // Default redirect-following would land on the redirect target and read its body.
            return new Response(JSON.stringify(validBody));
        }) as typeof fetch;
        const handle = createCrawlFetcherHandle();
        try {
            const res = await handle.fetchCrawl('host', 51235, new AbortController().signal);
            expect(res).toEqual({ ok: false, reason: 'error' });
        } finally {
            globalThis.fetch = realFetch;
            await handle.close();
        }
    });
});

describe('readCrawlResponseJson', () => {
    it('parses a response body within the byte limit', async () => {
        const body = JSON.stringify(validBody);
        const response = new Response(body, { headers: { 'content-length': String(body.length) } });

        await expect(readCrawlResponseJson(response, 1024)).resolves.toEqual(validBody);
    });

    it('rejects a response when content-length is above the byte limit', async () => {
        let cancelled = false;
        const response = new Response(
            new ReadableStream({
                cancel() {
                    cancelled = true;
                },
            }),
            { headers: { 'content-length': '1025' } },
        );

        await expect(readCrawlResponseJson(response, 1024)).rejects.toThrow('crawl response body too large');
        expect(cancelled).toBe(true);
    });

    it('rejects a streamed response that crosses the byte limit', async () => {
        const body = JSON.stringify({ value: 'x'.repeat(1024) });
        const response = new Response(body, { headers: { 'content-length': '1' } });

        await expect(readCrawlResponseJson(response, 64)).rejects.toThrow('crawl response body too large');
    });
});
