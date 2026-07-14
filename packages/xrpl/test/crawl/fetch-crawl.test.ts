import { describe, expect, it } from '@jest/globals';
import { MockAgent, type Dispatcher } from 'undici';
import { createCrawlFetcher, createCrawlFetcherHandle, type HttpGet } from '../../src/crawl/fetch-crawl.ts';

const validBody = {
    server: { pubkey_node: 'nX', complete_ledgers: '1-2' },
    overlay: { active: [] },
};

function streamingDispatcher(args: { readonly chunks?: readonly Buffer[]; readonly error?: Error }): Dispatcher {
    return {
        dispatch(_options: Dispatcher.DispatchOptions, handler: Dispatcher.DispatchHandler) {
            queueMicrotask(() => {
                handler.onConnect?.(() => undefined);
                handler.onHeaders?.(200, [], () => undefined, 'OK');
                for (const chunk of args.chunks ?? []) {
                    handler.onData?.(chunk);
                }
                if (args.error === undefined) {
                    handler.onComplete?.([]);
                } else {
                    handler.onError?.(args.error);
                }
            });
            return true;
        },
        close: async () => undefined,
        destroy: async () => undefined,
    } as unknown as Dispatcher;
}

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

    it('surfaces the candidate port that answered', async () => {
        const httpGet: HttpGet = async (url) => {
            // 2459 refuses, so the answering port is the 51235 fallback.
            if (url.includes(':2459')) {
                throw new Error('refused');
            }
            return validBody;
        };
        const fetcher = createCrawlFetcher({ httpGet });
        const res = await fetcher('host', undefined, new AbortController().signal);
        expect(res).toMatchObject({ ok: true, peerPort: 51235 });
    });

    it('falls through to the next default port when a 2xx body is not a usable crawl', async () => {
        // A 2459 response that parses to null (unusable crawl body) must not short-circuit the loop:
        // the fetcher keeps guessing and succeeds on 51235, in that order.
        const calls: string[] = [];
        const httpGet: HttpGet = async (url) => {
            calls.push(url);
            return url.includes(':2459') ? {} : validBody;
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
        // The GET never resolves on its own. It rejects only when the composite (timeout) signal fires.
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

describe('createCrawlFetcherHandle default HTTP GET', () => {
    // The default implementation reads over an undici dispatcher. A MockAgent stands in for the peer
    // so status and body-bound handling can be exercised without a real socket. Bounded-read behavior
    // itself is pinned in response-body.test.ts.
    it('fails the attempt instead of following a redirect response', async () => {
        const mockAgent = new MockAgent();
        mockAgent.disableNetConnect();
        // undici request() does not follow redirects, so this 302 surfaces as a non-2xx status rather
        // than a fetch of the (private) redirect target the IP blocklist never saw.
        mockAgent
            .get('https://host:51235')
            .intercept({ path: '/crawl', method: 'GET' })
            .reply(302, '', { headers: { location: 'https://10.0.0.1/crawl' } });
        const handle = createCrawlFetcherHandle({ dispatcher: mockAgent });
        try {
            const res = await handle.fetchCrawl('host', 51235, new AbortController().signal);
            expect(res).toEqual({ ok: false, reason: 'error' });
        } finally {
            await handle.close();
        }
    });

    it('parses a 2xx crawl body into the node observation', async () => {
        const mockAgent = new MockAgent();
        mockAgent.disableNetConnect();
        mockAgent
            .get('https://host:51235')
            .intercept({ path: '/crawl', method: 'GET' })
            .reply(200, JSON.stringify(validBody), { headers: { 'content-type': 'application/json' } });
        const handle = createCrawlFetcherHandle({ dispatcher: mockAgent });
        try {
            const res = await handle.fetchCrawl('host', 51235, new AbortController().signal);
            expect(res.ok).toBe(true);
        } finally {
            await handle.close();
        }
    });

    it('fails the attempt when a bounded 2xx body is malformed JSON', async () => {
        const mockAgent = new MockAgent();
        mockAgent.disableNetConnect();
        mockAgent.get('https://host:51235').intercept({ path: '/crawl', method: 'GET' }).reply(200, '{');
        const handle = createCrawlFetcherHandle({ dispatcher: mockAgent });
        try {
            const res = await handle.fetchCrawl('host', 51235, new AbortController().signal);
            expect(res).toEqual({ ok: false, reason: 'error' });
        } finally {
            await handle.close();
        }
    });

    it('fails the attempt when content-length exceeds the byte cap', async () => {
        const mockAgent = new MockAgent();
        mockAgent.disableNetConnect();
        mockAgent
            .get('https://host:51235')
            .intercept({ path: '/crawl', method: 'GET' })
            .reply(200, JSON.stringify(validBody), {
                headers: { 'content-length': String(11 * 1024 * 1024) },
            });
        const handle = createCrawlFetcherHandle({ dispatcher: mockAgent });
        try {
            const res = await handle.fetchCrawl('host', 51235, new AbortController().signal);
            expect(res).toEqual({ ok: false, reason: 'error' });
        } finally {
            await handle.close();
        }
    });

    it('fails the attempt when a chunked body exceeds the byte cap without content-length', async () => {
        const handle = createCrawlFetcherHandle({
            dispatcher: streamingDispatcher({ chunks: [Buffer.alloc(10 * 1024 * 1024 + 1)] }),
        });
        try {
            await expect(handle.fetchCrawl('host', 51235, new AbortController().signal)).resolves.toEqual({
                ok: false,
                reason: 'error',
            });
        } finally {
            await handle.close();
        }
    });

    it('maps a response stream failure to a failed crawl attempt', async () => {
        const handle = createCrawlFetcherHandle({
            dispatcher: streamingDispatcher({ error: new Error('response stream failed') }),
        });
        try {
            await expect(handle.fetchCrawl('host', 51235, new AbortController().signal)).resolves.toEqual({
                ok: false,
                reason: 'error',
            });
        } finally {
            await handle.close();
        }
    });
});
