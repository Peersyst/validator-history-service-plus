import { describe, expect, it } from '@jest/globals';
import { createCrawlFetcher, readCrawlResponseJson, type HttpGet } from '../../src/crawl/fetch-crawl.ts';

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
