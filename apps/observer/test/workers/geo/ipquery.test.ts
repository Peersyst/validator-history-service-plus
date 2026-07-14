import { describe, expect, it, jest } from '@jest/globals';
import { createIpqueryGeoLookup } from '../../../src/workers/geo/ipquery.ts';

function lookupWith(result: unknown) {
    return createIpqueryGeoLookup({
        timeoutMs: 1000,
        fetchImpl: async () => new Response(JSON.stringify(result), { status: 200 }),
    });
}

describe('createIpqueryGeoLookup', () => {
    it('maps a found reading from the nested location response', async () => {
        const lookup = lookupWith({
            ip: '1.2.3.4',
            location: {
                latitude: 45.52,
                longitude: -122.68,
                country: 'United States',
                country_code: 'US',
                state: 'Oregon',
            },
        });

        const result = await lookup.lookup('1.2.3.4');
        expect(result).toEqual({
            kind: 'found',
            reading: {
                lat: 45.52,
                lon: -122.68,
                country: 'United States',
                countryCode: 'US',
                region: 'Oregon',
                regionCode: null,
            },
        });
    });

    it('requests the encoded IP from api.ipquery.io without query parameters', async () => {
        let requestedUrl = '';
        const lookup = createIpqueryGeoLookup({
            timeoutMs: 1000,
            fetchImpl: async (url) => {
                requestedUrl = url;
                return new Response(JSON.stringify({ location: { latitude: 1, longitude: 2 } }));
            },
        });

        await lookup.lookup('2001:4860:4860::8888');

        expect(requestedUrl).toBe('https://api.ipquery.io/2001%3A4860%3A4860%3A%3A8888');
    });

    it('nulls out optional location fields ipquery.io did not resolve', async () => {
        const lookup = lookupWith({
            location: {
                latitude: 1,
                longitude: 2,
                country: '',
                country_code: ' ',
                state: '',
            },
        });

        expect(await lookup.lookup('1.2.3.4')).toEqual({
            kind: 'found',
            reading: { lat: 1, lon: 2, country: null, countryCode: null, region: null, regionCode: null },
        });
    });

    it('returns not-found when latitude is absent', async () => {
        const lookup = lookupWith({ location: { longitude: 2, country: 'United States', country_code: 'US' } });
        expect(await lookup.lookup('1.2.3.4')).toEqual({ kind: 'not-found' });
    });

    it('returns not-found when longitude is absent', async () => {
        const lookup = lookupWith({ location: { latitude: 1, country: 'United States', country_code: 'US' } });
        expect(await lookup.lookup('1.2.3.4')).toEqual({ kind: 'not-found' });
    });

    it('returns not-found when a coordinate is not finite', async () => {
        const lookup = createIpqueryGeoLookup({
            timeoutMs: 1000,
            fetchImpl: async () => new Response('{"location":{"latitude":1e400,"longitude":2}}'),
        });

        expect(await lookup.lookup('1.2.3.4')).toEqual({ kind: 'not-found' });
    });

    it('returns an error when a successful response is not valid JSON', async () => {
        const lookup = createIpqueryGeoLookup({
            timeoutMs: 1000,
            fetchImpl: async () => new Response('not-json'),
        });

        await expect(lookup.lookup('1.2.3.4')).resolves.toEqual({
            kind: 'error',
            message: 'Geo lookup response is not valid JSON',
        });
    });

    it.each([[], {}, { location: [] }])('returns an error for an invalid successful response %#', async (body) => {
        const lookup = lookupWith(body);
        await expect(lookup.lookup('1.2.3.4')).resolves.toEqual({
            kind: 'error',
            message: 'Geo lookup response is invalid',
        });
    });

    it.each(['Reserved range', 'Private range'])('returns not-found for a permanent %s response', async (message) => {
        const lookup = createIpqueryGeoLookup({
            timeoutMs: 1000,
            fetchImpl: async () => new Response(JSON.stringify({ message }), { status: 400 }),
        });

        expect(await lookup.lookup('10.0.0.1')).toEqual({ kind: 'not-found' });
    });

    it('returns a plain-text provider error for an invalid IP response', async () => {
        const lookup = createIpqueryGeoLookup({
            timeoutMs: 1000,
            fetchImpl: async () => new Response('Invalid IP address', { status: 404 }),
        });

        expect(await lookup.lookup('not-an-ip')).toEqual({ kind: 'error', message: 'Invalid IP address' });
    });

    it('preserves a 429 API message and enriches it with the Retry-After header', async () => {
        const lookup = createIpqueryGeoLookup({
            timeoutMs: 1000,
            fetchImpl: async () =>
                new Response(JSON.stringify({ error: 'Rate limit exceeded' }), {
                    status: 429,
                    headers: { 'retry-after': '120' },
                }),
        });

        expect(await lookup.lookup('1.2.3.4')).toEqual({
            kind: 'error',
            message: 'Rate limit exceeded; retry_after=120',
        });
    });

    it('returns a stable HTTP error when a non-2xx body has no provider message', async () => {
        const lookup = createIpqueryGeoLookup({
            timeoutMs: 1000,
            fetchImpl: async () => new Response('{}', { status: 500 }),
        });

        await expect(lookup.lookup('1.2.3.4')).resolves.toEqual({
            kind: 'error',
            message: 'Geo lookup failed with HTTP 500',
        });
    });

    it('cancels an oversized non-2xx response body', async () => {
        let bodyCancelled = false;
        const body = new ReadableStream<Uint8Array>({
            start(controller) {
                controller.enqueue(new TextEncoder().encode('{"error":"upstream exploded"}'));
            },
            cancel() {
                bodyCancelled = true;
            },
        });
        const lookup = createIpqueryGeoLookup({
            timeoutMs: 1000,
            maxResponseBytes: 8,
            fetchImpl: async () => new Response(body, { status: 503 }),
        });

        await expect(lookup.lookup('1.2.3.4')).resolves.toEqual({
            kind: 'error',
            message: 'Geo lookup response is too large',
        });
        expect(bodyCancelled).toBe(true);
    });

    it('returns error when the request fails', async () => {
        const lookup = createIpqueryGeoLookup({
            timeoutMs: 1000,
            fetchImpl: async () => {
                throw new Error('network failed');
            },
        });

        expect(await lookup.lookup('1.2.3.4')).toEqual({ kind: 'error', message: 'Geo lookup request failed' });
    });

    it('returns cancelled without fetching when the caller signal is already aborted', async () => {
        const controller = new AbortController();
        controller.abort(new Error('shutdown'));
        let fetchCalls = 0;
        const lookup = createIpqueryGeoLookup({
            timeoutMs: 1000,
            fetchImpl: async () => {
                fetchCalls += 1;
                return new Response('{}');
            },
        });

        await expect(lookup.lookup('1.2.3.4', { signal: controller.signal })).resolves.toEqual({ kind: 'cancelled' });
        expect(fetchCalls).toBe(0);
    });

    it('classifies an expired service timeout as a lookup error', async () => {
        jest.useFakeTimers();
        try {
            const lookup = createIpqueryGeoLookup({
                timeoutMs: 25,
                fetchImpl: async (_url, opts) =>
                    new Promise<Response>((_resolve, reject) => {
                        opts.signal.addEventListener('abort', () => reject(opts.signal.reason), { once: true });
                    }),
            });

            const result = lookup.lookup('1.2.3.4');
            await jest.advanceTimersByTimeAsync(25);

            await expect(result).resolves.toEqual({ kind: 'error', message: 'Geo lookup timed out' });
        } finally {
            jest.useRealTimers();
        }
    });

    it('cancels native fetch through the caller signal without returning a lookup error', async () => {
        const controller = new AbortController();
        let fetchSignal: AbortSignal | undefined;
        const lookup = createIpqueryGeoLookup({
            timeoutMs: 1000,
            fetchImpl: async (_url, opts) => {
                fetchSignal = opts.signal;
                return new Promise<Response>((_resolve, reject) => {
                    opts.signal.addEventListener('abort', () => reject(opts.signal.reason), { once: true });
                });
            },
        });

        const result = lookup.lookup('1.2.3.4', { signal: controller.signal });
        controller.abort(new Error('shutdown'));

        await expect(result).resolves.toEqual({ kind: 'cancelled' });
        expect(fetchSignal?.aborted).toBe(true);
    });

    it('rejects an oversized response body before parsing it', async () => {
        let bodyCancelled = false;
        const body = new ReadableStream<Uint8Array>({
            start(controller) {
                controller.enqueue(new TextEncoder().encode('{"location":{"latitude":1,"longitude":2}}'));
            },
            cancel() {
                bodyCancelled = true;
            },
        });
        const lookup = createIpqueryGeoLookup({
            timeoutMs: 1000,
            maxResponseBytes: 8,
            fetchImpl: async () => new Response(body),
        });

        await expect(lookup.lookup('1.2.3.4')).resolves.toEqual({
            kind: 'error',
            message: 'Geo lookup response is too large',
        });
        expect(bodyCancelled).toBe(true);
    });
});
