import { describe, expect, it } from '@jest/globals';
import { createIpwhoisGeoLookup } from '../../src/geo/geo-lookup.ts';

function lookupWith(result: unknown) {
    return createIpwhoisGeoLookup({
        timeoutMs: 1000,
        fetchImpl: async () => new Response(JSON.stringify(result), { status: 200 }),
    });
}

describe('createIpwhoisGeoLookup', () => {
    it('maps a found reading with lat, lon, country, country code, region, and region code', async () => {
        const lookup = lookupWith({
            success: true,
            latitude: 45.52,
            longitude: -122.68,
            country: 'United States',
            country_code: 'US',
            region: 'Oregon',
            region_code: 'OR',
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
                regionCode: 'OR',
            },
        });
    });

    it('requests only API response fields, excluding metadata synthesized by the old client', async () => {
        let requestedUrl = '';
        const lookup = createIpwhoisGeoLookup({
            timeoutMs: 1000,
            fetchImpl: async (url) => {
                requestedUrl = url;
                return new Response(JSON.stringify({ success: true, latitude: 1, longitude: 2 }));
            },
        });

        await lookup.lookup('1.2.3.4');

        const fields = new URL(requestedUrl).searchParams.get('fields');
        expect(fields).not.toContain('http_status');
        expect(fields).not.toContain('retry_after');
    });

    it('nulls out country and region fields ipwho.is did not resolve', async () => {
        const lookup = lookupWith({
            success: true,
            latitude: 1,
            longitude: 2,
            country: '',
            region: '',
        });

        expect(await lookup.lookup('1.2.3.4')).toEqual({
            kind: 'found',
            reading: { lat: 1, lon: 2, country: null, countryCode: null, region: null, regionCode: null },
        });
    });

    it('returns not-found when latitude is absent', async () => {
        const lookup = lookupWith({ success: true, longitude: 2, country: 'US', country_code: 'US' });
        expect(await lookup.lookup('1.2.3.4')).toEqual({ kind: 'not-found' });
    });

    it('returns not-found when longitude is absent', async () => {
        const lookup = lookupWith({ success: true, latitude: 1, country: 'US', country_code: 'US' });
        expect(await lookup.lookup('1.2.3.4')).toEqual({ kind: 'not-found' });
    });

    it.each(['Reserved range', 'Private range'])('returns not-found for a permanent %s response', async (message) => {
        const lookup = lookupWith({ success: false, message, error_type: 'api' });
        expect(await lookup.lookup('10.0.0.1')).toEqual({ kind: 'not-found' });
    });

    it('returns error for an invalid IP response', async () => {
        const lookup = lookupWith({ success: false, message: 'Invalid IP address', error_type: 'api' });
        expect(await lookup.lookup('not-an-ip')).toEqual({ kind: 'error', message: 'Invalid IP address' });
    });

    it('preserves a 429 API message and enriches it with the Retry-After header', async () => {
        const lookup = createIpwhoisGeoLookup({
            timeoutMs: 1000,
            fetchImpl: async () =>
                new Response(JSON.stringify({ success: false, message: 'Rate limit exceeded', error_type: 'api' }), {
                    status: 429,
                    headers: { 'retry-after': '120' },
                }),
        });

        expect(await lookup.lookup('1.2.3.4')).toEqual({ kind: 'error', message: 'Rate limit exceeded; retry_after=120' });
    });

    it('returns a stable HTTP error when a non-2xx body is empty or invalid', async () => {
        const lookup = createIpwhoisGeoLookup({
            timeoutMs: 1000,
            fetchImpl: async () => new Response('', { status: 500 }),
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
                controller.enqueue(new TextEncoder().encode('{"success":false,"message":"upstream exploded"}'));
            },
            cancel() {
                bodyCancelled = true;
            },
        });
        const lookup = createIpwhoisGeoLookup({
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

    it('returns error for a network failure response', async () => {
        const lookup = lookupWith({ success: false, message: 'Network error: timeout', error_type: 'network' });
        expect(await lookup.lookup('1.2.3.4')).toEqual({ kind: 'error', message: 'Network error: timeout' });
    });

    it('cancels native fetch through the caller signal without returning a lookup error', async () => {
        const controller = new AbortController();
        let fetchSignal: AbortSignal | undefined;
        const lookup = createIpwhoisGeoLookup({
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
                controller.enqueue(new TextEncoder().encode('{"success":true,"latitude":1,"longitude":2}'));
            },
            cancel() {
                bodyCancelled = true;
            },
        });
        const lookup = createIpwhoisGeoLookup({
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
