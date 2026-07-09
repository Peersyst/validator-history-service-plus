import { describe, expect, it } from '@jest/globals';
import type { IpwhoisResult } from 'ipwhois-node';
import { createIpwhoisGeoLookup } from '../../src/geo/geo-lookup.ts';

function lookupWith(result: IpwhoisResult) {
    return createIpwhoisGeoLookup({
        timeoutMs: 1000,
        clientImpl: {
            async lookup() {
                return result;
            },
        },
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

    it('returns error with retry hint for a rate limit response', async () => {
        const lookup = lookupWith({
            success: false,
            message: 'Rate limit exceeded',
            error_type: 'api',
            http_status: 429,
            retry_after: 120,
        });

        expect(await lookup.lookup('1.2.3.4')).toEqual({ kind: 'error', message: 'Rate limit exceeded; retry_after=120' });
    });

    it('returns error for a network failure response', async () => {
        const lookup = lookupWith({ success: false, message: 'Network error: timeout', error_type: 'network' });
        expect(await lookup.lookup('1.2.3.4')).toEqual({ kind: 'error', message: 'Network error: timeout' });
    });
});
