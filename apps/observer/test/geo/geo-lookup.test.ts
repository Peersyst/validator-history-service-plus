import { describe, expect, it } from '@jest/globals';
import { AddressNotFoundError, type City } from '@maxmind/geoip2-node';
import { createMaxmindGeoLookup } from '../../src/geo/geo-lookup.ts';

// A minimal City-shaped response. The adapter only reads location lat/lon, country names.en + isoCode,
// and the last subdivision's names.en + isoCode, so the fixture only needs those fields.
function fakeCity(over: Partial<{
    lat: number | undefined;
    lon: number | undefined;
    country: string | undefined;
    countryCode: string | undefined;
    subdivisions: ReadonlyArray<{ names?: { en?: string }; isoCode?: string }>;
}> = {}): City {
    return {
        location: over.lat === undefined && over.lon === undefined ? undefined : { latitude: over.lat, longitude: over.lon },
        country: { names: { en: over.country }, isoCode: over.countryCode },
        subdivisions: over.subdivisions,
    } as unknown as City;
}

function lookupWith(city: (ip: string) => Promise<City>) {
    return createMaxmindGeoLookup({ user: 'u', key: 'k', timeoutMs: 1000, clientImpl: { city } });
}

describe('createMaxmindGeoLookup', () => {
    it('maps a found reading with lat, lon, country, country code, region, and region code', async () => {
        const lookup = lookupWith(async () =>
            fakeCity({
                lat: 45.52,
                lon: -122.68,
                country: 'United States',
                countryCode: 'US',
                subdivisions: [
                    { names: { en: 'Ignored parent' }, isoCode: 'XX' },
                    { names: { en: 'Oregon' }, isoCode: 'OR' },
                ],
            }),
        );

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

    it('nulls out country and region fields MaxMind did not resolve', async () => {
        const lookup = lookupWith(async () => fakeCity({ lat: 1, lon: 2 }));
        const result = await lookup.lookup('1.2.3.4');
        expect(result).toEqual({
            kind: 'found',
            reading: { lat: 1, lon: 2, country: null, countryCode: null, region: null, regionCode: null },
        });
    });

    it('returns not-found when latitude is absent', async () => {
        const lookup = lookupWith(async () => fakeCity({ lon: 2, country: 'US', countryCode: 'US' }));
        expect(await lookup.lookup('1.2.3.4')).toEqual({ kind: 'not-found' });
    });

    it('returns not-found when longitude is absent', async () => {
        const lookup = lookupWith(async () => fakeCity({ lat: 1, country: 'US', countryCode: 'US' }));
        expect(await lookup.lookup('1.2.3.4')).toEqual({ kind: 'not-found' });
    });

    it('returns not-found for an IP_ADDRESS_NOT_FOUND error', async () => {
        const lookup = lookupWith(async () => {
            throw { code: 'IP_ADDRESS_NOT_FOUND', error: 'The address 1.2.3.4 is not in the database.' };
        });
        expect(await lookup.lookup('1.2.3.4')).toEqual({ kind: 'not-found' });
    });

    it('returns not-found for an IP_ADDRESS_RESERVED error', async () => {
        const lookup = lookupWith(async () => {
            throw { code: 'IP_ADDRESS_RESERVED', error: 'The address 10.0.0.1 is reserved.' };
        });
        expect(await lookup.lookup('10.0.0.1')).toEqual({ kind: 'not-found' });
    });

    it('returns not-found for a thrown AddressNotFoundError instance', async () => {
        const lookup = lookupWith(async () => {
            throw new AddressNotFoundError('not found');
        });
        expect(await lookup.lookup('1.2.3.4')).toEqual({ kind: 'not-found' });
    });

    it.each([
        ['NETWORK_TIMEOUT', 'the request timed out'],
        ['FETCH_ERROR', 'fetch failed'],
        ['SERVER_ERROR', 'server error'],
        ['HTTP_STATUS_CODE_ERROR', 'unexpected status'],
        ['INVALID_RESPONSE_BODY', 'bad body'],
        ['AUTHORIZATION_INVALID', 'bad credentials'],
        ['INSUFFICIENT_FUNDS', 'out of credits'],
        ['IP_ADDRESS_INVALID', 'not an ip'],
    ])('returns error for a %s failure', async (code, message) => {
        const lookup = lookupWith(async () => {
            throw { code, error: message };
        });
        expect(await lookup.lookup('1.2.3.4')).toEqual({ kind: 'error', message });
    });

    it('returns error with the exception message for an unknown thrown Error', async () => {
        const lookup = lookupWith(async () => {
            throw new Error('kaboom');
        });
        expect(await lookup.lookup('1.2.3.4')).toEqual({ kind: 'error', message: 'kaboom' });
    });
});
