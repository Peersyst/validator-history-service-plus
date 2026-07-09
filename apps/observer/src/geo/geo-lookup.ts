import { AddressNotFoundError, WebServiceClient, type City } from '@maxmind/geoip2-node';

/** One resolved location. `lat`/`lon` are always present (the adapter only emits `found` with both). */
export interface GeoReading {
    readonly lat: number;
    readonly lon: number;
    readonly country: string | null;
    readonly countryCode: string | null;
    readonly region: string | null;
    readonly regionCode: string | null;
}

/**
 * Discriminated so the worker routes a definitive "no location" (permanent fact about the IP: back off
 * for the staleness window, no diagnostic) differently from a service/credential/data failure (may mean
 * geo is broken for every node: raise a diagnostic). A single `| null` cannot express that distinction.
 */
export type GeoLookupResult =
    | { readonly kind: 'found'; readonly reading: GeoReading }
    | { readonly kind: 'not-found' }
    | { readonly kind: 'error'; readonly message: string };

export interface GeoLookup {
    lookup(ip: string): Promise<GeoLookupResult>;
}

export interface MaxmindGeoLookupOptions {
    readonly user: string;
    readonly key: string;
    readonly timeoutMs: number;
    // Test seam. Defaults to a real WebServiceClient over the free GeoLite2 host 'geolite.info'.
    readonly clientImpl?: { city(ip: string): Promise<City> };
}

// MaxMind's WebServiceClient rejects with an object carrying a `code`; these two codes are permanent
// facts about the IP (absent from the DB, or a reserved/private range), never a service failure. Every
// other code (NETWORK_TIMEOUT, FETCH_ERROR, SERVER_ERROR, HTTP_STATUS_CODE_ERROR, INVALID_RESPONSE_BODY,
// AUTHORIZATION_INVALID, INSUFFICIENT_FUNDS, IP_ADDRESS_INVALID, ...) can mean geo is down for every
// node, so it surfaces as `error` and the worker raises a diagnostic.
const NOT_FOUND_CODES = new Set(['IP_ADDRESS_NOT_FOUND', 'IP_ADDRESS_RESERVED']);

/** Build a {@link GeoLookup} backed by the MaxMind GeoLite2 web service (or an injected client seam). */
export function createMaxmindGeoLookup(opts: MaxmindGeoLookupOptions): GeoLookup {
    const client =
        opts.clientImpl ?? new WebServiceClient(opts.user, opts.key, { host: 'geolite.info', timeout: opts.timeoutMs });

    return {
        async lookup(ip: string): Promise<GeoLookupResult> {
            let resp: City;
            try {
                resp = await client.city(ip);
            } catch (err: unknown) {
                if (isNotFoundError(err)) {
                    return { kind: 'not-found' };
                }
                return { kind: 'error', message: errorMessage(err) };
            }
            return mapCity(resp);
        },
    };
}

/** Project a MaxMind `City` response to a result. Missing lat or lon is a definitive not-found, not an error. */
function mapCity(resp: City): GeoLookupResult {
    const lat = resp.location?.latitude;
    const lon = resp.location?.longitude;
    if (lat === undefined || lon === undefined) {
        return { kind: 'not-found' };
    }
    // The last subdivision is the most specific (e.g. state within country), matching the reference service.
    const subdivision =
        resp.subdivisions && resp.subdivisions.length > 0
            ? resp.subdivisions[resp.subdivisions.length - 1]
            : undefined;
    return {
        kind: 'found',
        reading: {
            lat,
            lon,
            country: resp.country?.names?.en ?? null,
            countryCode: resp.country?.isoCode ?? null,
            region: subdivision?.names?.en ?? null,
            regionCode: subdivision?.isoCode ?? null,
        },
    };
}

function isNotFoundError(err: unknown): boolean {
    if (err instanceof AddressNotFoundError) {
        return true;
    }
    const code = readStringField(err, 'code');
    return code !== null && NOT_FOUND_CODES.has(code);
}

function errorMessage(err: unknown): string {
    return readStringField(err, 'error') ?? readStringField(err, 'message') ?? String(err);
}

function readStringField(err: unknown, field: string): string | null {
    if (err !== null && typeof err === 'object') {
        const value = (err as Record<string, unknown>)[field];
        if (typeof value === 'string') {
            return value;
        }
    }
    return null;
}
