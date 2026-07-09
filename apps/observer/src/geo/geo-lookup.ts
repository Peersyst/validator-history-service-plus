import { IPWhois, type IpwhoisError, type IpwhoisResult, type IpwhoisSuccess } from 'ipwhois-node';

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
 * for the staleness window, no diagnostic) differently from a service/data failure (may mean geo is
 * broken for every node: raise a diagnostic). A single `| null` cannot express that distinction.
 */
export type GeoLookupResult =
    | { readonly kind: 'found'; readonly reading: GeoReading }
    | { readonly kind: 'not-found' }
    | { readonly kind: 'error'; readonly message: string };

export interface GeoLookup {
    lookup(ip: string): Promise<GeoLookupResult>;
}

interface IpwhoisClient {
    lookup(ip: string): Promise<IpwhoisResult>;
}

export interface IpwhoisGeoLookupOptions {
    readonly timeoutMs: number;
    // Test seam. Defaults to the official ipwhois-node client over https://ipwho.is.
    readonly clientImpl?: IpwhoisClient;
}

const IPWHOIS_FIELDS = [
    'success',
    'message',
    'latitude',
    'longitude',
    'country',
    'country_code',
    'region',
    'region_code',
] as const;

/** Build a {@link GeoLookup} backed by the loginless ipwho.is free endpoint. */
export function createIpwhoisGeoLookup(opts: IpwhoisGeoLookupOptions): GeoLookup {
    const client = opts.clientImpl ?? new IPWhois(null, { timeout: opts.timeoutMs, fields: IPWHOIS_FIELDS });

    return {
        async lookup(ip: string): Promise<GeoLookupResult> {
            return mapIpwhoisResult(await client.lookup(ip));
        },
    };
}

function mapIpwhoisResult(resp: IpwhoisResult): GeoLookupResult {
    if (!resp.success) {
        if (isIpwhoisNotFound(resp)) {
            return { kind: 'not-found' };
        }
        return { kind: 'error', message: ipwhoisErrorMessage(resp) };
    }
    return mapIpwhoisSuccess(resp);
}

function mapIpwhoisSuccess(resp: IpwhoisSuccess): GeoLookupResult {
    const lat = resp.latitude;
    const lon = resp.longitude;
    if (!isFiniteNumber(lat) || !isFiniteNumber(lon)) {
        return { kind: 'not-found' };
    }
    return {
        kind: 'found',
        reading: {
            lat,
            lon,
            country: optionalString(resp.country),
            countryCode: optionalString(resp.country_code),
            region: optionalString(resp.region),
            regionCode: optionalString(resp.region_code),
        },
    };
}

function isIpwhoisNotFound(resp: IpwhoisError): boolean {
    const message = resp.message.toLowerCase();
    return message.includes('reserved range') || message.includes('private range');
}

function ipwhoisErrorMessage(resp: IpwhoisError): string {
    if (resp.http_status === 429 && resp.retry_after !== undefined) {
        return `${resp.message}; retry_after=${resp.retry_after}`;
    }
    return resp.message;
}

function isFiniteNumber(value: unknown): value is number {
    return typeof value === 'number' && Number.isFinite(value);
}

function optionalString(value: unknown): string | null {
    return typeof value === 'string' && value.trim() !== '' ? value : null;
}
