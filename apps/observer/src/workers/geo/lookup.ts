/** One resolved location. `lat`/`lon` are always present when a lookup returns `found`. */
export interface GeoReading {
    readonly lat: number;
    readonly lon: number;
    readonly country: string | null;
    readonly countryCode: string | null;
    readonly region: string | null;
    readonly regionCode: string | null;
}

/**
 * Discriminated so the worker separates a definitive no-location result, caller cancellation, and
 * provider or data failures. Cancellation never becomes a false lookup diagnostic or backoff stamp.
 */
export type GeoLookupResult =
    | { readonly kind: 'found'; readonly reading: GeoReading }
    | { readonly kind: 'not-found' }
    | { readonly kind: 'cancelled' }
    | { readonly kind: 'error'; readonly message: string };

/** Cancellation options for one geo lookup. */
export interface GeoLookupOptions {
    readonly signal?: AbortSignal;
}

/** Geo lookup interface consumed by the refresh worker and implemented by providers. */
export interface GeoLookup {
    lookup(ip: string, opts?: GeoLookupOptions): Promise<GeoLookupResult>;
}
