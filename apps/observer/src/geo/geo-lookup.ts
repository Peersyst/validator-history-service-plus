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
 * Discriminated so the worker separates a definitive no-location result, caller cancellation, and
 * service/data failures. Cancellation never becomes a false lookup diagnostic or backoff stamp.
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

/** External GeoIP lookup seam consumed by the refresh worker. */
export interface GeoLookup {
    lookup(ip: string, opts?: GeoLookupOptions): Promise<GeoLookupResult>;
}

/** Native-fetch seam used by the ipwho.is adapter. */
export type GeoFetch = (url: string, opts: { readonly signal: AbortSignal }) => Promise<Response>;

/** Construction options for the bounded, cancellable ipwho.is adapter. */
export interface IpwhoisGeoLookupOptions {
    readonly timeoutMs: number;
    readonly maxResponseBytes?: number;
    readonly fetchImpl?: GeoFetch;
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
const DEFAULT_MAX_RESPONSE_BYTES = 64 * 1024;

type BoundedTextResult =
    | { readonly kind: 'ok'; readonly text: string }
    | { readonly kind: 'too-large' }
    | { readonly kind: 'missing-body' };

interface IpwhoisHttpMetadata {
    readonly ok: boolean;
    readonly status: number;
    readonly retryAfter: string | null;
}

/** Build a {@link GeoLookup} backed by the loginless ipwho.is HTTPS endpoint. */
export function createIpwhoisGeoLookup(opts: IpwhoisGeoLookupOptions): GeoLookup {
    const fetchImpl: GeoFetch = opts.fetchImpl ?? ((url, init) => fetch(url, { signal: init.signal }));
    const maxResponseBytes = opts.maxResponseBytes ?? DEFAULT_MAX_RESPONSE_BYTES;

    return {
        async lookup(ip: string, lookupOpts?: GeoLookupOptions): Promise<GeoLookupResult> {
            const callerSignal = lookupOpts?.signal;
            if (isSignalAborted(callerSignal)) {
                return { kind: 'cancelled' };
            }

            const timeoutSignal = AbortSignal.timeout(opts.timeoutMs);
            const signal = callerSignal === undefined ? timeoutSignal : AbortSignal.any([callerSignal, timeoutSignal]);
            try {
                const response = await fetchImpl(ipwhoisUrl(ip), { signal });
                const body = await readBoundedText(response, maxResponseBytes);
                if (body.kind === 'too-large') {
                    return { kind: 'error', message: 'Geo lookup response is too large' };
                }
                if (body.kind === 'missing-body') {
                    return response.ok
                        ? { kind: 'error', message: 'Geo lookup response body is missing' }
                        : httpFailure(response.status);
                }
                return parseIpwhoisJson(body.text, {
                    ok: response.ok,
                    status: response.status,
                    retryAfter: optionalString(response.headers.get('retry-after')),
                });
            } catch {
                if (isSignalAborted(callerSignal)) {
                    return { kind: 'cancelled' };
                }
                if (timeoutSignal.aborted) {
                    return { kind: 'error', message: 'Geo lookup timed out' };
                }
                return { kind: 'error', message: 'Geo lookup request failed' };
            }
        },
    };
}

function ipwhoisUrl(ip: string): string {
    const url = new URL(`https://ipwho.is/${encodeURIComponent(ip)}`);
    url.searchParams.set('fields', IPWHOIS_FIELDS.join(','));
    return url.toString();
}

async function cancelResponseBody(response: Response): Promise<void> {
    try {
        await response.body?.cancel();
    } catch {
        // The response is already being rejected. Body cancellation is only connection cleanup.
    }
}

async function readBoundedText(response: Response, maxBytes: number): Promise<BoundedTextResult> {
    const declaredBytes = Number(response.headers.get('content-length'));
    if (Number.isFinite(declaredBytes) && declaredBytes > maxBytes) {
        await cancelResponseBody(response);
        return { kind: 'too-large' };
    }
    if (response.body === null) {
        return { kind: 'missing-body' };
    }

    const reader = response.body.getReader();
    const chunks: Uint8Array[] = [];
    let totalBytes = 0;
    try {
        while (true) {
            const chunk = await reader.read();
            if (chunk.done) {
                break;
            }
            totalBytes += chunk.value.byteLength;
            if (totalBytes > maxBytes) {
                await reader.cancel();
                return { kind: 'too-large' };
            }
            chunks.push(chunk.value);
        }
    } finally {
        reader.releaseLock();
    }

    return { kind: 'ok', text: Buffer.concat(chunks.map((chunk) => Buffer.from(chunk)), totalBytes).toString('utf8') };
}

function parseIpwhoisJson(json: string, http: IpwhoisHttpMetadata): GeoLookupResult {
    let parsed: unknown;
    try {
        parsed = JSON.parse(json);
    } catch {
        return http.ok ? { kind: 'error', message: 'Geo lookup response is not valid JSON' } : httpFailure(http.status);
    }

    const root = parseIpwhoisRoot(parsed);
    if (root === null) {
        return http.ok ? { kind: 'error', message: 'Geo lookup response is invalid' } : httpFailure(http.status);
    }
    if (!http.ok) {
        return optionalString(root.message) === null ? httpFailure(http.status) : mapIpwhoisError(root, http);
    }
    if (root.success === false) {
        return mapIpwhoisError(root, http);
    }
    if (root.success !== true) {
        return { kind: 'error', message: 'Geo lookup response is invalid' };
    }
    return mapIpwhoisSuccess(root);
}

function parseIpwhoisRoot(value: unknown): Readonly<Record<string, unknown>> | null {
    if (typeof value !== 'object' || value === null || Array.isArray(value)) {
        return null;
    }
    // SAFETY: the object/null/array checks establish a plain property bag; every property remains unknown.
    return value as Readonly<Record<string, unknown>>;
}

function mapIpwhoisError(root: Readonly<Record<string, unknown>>, http: IpwhoisHttpMetadata): GeoLookupResult {
    const message = optionalString(root.message) ?? 'Geo lookup failed';
    const normalized = message.toLowerCase();
    if (normalized.includes('reserved range') || normalized.includes('private range')) {
        return { kind: 'not-found' };
    }
    if (http.status === 429 && http.retryAfter !== null) {
        return { kind: 'error', message: `${message}; retry_after=${http.retryAfter}` };
    }
    return { kind: 'error', message };
}

function httpFailure(status: number): GeoLookupResult {
    return { kind: 'error', message: `Geo lookup failed with HTTP ${status}` };
}

function mapIpwhoisSuccess(root: Readonly<Record<string, unknown>>): GeoLookupResult {
    const lat = root.latitude;
    const lon = root.longitude;
    if (!isFiniteNumber(lat) || !isFiniteNumber(lon)) {
        return { kind: 'not-found' };
    }
    return {
        kind: 'found',
        reading: {
            lat,
            lon,
            country: optionalString(root.country),
            countryCode: optionalString(root.country_code),
            region: optionalString(root.region),
            regionCode: optionalString(root.region_code),
        },
    };
}

function isFiniteNumber(value: unknown): value is number {
    return typeof value === 'number' && Number.isFinite(value);
}

function isSignalAborted(signal: AbortSignal | undefined): boolean {
    return signal?.aborted === true;
}

function optionalString(value: unknown): string | null {
    return typeof value === 'string' && value.trim() !== '' ? value : null;
}
