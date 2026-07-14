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

/** Native-fetch seam used by the ipquery.io adapter. */
export type GeoFetch = (url: string, opts: { readonly signal: AbortSignal }) => Promise<Response>;

/** Construction options for the bounded, cancellable ipquery.io adapter. */
export interface IpqueryGeoLookupOptions {
    readonly timeoutMs: number;
    readonly maxResponseBytes?: number;
    readonly fetchImpl?: GeoFetch;
}

const DEFAULT_MAX_RESPONSE_BYTES = 64 * 1024;

type BoundedTextResult =
    | { readonly kind: 'ok'; readonly text: string }
    | { readonly kind: 'too-large' }
    | { readonly kind: 'missing-body' };

interface IpqueryHttpMetadata {
    readonly ok: boolean;
    readonly status: number;
    readonly retryAfter: string | null;
}

/** Build a {@link GeoLookup} backed by the loginless ipquery.io HTTPS endpoint. */
export function createIpqueryGeoLookup(opts: IpqueryGeoLookupOptions): GeoLookup {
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
                const response = await fetchImpl(ipqueryUrl(ip), { signal });
                const body = await readBoundedText(response, maxResponseBytes);
                if (body.kind === 'too-large') {
                    return { kind: 'error', message: 'Geo lookup response is too large' };
                }
                if (body.kind === 'missing-body') {
                    return response.ok
                        ? { kind: 'error', message: 'Geo lookup response body is missing' }
                        : httpFailure(response.status);
                }
                return parseIpqueryResponse(body.text, {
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

function ipqueryUrl(ip: string): string {
    return new URL(`https://api.ipquery.io/${encodeURIComponent(ip)}`).toString();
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

    return {
        kind: 'ok',
        text: Buffer.concat(
            chunks.map((chunk) => Buffer.from(chunk)),
            totalBytes,
        ).toString('utf8'),
    };
}

function parseIpqueryResponse(body: string, http: IpqueryHttpMetadata): GeoLookupResult {
    if (!http.ok) {
        const message = parseIpqueryErrorMessage(body);
        return message === null ? httpFailure(http.status) : mapIpqueryError(message, http);
    }

    let parsed: unknown;
    try {
        parsed = JSON.parse(body);
    } catch {
        return { kind: 'error', message: 'Geo lookup response is not valid JSON' };
    }

    const root = parseObject(parsed);
    if (root === null) {
        return { kind: 'error', message: 'Geo lookup response is invalid' };
    }
    const errorMessage = optionalString(root.message) ?? optionalString(root.error);
    if (errorMessage !== null) {
        return mapIpqueryError(errorMessage, http);
    }
    const location = parseObject(root.location);
    if (location === null) {
        return { kind: 'error', message: 'Geo lookup response is invalid' };
    }
    return mapIpquerySuccess(location);
}

function parseObject(value: unknown): Readonly<Record<string, unknown>> | null {
    if (typeof value !== 'object' || value === null || Array.isArray(value)) {
        return null;
    }
    return value as Readonly<Record<string, unknown>>;
}

function parseIpqueryErrorMessage(body: string): string | null {
    let parsed: unknown;
    try {
        parsed = JSON.parse(body);
    } catch {
        return optionalString(body);
    }

    const root = parseObject(parsed);
    return root === null ? null : (optionalString(root.message) ?? optionalString(root.error));
}

function mapIpqueryError(message: string, http: IpqueryHttpMetadata): GeoLookupResult {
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

function mapIpquerySuccess(location: Readonly<Record<string, unknown>>): GeoLookupResult {
    const lat = location.latitude;
    const lon = location.longitude;
    if (!isFiniteNumber(lat) || !isFiniteNumber(lon)) {
        return { kind: 'not-found' };
    }
    return {
        kind: 'found',
        reading: {
            lat,
            lon,
            country: optionalString(location.country),
            countryCode: optionalString(location.country_code),
            region: optionalString(location.state),
            regionCode: null,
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
