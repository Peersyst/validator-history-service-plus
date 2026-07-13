/**
 * Primitive value parsers for raw JSON bodies returned by rippled endpoints.
 * rippled emits numeric metrics as strings and omits absent fields, so callers narrow
 * unknown values into typed-or-null here before building domain-facing records.
 * The same narrowing also serves records decoded from the XRPL binary codec, not only raw JSON bodies.
 */

export function asRecord(value: unknown): Record<string, unknown> | null {
    return typeof value === 'object' && value !== null && !Array.isArray(value)
        ? (value as Record<string, unknown>)
        : null;
}

export function toStringOrNull(value: unknown): string | null {
    return typeof value === 'string' ? value : null;
}

/**
 * Parse a JSON string into a plain object root. The discriminated rejection keeps the parse cause so
 * each caller maps it onto its own error family instead of re-rolling the JSON.parse boilerplate.
 */
export type JsonRecordParse =
    | { readonly kind: 'ok'; readonly record: Record<string, unknown> }
    | { readonly kind: 'invalid_json'; readonly cause: unknown }
    | { readonly kind: 'non_object' };

export function parseJsonRecord(json: string): JsonRecordParse {
    let parsed: unknown;
    try {
        parsed = JSON.parse(json);
    } catch (cause: unknown) {
        return { kind: 'invalid_json', cause };
    }
    const record = asRecord(parsed);
    return record === null ? { kind: 'non_object' } : { kind: 'ok', record };
}

/** Narrow to a non-empty string, rejecting empty strings and non-strings alike. */
export function toNonEmptyStringOrNull(value: unknown): string | null {
    return typeof value === 'string' && value.length > 0 ? value : null;
}

/**
 * Read a codec field as canonical upper-hex or null. rippled's binary codec renders blob fields as
 * hex strings; a field that is absent, non-string, non-hex, or odd-length byte count returns null so
 * downstream signature and identity checks reject it uniformly rather than trusting a partial value.
 */
export function readHexField(decoded: Record<string, unknown>, field: string): string | null {
    const value = decoded[field];
    if (typeof value !== 'string') {
        return null;
    }
    const normalized = value.toUpperCase();
    return /^[0-9A-F]+$/.test(normalized) && normalized.length % 2 === 0 ? normalized : null;
}

/**
 * Narrow to a readonly string array or null. A non-string entry invalidates the whole array (null),
 * it is never silently filtered out, so callers reject a partially-typed array rather than trusting
 * a subset of it.
 */
export function toStringArrayOrNull(value: unknown): readonly string[] | null {
    if (!Array.isArray(value)) {
        return null;
    }
    const strings = value.filter((entry): entry is string => typeof entry === 'string');
    return strings.length === value.length ? strings : null;
}

/** Parse the canonical decimal-string wire shape used by validation ledger indexes. */
export function toNonNegativeSafeIntegerDecimalOrNull(value: unknown): number | null {
    if (typeof value !== 'string' || !/^(0|[1-9]\d*)$/.test(value)) {
        return null;
    }
    const parsed = Number(value);
    return Number.isSafeInteger(parsed) ? parsed : null;
}

/** Parse the JSON-number wire shape used by ledger stream integer fields. */
export function toNonNegativeSafeIntegerNumberOrNull(value: unknown): number | null {
    return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0 ? value : null;
}

export function toNumberOrNull(value: unknown): number | null {
    if (typeof value === 'number') {
        return Number.isFinite(value) ? value : null;
    }
    if (typeof value === 'string' && value.trim() !== '') {
        const n = Number(value);
        return Number.isFinite(n) ? n : null;
    }
    return null;
}

/**
 * Coerce to a non-negative safe integer, rejecting fractional, negative, and unsafe magnitudes.
 * Ledger indexes and manifest sequences are counts that must never silently truncate or lose
 * precision, so a value that is not an exact non-negative safe integer returns null and the
 * downstream null handling rejects it uniformly.
 */
export function toUintOrNull(value: unknown): number | null {
    const n = toNumberOrNull(value);
    return n !== null && Number.isSafeInteger(n) && n >= 0 ? n : null;
}

/** Parse an integer number or decimal digit string into the valid TCP port range. */
export function toPortOrNull(value: unknown): number | null {
    const port =
        typeof value === 'number'
            ? value
            : typeof value === 'string' && /^\d+$/.test(value)
              ? Number(value)
              : null;
    return port !== null && Number.isSafeInteger(port) && port >= 1 && port <= 65535 ? port : null;
}
