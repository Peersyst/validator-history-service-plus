/**
 * Primitive value parsers for raw JSON bodies returned by rippled endpoints.
 * rippled emits numeric metrics as strings and omits absent fields, so callers narrow
 * unknown values into typed-or-null here before building domain-facing records.
 */

export function asRecord(value: unknown): Record<string, unknown> | null {
    return typeof value === 'object' && value !== null ? (value as Record<string, unknown>) : null;
}

export function toStringOrNull(value: unknown): string | null {
    return typeof value === 'string' ? value : null;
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

export function toIntOrNull(value: unknown): number | null {
    const n = toNumberOrNull(value);
    return n === null ? null : Math.trunc(n);
}

export function toPortOrNull(value: unknown): number | null {
    const port = typeof value === 'number' && Number.isInteger(value) ? value : null;
    return port !== null && port >= 1 && port <= 65535 ? port : null;
}
