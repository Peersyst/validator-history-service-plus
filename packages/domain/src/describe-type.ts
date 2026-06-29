/** Return a safe parse-error type label without the raw value: 'null', 'array', or typeof. */
export function describeType(input: unknown): string {
    if (input === null) {
        return 'null';
    }
    if (Array.isArray(input)) {
        return 'array';
    }
    return typeof input;
}
