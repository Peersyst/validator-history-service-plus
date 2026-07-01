declare const parsedValueMarker: unique symbol;

/**
 * Compile-time marker for primitive domain values that should not accept the raw primitive directly.
 * A parser validates the runtime value, then casts to Parsed. Keeping that cast inside the parser
 * gives us class-like type separation without a runtime wrapper.
 */
export type Parsed<Value, Name extends string> = Value & { readonly [parsedValueMarker]: Name };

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
