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

/** Failure reasons shared by the positive safe-integer id parsers (crawl run, ledger index, session). */
export type PositiveSafeIntegerReason = 'not_number' | 'not_integer' | 'not_safe_integer' | 'not_positive';

/**
 * Validate an unknown value as a positive safe integer (>= 1). Returns null when valid, otherwise the
 * error built by makeError from the failure reason. Mirrors invalidSequence for id-style branded
 * numbers whose only shared shape is this ladder; each caller keeps its own branded type and error.
 */
export function invalidPositiveSafeInteger<E extends Error>(
    input: unknown,
    makeError: (args: { reason: PositiveSafeIntegerReason; actualType: string }) => E,
): E | null {
    if (typeof input !== 'number') {
        return makeError({ reason: 'not_number', actualType: describeType(input) });
    }
    if (!Number.isInteger(input)) {
        return makeError({ reason: 'not_integer', actualType: describeType(input) });
    }
    if (!Number.isSafeInteger(input)) {
        return makeError({ reason: 'not_safe_integer', actualType: describeType(input) });
    }
    if (input < 1) {
        return makeError({ reason: 'not_positive', actualType: describeType(input) });
    }
    return null;
}
