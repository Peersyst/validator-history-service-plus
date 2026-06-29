declare const parsedValueMarker: unique symbol;

/**
 * Compile-time marker for primitive domain values that should not accept the raw primitive directly.
 * A parser validates the runtime value, then casts to Parsed. Keeping that cast inside the parser
 * gives us class-like type separation without a runtime wrapper.
 */
export type Parsed<Value, Name extends string> = Value & { readonly [parsedValueMarker]: Name };
