declare const brand: unique symbol;

/** A primitive value with a domain-specific invariant established by a parser. */
export type Brand<Value, Name extends string> = Value & { readonly [brand]: Name };
