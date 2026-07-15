// Identity-agnostic changelog-append semantics. Node and validator changelogs share this append
// gate, but identity keying stays with each caller: sharing the gate never merges the two key types.

/** A changelog row is appended on the first observed value or when the value changes. */
export function firstObservationOrChanged(prev: string | undefined, next: string): boolean {
    return prev === undefined || prev !== next;
}
