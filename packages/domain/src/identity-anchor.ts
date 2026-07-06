// The first-seen anchor of an identity, keyed by its canonical public key. Node and validator anchor
// projections reduce their observations through this to one anchor row per key.

/**
 * Keep one identity per key, choosing the row with the earliest firstSeen. That a key's anchor time
 * is its earliest observation is a domain rule, not a write-path detail, so it lives here.
 */
export function keepEarliestFirstSeenByKey<I extends { readonly firstSeen: Date }>(
    identities: readonly I[],
    key: (identity: I) => string,
): readonly I[] {
    const earliest = new Map<string, I>();

    for (const identity of identities) {
        const k = key(identity);
        const existing = earliest.get(k);
        if (existing === undefined || identity.firstSeen < existing.firstSeen) {
            earliest.set(k, identity);
        }
    }

    return Array.from(earliest.values());
}
