/** Count registry entries whose per-entry state machine currently sits in one kind. */
export function countByStateKind(
    entries: Iterable<{ readonly state: { readonly kind: string } }>,
    kind: string,
): number {
    let count = 0;
    for (const entry of entries) {
        if (entry.state.kind === kind) {
            count += 1;
        }
    }
    return count;
}
