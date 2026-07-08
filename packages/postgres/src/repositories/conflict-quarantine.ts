import type { CollectorEvent } from '@vhs-plus/facts';

/**
 * Partition changelog rows against already-persisted evidence for the same keys, quarantining
 * contradictions instead of letting an insert throw and wedge the writer's forever-retrying group.
 * A row whose key is not persisted is kept for insert; a row whose key is persisted with a different
 * value becomes a conflict event; a row that matches persisted evidence is dropped as an idempotent
 * replay. Callers run their own typed superset SELECT and pass the rows back in, so the changelog
 * repositories share this one insert-vs-quarantine-vs-drop rule without it drifting between tables.
 */
export function partitionByPersistedConflict<Row, Existing, Value>(args: {
    readonly rows: readonly Row[];
    readonly existing: readonly Existing[];
    readonly rowKey: (row: Row) => string;
    readonly existingKey: (existing: Existing) => string;
    readonly rowValue: (row: Row) => Value;
    readonly existingValue: (existing: Existing) => Value;
    readonly conflictEvent: (row: Row) => CollectorEvent;
}): { rows: Row[]; conflicts: CollectorEvent[] } {
    const persisted = new Map(args.existing.map((row) => [args.existingKey(row), args.existingValue(row)] as const));
    const rows: Row[] = [];
    const conflicts: CollectorEvent[] = [];
    for (const row of args.rows) {
        const persistedValue = persisted.get(args.rowKey(row));
        if (persistedValue === undefined) {
            rows.push(row);
            continue;
        }
        if (persistedValue !== args.rowValue(row)) {
            conflicts.push(args.conflictEvent(row));
        }
    }
    return { rows, conflicts };
}
