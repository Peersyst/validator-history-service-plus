# Repository file order

Repository files use the same section order. Skip empty sections. Put a bare `//` after each section marker so the marker is visually separate from the code or explanatory comments below it.

1. `// Row and operation types`
    - Drizzle `$inferInsert` aliases.
    - Exported result and error types for repository operations.

2. `// Persistence projections`
    - Pure conversion from domain observations to DB insert rows.
    - No database reads or writes.

3. `// Primitive writes`
    - Single-table inserts, appenders, and upserts.
    - Usually named `insertX`, `appendX`, or `upsertX`.

4. `// Write workflows and state transitions`
    - Multi-step transactions, snapshots, lifecycle transitions, and public orchestration functions.
    - Usually named `recordX`, `insertXSnapshot`, `openX`, `closeX`, `finishX`, or `reapX`.

5. `// Public reads`
    - Exported snapshot reads that seed app caches at boot and decide no writes.
    - Usually named `loadXSnapshot`.

6. `// Private DB helpers`
    - Private reads and private workflow executors used by public write workflows.
    - Usually named `loadX` or `applyX`.

7. `// Private row builders and merge rules`
    - In-batch dedupe and fold rules.
    - Private row builders and changelog diffing helpers.
    - Usually named `mergeX`, `changedXRows`, `toX`, or `xRow`.

Keep exported functions above private helpers so the public repository surface is easy to scan first.

## Naming guide

- `toXRow`: pure persistence projection for one domain object.
- `toXAnchors`: pure persistence projection for identity rows implied by observations.
- `insertX`: idempotent insert or fact insert.
- `appendX`: append-only fact or changelog write.
- `upsertX`: metadata or dimension write that fills missing values or updates allowed columns.
- `recordX`: public write workflow that may read, diff, insert anchors, and write facts in one transaction.
- `applyX`: private implementation of a write workflow.
- `loadX`: private read used to decide writes. A `loadXSnapshot` variant may be exported as a public boot-time read that decides no writes.
- `mergeX`: private in-batch dedupe or fold rule, paired with the DB conflict rule when needed.
- `changedXRows`: private changelog diffing helper.

## Template

```ts
import type { FooObservation } from '@vhs-plus/domain';
import type { Db } from '../db.ts';
import { foo } from '../schema/index.ts';

// Row and operation types
//
export type FooInsert = typeof foo.$inferInsert;
// Add operation result and error types here when the repo exposes them.

// Persistence projections
//
export function toFooRow(o: FooObservation): FooInsert {
    return {
        fooId: o.fooId,
        observedAt: o.observedAt,
    };
}

// Primitive writes
//
export async function insertFoos(db: Db, rows: FooInsert[]): Promise<void> {
    const deduped = mergeFoos(rows);
    if (deduped.length === 0) return;
    await db.insert(foo).values(deduped).onConflictDoNothing();
}

// Write workflows and state transitions
//
export async function recordFoos(db: Db, observations: readonly FooObservation[]): Promise<void> {
    if (observations.length === 0) return;
    await db.transaction(async (tx) => {
        await insertFoos(tx, observations.map(toFooRow));
    });
}

// Private DB helpers
//
async function loadLatestFoo(db: Db, ids: readonly string[]): Promise<ReadonlyMap<string, FooInsert>> {
    // Read only what the workflow needs to decide its writes.
    return new Map();
}

// Private row builders and merge rules
//
function mergeFoos(rows: FooInsert[]): FooInsert[] {
    const merged = new Map<string, FooInsert>();
    for (const row of rows) {
        merged.set(row.fooId, row);
    }
    return Array.from(merged.values());
}
```
