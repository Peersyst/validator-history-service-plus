import { ledgerIndexToNumber } from '@vhs-plus/domain';
import type { CollectorEvent } from '@vhs-plus/facts';
import type { Db } from '../db.ts';
import { observerStatus, collectorEvent } from '../schema/index.ts';

// Row and operation types
//
export type ObserverStatusInsert = typeof observerStatus.$inferInsert;
export type CollectorEventInsert = typeof collectorEvent.$inferInsert;

// Persistence projections
//
/** Persistence projection: a collector event fact payload to its `collector_event` insert row. */
export function toCollectorEventRow(c: CollectorEvent): CollectorEventInsert {
    return {
        observedAt: c.observedAt,
        kind: c.kind,
        subject: c.subject ?? null,
        ledgerIndex: c.ledgerIndex == null ? null : ledgerIndexToNumber(c.ledgerIndex),
        reason: c.reason ?? null,
        count: c.count ?? null,
    };
}

// Primitive writes
//
export async function insertObserverStatus(db: Db, rows: ObserverStatusInsert[]): Promise<void> {
    if (rows.length === 0) return;
    await db.insert(observerStatus).values(rows).onConflictDoNothing();
}

export async function insertCollectorEvents(db: Db, rows: CollectorEventInsert[]): Promise<void> {
    if (rows.length === 0) return;
    await db.insert(collectorEvent).values(rows);
}

// Write workflows and state transitions
//
export async function recordCollectorEvents(db: Db, events: readonly CollectorEvent[]): Promise<void> {
    await insertCollectorEvents(db, events.map(toCollectorEventRow));
}
