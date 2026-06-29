import { ledgerIndexToNumber, type CollectorEvent } from '@vhs-plus/domain';
import { eq } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { observerStatus, crawlRun, collectorEvent } from '../schema/index.ts';

export type ObserverStatusInsert = typeof observerStatus.$inferInsert;
export type CrawlRunInsert = typeof crawlRun.$inferInsert;
export type CollectorEventInsert = typeof collectorEvent.$inferInsert;

/** Persistence projection: a domain collector event to its `collector_event` insert row. */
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

export async function insertObserverStatus(db: Db, rows: ObserverStatusInsert[]): Promise<void> {
    if (rows.length === 0) return;
    await db.insert(observerStatus).values(rows).onConflictDoNothing();
}

// crawl_run is a deliberate synchronous two-phase write (start mints the id, finish closes it).
export async function startCrawl(db: Db, startedAt: Date): Promise<number> {
    const [row] = await db.insert(crawlRun).values({ startedAt }).returning({ crawlId: crawlRun.crawlId });
    if (row === undefined) {
        throw new Error('crawl_run insert returned no row');
    }
    return row.crawlId;
}

export async function finishCrawl(
    db: Db,
    crawlId: number,
    args: { finishedAt: Date; nodesDiscovered: number; result: NonNullable<CrawlRunInsert['result']> },
): Promise<void> {
    await db
        .update(crawlRun)
        .set({ finishedAt: args.finishedAt, nodesDiscovered: args.nodesDiscovered, result: args.result })
        .where(eq(crawlRun.crawlId, crawlId));
}

export async function insertCollectorEvents(db: Db, rows: CollectorEventInsert[]): Promise<void> {
    if (rows.length === 0) return;
    await db.insert(collectorEvent).values(rows);
}
