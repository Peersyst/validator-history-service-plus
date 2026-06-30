import {
    interruptedCrawlRunResult,
    ledgerIndexToNumber,
    type CollectorEvent,
    type CrawlRunResult,
} from '@vhs-plus/domain';
import { isNull } from 'drizzle-orm';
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

/** The terminal results persisted when closing an open crawl_run. */
export type CrawlFinishResult = CrawlRunResult;

/**
 * Close any still-open crawl_run as interrupted. Safe because the scheduler never overlaps crawls and
 * one deployment owns one database, so an open row at start time is always an orphan from a crash or
 * unguarded throw. `at` is the reap time, an upper bound on the orphan's real end.
 */
export async function reapInterruptedCrawls(db: Db, at: Date): Promise<void> {
    await db
        .update(crawlRun)
        .set({ finishedAt: at, result: interruptedCrawlRunResult })
        .where(isNull(crawlRun.finishedAt));
}

/** Open a new running crawl_run row. The bigserial id stays internal. Callers never thread it. */
export async function insertCrawlStart(db: Db, startedAt: Date): Promise<void> {
    await db.insert(crawlRun).values({ startedAt });
}

/** Close the unique open crawl_run. Tokenless: reap-on-start guarantees at most one open row. */
export async function finishOpenCrawl(
    db: Db,
    args: { finishedAt: Date; nodesDiscovered: number; result: CrawlFinishResult },
): Promise<void> {
    await db
        .update(crawlRun)
        .set({ finishedAt: args.finishedAt, nodesDiscovered: args.nodesDiscovered, result: args.result })
        .where(isNull(crawlRun.finishedAt));
}

export async function insertCollectorEvents(db: Db, rows: CollectorEventInsert[]): Promise<void> {
    if (rows.length === 0) return;
    await db.insert(collectorEvent).values(rows);
}
