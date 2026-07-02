import {
    crawlRunIdToNumber,
    interruptedCrawlRunResult,
    parseCrawlRunId,
    Result,
    type CrawlRunId,
    type CrawlRunResult,
} from '@vhs-plus/domain';
import { and, eq, isNull } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { CrawlRunNotOpenError } from '../errors.ts';
import { crawlRun } from '../schema/index.ts';

// Row and operation types
//
export type CrawlRunInsert = typeof crawlRun.$inferInsert;

/** Result returned when closing a crawl_run by id. */
export type FinishCrawlRunResult = Result<void, CrawlRunNotOpenError>;

// Primitive writes
//
/** Open a new running crawl_run row and return its parsed id so the caller can close that exact run. */
export async function insertCrawlStart(db: Db, startedAt: Date): Promise<CrawlRunId> {
    const rows = await db.insert(crawlRun).values({ startedAt }).returning({ crawlId: crawlRun.crawlId });
    const row = rows[0];
    if (row === undefined) {
        throw new Error('insertCrawlStart did not return a crawl id');
    }

    const parsed = parseCrawlRunId(row.crawlId);
    if (Result.isError(parsed)) {
        throw parsed.error;
    }

    return parsed.value;
}

// Write workflows and state transitions
//
/**
 * Close any still-open crawl_run as interrupted. Safe because the scheduler never overlaps crawls and
 * one deployment owns one database, so an open row at start time is always an orphan from a crash or
 * unguarded throw. `at` is the cleanup time, an upper bound on the orphan's real end.
 */
export async function closeOrphanedCrawlsAsInterrupted(db: Db, at: Date): Promise<void> {
    await db
        .update(crawlRun)
        .set({ finishedAt: at, result: interruptedCrawlRunResult })
        .where(isNull(crawlRun.finishedAt));
}

/** Close any orphaned crawl as interrupted and open a new run in one transaction. */
export async function startCrawlRun(db: Db, startedAt: Date): Promise<CrawlRunId> {
    return db.transaction(async (tx) => {
        await closeOrphanedCrawlsAsInterrupted(tx, startedAt);
        return insertCrawlStart(tx, startedAt);
    });
}

/** Close the specific crawl_run opened by the caller, returning a tagged result if it is no longer open. */
export async function finishCrawlRun(
    db: Db,
    args: {
        readonly crawlId: CrawlRunId;
        readonly finishedAt: Date;
        readonly nodesDiscovered: number;
        readonly result: CrawlRunResult;
    },
): Promise<FinishCrawlRunResult> {
    const closed = await db
        .update(crawlRun)
        .set({ finishedAt: args.finishedAt, nodesDiscovered: args.nodesDiscovered, result: args.result })
        .where(and(eq(crawlRun.crawlId, crawlRunIdToNumber(args.crawlId)), isNull(crawlRun.finishedAt)))
        .returning({ crawlId: crawlRun.crawlId });

    if (closed.length !== 1) {
        return Result.err(new CrawlRunNotOpenError({ crawlId: args.crawlId }));
    }

    return Result.ok();
}
