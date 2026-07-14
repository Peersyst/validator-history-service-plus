import { afterAll, afterEach, beforeAll, expect, it } from '@jest/globals';
import { Result } from '@vhs-plus/domain';
import * as crawlRuns from '../src/repositories/crawl.ts';
import { crawlRun } from '../src/schema/index.ts';
import { crawlRunId } from './support/repository-fixtures.ts';
import { describeDb, firstRow, startTestDb, truncateAll, type TestDb } from './support/pg.ts';

describeDb('crawl runs', () => {
    let h: TestDb;

    beforeAll(async () => {
        h = await startTestDb();
    }, 120_000);

    afterEach(async () => {
        await truncateAll(h.db);
    });

    afterAll(async () => {
        await h?.stop();
    });

    it('closeOrphanedCrawlsAsInterrupted + insertCrawlStart leaves exactly one open run', async () => {
        const t1 = new Date('2026-04-01T00:00:00.000Z');
        const t2 = new Date('2026-04-01T00:02:00.000Z');
        await crawlRuns.closeOrphanedCrawlsAsInterrupted(h.db, t1);
        await crawlRuns.insertCrawlStart(h.db, t1);
        // A second start without a finish closes the first as interrupted, then opens a new run.
        await crawlRuns.closeOrphanedCrawlsAsInterrupted(h.db, t2);
        await crawlRuns.insertCrawlStart(h.db, t2);
        const rows = await h.db.select().from(crawlRun).orderBy(crawlRun.startedAt);
        expect(rows).toHaveLength(2);
        expect(rows[0]?.result).toBe('interrupted');
        expect(rows[0]?.finishedAt?.toISOString()).toBe(t2.toISOString());
        expect(rows[1]?.finishedAt).toBeNull();
    });

    it('finishCrawlRun closes the requested open run', async () => {
        const startedAt = new Date('2026-04-01T00:00:00.000Z');
        const crawlId = await crawlRuns.insertCrawlStart(h.db, startedAt);
        const result = await crawlRuns.finishCrawlRun(h.db, {
            crawlId,
            finishedAt: new Date('2026-04-01T00:02:00.000Z'),
            nodesDiscovered: 42,
            result: 'success',
        });
        expect(Result.isOk(result)).toBe(true);
        const rows = await h.db.select().from(crawlRun);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).nodesDiscovered).toBe(42);
        expect(firstRow(rows).result).toBe('success');
        expect(firstRow(rows).finishedAt).not.toBeNull();
    });

    it('finishCrawlRun returns a tagged error when no matching run is open', async () => {
        const result = await crawlRuns.finishCrawlRun(h.db, {
            crawlId: crawlRunId(1),
            finishedAt: new Date('2026-04-01T00:02:00.000Z'),
            nodesDiscovered: 1,
            result: 'success',
        });
        expect(Result.isError(result)).toBe(true);
        if (!Result.isError(result)) {
            throw new Error('expected finishCrawlRun to fail');
        }
        expect(result.error).toMatchObject({ _tag: 'CrawlRunNotOpen' });
        expect(await h.db.select().from(crawlRun)).toHaveLength(0);
    });
});
