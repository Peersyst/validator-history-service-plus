import { defaultNormalizeKey, type CrawlFetcher, type CrawlSeed, type NormalizeKey } from '@vhs-plus/xrpl';
import type { Logger } from '../../runtime/logger.ts';
import type { ScheduledTask } from '../../runtime/scheduler.ts';
import type { FactWriter } from '../../writer/index.ts';
import { runCrawl } from './run.ts';
import type { CrawlStore } from './store.ts';

export interface CrawlTaskDeps {
    readonly writer: FactWriter;
    readonly store: CrawlStore;
    readonly fetchCrawl: CrawlFetcher;
    readonly seeds: readonly CrawlSeed[];
    readonly intervalMs: number;
    readonly concurrency: number;
    readonly ledgerRangeThreshold: number;
    readonly logger: Logger;
    readonly normalizeKey?: NormalizeKey; // defaults to the codec-validated normalizer
    readonly now?: () => Date;
}

/**
 * Build the scheduled crawl task. Fails fast if no seeds are configured.
 */
export function createCrawlTask(deps: CrawlTaskDeps): ScheduledTask {
    if (deps.seeds.length === 0) {
        throw new Error('CRAWL_SEEDS is required to run the crawler');
    }
    const now = deps.now ?? (() => new Date());
    const normalizeKey = deps.normalizeKey ?? defaultNormalizeKey;

    return {
        name: 'crawler',
        intervalMs: deps.intervalMs,
        runOnStart: true,
        run: (ctx) =>
            runCrawl(
                {
                    writer: deps.writer,
                    store: deps.store,
                    fetchCrawl: deps.fetchCrawl,
                    seeds: deps.seeds,
                    concurrency: deps.concurrency,
                    ledgerRangeThreshold: deps.ledgerRangeThreshold,
                    logger: deps.logger,
                    normalizeKey,
                    now,
                },
                ctx,
            ),
    };
}
