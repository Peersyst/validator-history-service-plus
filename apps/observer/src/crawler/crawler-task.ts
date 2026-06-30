import {
    interruptedCrawlRunResult,
    isCrawlIncompleteResult,
    makeCrawlIncompleteEvent,
    type Fact,
} from '@vhs-plus/domain';
import {
    crawl,
    defaultNormalizeKey,
    type CrawlFetcher,
    type CrawlSeed,
    type NormalizeKey,
} from '@vhs-plus/xrpl';
import type { ObserverStore } from '@vhs-plus/postgres';
import type { Logger } from '../runtime/logger.ts';
import type { ScheduledTask, TaskContext } from '../runtime/scheduler.ts';

/** The slice of the writer the crawler needs: enqueue a typed fact without awaiting persistence. */
export interface FactWriter {
    enqueue(fact: Fact): void;
}

/** The slice of the store the crawler needs: crawl_run lifecycle and node observation persistence. */
export type CrawlStore = Pick<ObserverStore, 'startCrawl' | 'endCrawl' | 'recordNodeObservations'>;

export interface CrawlerTaskDeps {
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
 * Build the scheduled crawler task. It owns one crawl per tick: open a crawl_run, walk the overlay,
 * and hand the node observations to the store. The Postgres node write path decides which version
 * and state changelog rows are real changes and applies coverage updates against current DB state.
 * crawl_run lifecycle also goes through the facade. Fails fast if no seeds are configured.
 */
export function createCrawlerTask(deps: CrawlerTaskDeps): ScheduledTask {
    if (deps.seeds.length === 0) {
        throw new Error('CRAWL_SEEDS is required to run the crawler');
    }
    const now = deps.now ?? (() => new Date());
    const normalizeKey = deps.normalizeKey ?? defaultNormalizeKey;

    return {
        name: 'crawler',
        intervalMs: deps.intervalMs,
        runOnStart: true,
        run: (ctx: TaskContext) => runCrawlerTask(deps, ctx, now, normalizeKey),
    };
}

async function runCrawlerTask(
    deps: CrawlerTaskDeps,
    ctx: TaskContext,
    now: () => Date,
    normalizeKey: NormalizeKey,
): Promise<void> {
    await deps.store.startCrawl({ startedAt: now() });

    try {
        const data = await crawl(deps.seeds, {
            fetchCrawl: deps.fetchCrawl,
            normalizeKey,
            now,
            signal: ctx.signal,
            concurrency: deps.concurrency,
            ledgerRangeThreshold: deps.ledgerRangeThreshold,
        });

        await deps.store.recordNodeObservations(data.observations);

        if (isCrawlIncompleteResult(data.result)) {
            deps.writer.enqueue(
                makeCrawlIncompleteEvent({
                    observedAt: now(),
                    reason: data.result,
                    failedFetches: data.failedFetches,
                }),
            );
        }

        await deps.store.endCrawl({
            finishedAt: now(),
            nodesDiscovered: data.nodesDiscovered,
            result: data.result,
        });

        deps.logger.info(
            { task: 'crawler', result: data.result, nodes: data.nodesDiscovered, failed: data.failedFetches },
            'crawl finished',
        );
    } catch (error: unknown) {
        await deps.store.endCrawl({
            finishedAt: now(),
            nodesDiscovered: 0,
            result: ctx.signal.aborted ? interruptedCrawlRunResult : 'error',
        });
        throw error;
    }
}
