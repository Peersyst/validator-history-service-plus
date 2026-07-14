import {
    interruptedCrawlRunResult,
    isCrawlIncompleteResult,
    Result,
    type CrawlRunId,
    type CrawlRunResult,
} from '@vhs-plus/domain';
import { makeCrawlIncompleteEvent } from '@vhs-plus/facts';
import { crawl, type CrawlData, type CrawlFetcher, type CrawlSeed, type NormalizeKey } from '@vhs-plus/xrpl';
import type { Logger } from '../../runtime/logger.ts';
import type { TaskContext } from '../../runtime/scheduler.ts';
import type { FactWriter } from '../../writer/writer.ts';
import type { NodeAdmission } from './node-admission.ts';
import type { CrawlStore } from './store.ts';

export type SuccessfulCrawlHandler = (data: CrawlData) => void | Promise<void>;

/**
 * Dependencies for one crawl execution. Composition supplies the configured expected network ID. A null value
 * disables the chain comparison.
 */
export interface RunCrawlDeps {
    readonly writer: FactWriter;
    readonly store: CrawlStore;
    readonly nodeAdmission: NodeAdmission;
    readonly fetchCrawl: CrawlFetcher;
    readonly seeds: readonly CrawlSeed[];
    readonly concurrency: number;
    readonly ledgerRangeThreshold: number;
    readonly expectedNetworkId: number | null;
    readonly logger: Logger;
    readonly normalizeKey: NormalizeKey;
    readonly now: () => Date;
    readonly onSuccessfulCrawl?: SuccessfulCrawlHandler | undefined;
}

/**
 * Run one crawl tick: open a crawl_run, walk the overlay, persist node observations, and close the crawl_run.
 * The persistence path decides which version and state changelog rows are real changes and applies
 * coverage updates against current DB state.
 */
export async function runCrawl(deps: RunCrawlDeps, ctx: TaskContext): Promise<void> {
    const crawlStart = await deps.store.startCrawl({ startedAt: deps.now() });
    if (Result.isError(crawlStart)) {
        throw crawlStart.error;
    }
    const crawlId = crawlStart.value;

    deps.logger.info(
        {
            module: 'crawler',
            data: {
                crawlId,
                seeds: deps.seeds.length,
                concurrency: deps.concurrency,
                ledgerRangeThreshold: deps.ledgerRangeThreshold,
            },
        },
        'crawl started',
    );

    const data = await runCrawlWork(deps, ctx, crawlId);

    await endCrawlOrThrow(deps.store, {
        crawlId,
        finishedAt: deps.now(),
        nodesDiscovered: data.nodesDiscovered,
        result: data.result,
    });

    deps.logger.info(
        {
            module: 'crawler',
            data: {
                crawlId,
                result: data.result,
                nodes: data.nodesDiscovered,
                failed: data.failedFetches,
            },
        },
        'crawl finished',
    );

    // Apply the in-memory stream-candidate snapshot only after the run is closed with its true
    // result. This is an in-memory registry update, so a failure here is a concern for the next
    // reconcile, not a crawl failure -> log it and do not rethrow so the crawl_run record stays truthful.
    if (data.result === 'success') {
        try {
            await deps.onSuccessfulCrawl?.(data);
        } catch (error: unknown) {
            deps.logger.error({ module: 'crawler', err: error }, 'failed to apply successful crawl snapshot');
        }
    }
}

async function runCrawlWork(deps: RunCrawlDeps, ctx: TaskContext, crawlId: CrawlRunId): Promise<CrawlData> {
    try {
        const walked = await crawl(deps.seeds, {
            fetchCrawl: deps.fetchCrawl,
            normalizeKey: deps.normalizeKey,
            now: deps.now,
            signal: ctx.signal,
            concurrency: deps.concurrency,
            ledgerRangeThreshold: deps.ledgerRangeThreshold,
            expectedNetworkId: deps.expectedNetworkId,
        });

        // Admission-filter listed-only keys before anything downstream (persistence and the
        // stream-candidate snapshot) can anchor a one-shot identity or the observer's own probe key.
        const { data, deferredKeys, droppedOwnKeys } = await deps.nodeAdmission.filterCrawlData(walked);
        if (deferredKeys > 0 || droppedOwnKeys > 0) {
            deps.logger.debug(
                { module: 'crawler', data: { crawlId, deferredKeys, droppedOwnKeys } },
                'deferred unconfirmed listed keys',
            );
        }

        const recorded = await deps.store.recordNodeObservations(
            data.observations,
            data.directEndpoints,
            data.peerListings,
        );
        if (Result.isError(recorded)) {
            throw recorded.error;
        }

        if (isCrawlIncompleteResult(data.result)) {
            deps.logger.warn(
                {
                    module: 'crawler',
                    data: { crawlId, reason: data.result, failedFetches: data.failedFetches },
                },
                'crawl incomplete',
            );
            deps.writer.enqueue(
                makeCrawlIncompleteEvent({
                    observedAt: deps.now(),
                    reason: data.result,
                    failedFetches: data.failedFetches,
                }),
            );
        }

        return data;
    } catch (error: unknown) {
        try {
            const closeResult = await deps.store.endCrawl({
                crawlId,
                finishedAt: deps.now(),
                nodesDiscovered: 0,
                result: ctx.signal.aborted ? interruptedCrawlRunResult : 'error',
            });
            if (Result.isError(closeResult)) {
                deps.logger.error(
                    {
                        module: 'crawler',
                        err: closeResult.error,
                        data: { originalErrorName: error instanceof Error ? error.name : typeof error },
                    },
                    'failed to close failed crawl',
                );
            }
        } catch (closeError: unknown) {
            deps.logger.error(
                {
                    module: 'crawler',
                    err: closeError,
                    data: { originalErrorName: error instanceof Error ? error.name : typeof error },
                },
                'failed to close failed crawl',
            );
        }
        throw error;
    }
}

async function endCrawlOrThrow(
    store: CrawlStore,
    args: {
        readonly crawlId: CrawlRunId;
        readonly finishedAt: Date;
        readonly nodesDiscovered: number;
        readonly result: CrawlRunResult;
    },
): Promise<void> {
    const result = await store.endCrawl(args);
    if (Result.isError(result)) {
        throw result.error;
    }
}
