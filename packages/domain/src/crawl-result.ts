import type { FactForTable } from './fact.ts';

/** Terminal outcomes produced by a completed crawl attempt. */
export const crawlResults = ['success', 'timeout', 'error'] as const;

/** One outcome produced by a completed crawl attempt. */
export type CrawlResult = (typeof crawlResults)[number];

/** Terminal outcomes persisted for a crawl_run row. */
export const interruptedCrawlRunResult = 'interrupted';
export const crawlRunResults = [...crawlResults, interruptedCrawlRunResult] as const;

/** One terminal outcome persisted for a crawl_run row. */
export type CrawlRunResult = (typeof crawlRunResults)[number];

/** Completed crawl outcomes that should be recorded as incomplete collector events. */
export type CrawlIncompleteReason = Exclude<CrawlResult, 'success'>;

/** True when a completed crawl should emit a crawl_incomplete diagnostic event. */
export function isCrawlIncompleteResult(result: CrawlResult): result is CrawlIncompleteReason {
    return result !== 'success';
}

/** Build the diagnostic fact emitted when a completed crawl did not reach a success result. */
export function makeCrawlIncompleteEvent(args: {
    readonly observedAt: Date;
    readonly reason: CrawlIncompleteReason;
    readonly failedFetches: number;
}): FactForTable<'collector_event'> {
    return {
        table: 'collector_event',
        shape: 'sample',
        observedAt: args.observedAt,
        payload: {
            observedAt: args.observedAt,
            kind: 'crawl_incomplete',
            subject: 'crawl',
            reason: args.reason,
            count: args.failedFetches,
        },
    };
}
