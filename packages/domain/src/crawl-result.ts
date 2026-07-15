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
