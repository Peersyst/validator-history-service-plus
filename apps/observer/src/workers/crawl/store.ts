import type { CrawlRunId, CrawlRunResult, NodeObservation, Result } from '@vhs-plus/domain';

/** Tagged crawl-store failure surfaced by the crawl worker. */
export type CrawlStoreError = Error & { readonly _tag: string };

/** The store methods the crawl worker uses: lifecycle rows are tied together by id, and node history stays in the data layer. */
export interface CrawlStore {
    startCrawl(args: { readonly startedAt: Date }): Promise<Result<CrawlRunId, CrawlStoreError>>;
    endCrawl(args: {
        readonly crawlId: CrawlRunId;
        readonly finishedAt: Date;
        readonly nodesDiscovered: number;
        readonly result: CrawlRunResult;
    }): Promise<Result<void, CrawlStoreError>>;
    recordNodeObservations(observations: readonly NodeObservation[]): Promise<Result<void, CrawlStoreError>>;
}
