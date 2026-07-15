import type { CrawlRunId, CrawlRunResult, NodeObservation, NodePeerListingSnapshot, Result } from '@vhs-plus/domain';
import type { DirectEndpoint } from '@vhs-plus/xrpl';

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
    // Direct endpoints commit in the same transaction as the node observations they belong to, so a
    // probe target never exists without its node identity row.
    recordNodeObservations(
        observations: readonly NodeObservation[],
        directEndpoints: readonly DirectEndpoint[],
        peerListings: readonly NodePeerListingSnapshot[],
    ): Promise<Result<void, CrawlStoreError>>;
}
