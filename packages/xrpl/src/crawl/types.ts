import type { CrawlIncompleteReason, CrawlResult, NodeObservation, NodePublicKey } from '@vhs-plus/domain';

/** The directly-crawled node's server block. Raw key (base58). Metrics already coerced to numbers. */
export interface CrawlServer {
    readonly publicKey: string;
    readonly completeLedgers: string | null;
    readonly serverState: string | null;
    readonly ioLatencyMs: number | null;
    readonly loadFactorServer: number | null;
    readonly uptimeS: number | null;
    readonly version: string | null;
}

/** One peer listed in a crawled node's `overlay.active`. Raw key (base64 or base58). */
export interface CrawlPeer {
    readonly publicKey: string;
    readonly type: string | null;
    readonly ip: string | null;
    readonly port: number | null;
    readonly completeLedgers: string | null;
    readonly version: string | null;
    readonly uptimeS: number | null;
}

/** One parsed `/crawl` response. */
export interface RawCrawl {
    readonly thisNode: CrawlServer;
    readonly peers: readonly CrawlPeer[];
}

/** Result of fetching+parsing one node's `/crawl`. */
export type CrawlFetchResult =
    | { readonly ok: true; readonly node: RawCrawl }
    | { readonly ok: false; readonly reason: CrawlIncompleteReason };

/** The injected fetch seam: resolve one node's `/crawl`. `port` undefined means "guess the port". */
export type CrawlFetcher = (host: string, port: number | undefined, signal: AbortSignal) => Promise<CrawlFetchResult>;

/** A configured crawl seed. */
export interface CrawlSeed {
    readonly host: string;
    readonly port?: number | undefined;
}

/** Normalize a raw node key to canonical form, or null if it cannot be parsed. */
export type NormalizeKey = (raw: string) => NodePublicKey | null;

/**
 * One stream connection candidate surfaced by a crawl: a node public key plus one preferred public
 * IP. This is never node identity, and it carries no port: `/crawl` peer ports are recursive crawl
 * input only.
 */
export interface StreamEndpointCandidate {
    readonly nodePublicKey: NodePublicKey;
    readonly ip: string;
    readonly source: 'direct' | 'listed';
}

/** Inputs for one crawl run. */
export interface CrawlDeps {
    readonly fetchCrawl: CrawlFetcher;
    readonly normalizeKey: NormalizeKey;
    readonly now: () => Date;
    readonly signal: AbortSignal;
    readonly concurrency: number;
    readonly ledgerRangeThreshold: number;
}

/** Output of one crawl run. */
export interface CrawlData {
    readonly observations: readonly NodeObservation[];
    readonly nodesDiscovered: number;
    readonly result: CrawlResult;
    readonly failedFetches: number;
    readonly streamCandidates: readonly StreamEndpointCandidate[];
}
