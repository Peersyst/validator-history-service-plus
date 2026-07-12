import type {
    CrawlIncompleteReason,
    CrawlResult,
    NodeObservation,
    NodePeerListingSnapshot,
    NodePublicKey,
} from '@vhs-plus/domain';

/** One WebSocket scheme and port pair advertised by the directly crawled server. */
export interface StreamEndpointAdvertisement {
    readonly scheme: 'ws' | 'wss';
    readonly port: number;
}

/** The directly-crawled node's server block. Raw key (base58). Metrics already coerced to numbers. */
export interface CrawlServer {
    readonly publicKey: string;
    readonly completeLedgers: string | null;
    readonly serverState: string | null;
    readonly version: string | null;
    readonly networkId: number | null;
    readonly advertisedEndpoints: readonly StreamEndpointAdvertisement[];
}

/** One peer listed in a crawled node's `overlay.active`. Raw key (base64 or base58). */
export interface CrawlPeer {
    readonly publicKey: string;
    readonly ip: string | null;
    readonly port: number | null;
    readonly completeLedgers: string | null;
    readonly version: string | null;
}

/** One parsed `/crawl` response. */
export interface RawCrawl {
    readonly thisNode: CrawlServer;
    readonly peers: readonly CrawlPeer[];
}

/** Result of fetching+parsing one node's `/crawl`. `peerPort` is the peer port that answered. */
export type CrawlFetchResult =
    | { readonly ok: true; readonly node: RawCrawl; readonly peerPort: number }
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
 * IP. This is never node identity. A direct candidate may carry its own server block's WebSocket
 * advertisements, but `/crawl` peer ports remain recursive crawl input only.
 */
export interface StreamEndpointCandidate {
    readonly nodePublicKey: NodePublicKey;
    readonly ip: string;
    readonly source: 'direct' | 'listed';
    readonly advertisedEndpoints?: readonly StreamEndpointAdvertisement[] | undefined;
}

/**
 * One direct, probeable node endpoint discovered by a crawl: the node's own key, the public IP the
 * observer reached it at, and the peer port that answered `/crawl`. Only direct (first-hand) endpoints
 * are surfaced; a listed second-hand peer is never a direct endpoint, since not-direct means the
 * observer could not contact it. The IP and port are connection context, never node identity, and the
 * `peerPort` is a `/crawl` peer port, never a stream WebSocket port.
 */
export interface DirectEndpoint {
    readonly nodePublicKey: NodePublicKey;
    readonly ip: string;
    readonly peerPort: number;
}

/** Inputs for one crawl run. */
export interface CrawlDeps {
    readonly fetchCrawl: CrawlFetcher;
    readonly normalizeKey: NormalizeKey;
    readonly now: () => Date;
    readonly signal: AbortSignal;
    readonly concurrency: number;
    readonly ledgerRangeThreshold: number;
    /** Configured chain comparison. Null accepts a present or missing reported network ID. */
    readonly expectedNetworkId: number | null;
}

/** Output of one crawl run. */
export interface CrawlData {
    readonly observations: readonly NodeObservation[];
    readonly peerListings: readonly NodePeerListingSnapshot[];
    readonly nodesDiscovered: number;
    readonly result: CrawlResult;
    readonly failedFetches: number;
    readonly streamCandidates: readonly StreamEndpointCandidate[];
    readonly directEndpoints: readonly DirectEndpoint[];
}
