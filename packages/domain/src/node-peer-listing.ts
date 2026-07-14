import type { NodePublicKey } from './values/node-public-key.ts';

/**
 * One observer-relative snapshot of the canonical node keys a directly crawled source listed in its
 * `/crawl` response. The edge carries identity only: endpoints and connection metadata are separate
 * observations. An empty target list is authoritative evidence that the source listed no valid peers.
 */
export interface NodePeerListingSnapshot {
    readonly sourceNodePublicKey: NodePublicKey;
    readonly listedNodePublicKeys: readonly NodePublicKey[];
    readonly observedAt: Date;
}
