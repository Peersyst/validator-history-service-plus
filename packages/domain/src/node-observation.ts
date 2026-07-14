import type { NodePublicKey } from './values/node-public-key.ts';

/**
 * One node discovered in a crawl. `observedAt` is the per-node fetch time and also the anchor's
 * first-seen candidate. `direct` is true when the node was reached by its own `/crawl` (it reports
 * its own server block) and false for a listed-only peer (second-hand, carries only what the lister
 * advertised). The node-coverage write path derives `node_version`, `node_state`, and `node_coverage`
 * writes from this, and `direct` drives the second-hand guard on the coverage path.
 */
export interface NodeObservation {
    readonly nodePublicKey: NodePublicKey;
    readonly observedAt: Date;
    readonly direct: boolean;
    readonly serverState?: string | null;
    readonly version?: string | null;
    readonly oldestLedger?: number | null;
    readonly newestLedger?: number | null;
    readonly ledgerRanges?: number | null;
    readonly ledgerCount?: number | null;
}
