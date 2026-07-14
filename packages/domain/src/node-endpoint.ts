// Domain-only rule for the node endpoint changelog. A direct `/crawl` reports one node's peer endpoint
// (its public IP and the peer port that answered). This module decides whether that observation is the
// first sighting, an unchanged refresh, or a real move that appends one history row. The store owns the
// current row and the change history. Endpoint IP and port are connection context, never identity. IO-free.
import type { NodePublicKey } from './values/node-public-key.ts';

/** One direct endpoint sighting from a `/crawl` fetch: the peer IP and port that answered. */
export interface NodeEndpointObservation {
    readonly nodePublicKey: NodePublicKey;
    readonly observedAt: Date;
    readonly ip: string;
    readonly peerPort: number;
}

/** The current endpoint row's connection values the change decision compares against. */
export interface NodeEndpointCurrent {
    readonly ip: string;
    readonly peerPort: number;
}

/**
 * The verdict for one endpoint observation:
 * - `initial`: no current row yet, insert one. No history.
 * - `refresh`: same IP and peer port, so only advance `last_seen`. No history.
 * - `changed`: the IP or peer port moved. Append one change row carrying the previous values, then
 *   update the current row. The caller resets the geo-check timestamp only when the IP moved.
 */
export type NodeEndpointDecision =
    | { readonly kind: 'initial' }
    | { readonly kind: 'refresh' }
    | { readonly kind: 'changed'; readonly previousIp: string; readonly previousPeerPort: number };

/** Decide whether a direct endpoint sighting is the first, an unchanged refresh, or a real move. */
export function decideNodeEndpointChange(
    current: NodeEndpointCurrent | undefined,
    observed: NodeEndpointObservation,
): NodeEndpointDecision {
    if (current === undefined) {
        return { kind: 'initial' };
    }
    if (current.ip === observed.ip && current.peerPort === observed.peerPort) {
        return { kind: 'refresh' };
    }
    return { kind: 'changed', previousIp: current.ip, previousPeerPort: current.peerPort };
}
