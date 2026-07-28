import type { NodePublicKey } from './values/node-public-key.ts';

/**
 * One observer-relative rejection of a WebSocket endpoint whose reported XRPL network differs from
 * the configured network. `recentUntil` is the observer's retry-derived visibility horizon: a later
 * observation inside that horizon extends the same persistence episode, while one after it starts a
 * new episode. Endpoint URLs remain connection context, never node identity.
 */
export interface StreamNetworkMismatchObservation {
    readonly nodePublicKey: NodePublicKey;
    readonly endpointUrl: string;
    readonly expectedNetworkId: number;
    readonly actualNetworkId: number;
    readonly observedAt: Date;
    readonly recentUntil: Date;
}
