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

export interface StreamNetworkMismatchRetryPolicy {
    readonly attemptBackoffMaxMs: number;
    readonly reconcileIntervalMs: number;
}

export interface StreamNetworkMismatchObservationInput {
    readonly nodePublicKey: NodePublicKey;
    readonly endpointUrl: string;
    readonly expectedNetworkId: number;
    readonly actualNetworkId: number;
    readonly observedAt: Date;
}

export function createStreamNetworkMismatchObservation(
    input: StreamNetworkMismatchObservationInput,
    policy: StreamNetworkMismatchRetryPolicy,
): StreamNetworkMismatchObservation {
    return {
        ...input,
        recentUntil: new Date(input.observedAt.getTime() + 2 * policy.attemptBackoffMaxMs + policy.reconcileIntervalMs),
    };
}

export interface StreamNetworkMismatchEpisodeWindow {
    readonly firstObservedAt: Date;
    readonly lastObservedAt: Date;
    readonly recentUntil: Date;
}

export type StreamNetworkMismatchEpisodeMergeDecision =
    | { readonly kind: 'separate' }
    | { readonly kind: 'merged'; readonly episode: StreamNetworkMismatchEpisodeWindow };

export function decideStreamNetworkMismatchEpisodeMerge(
    left: StreamNetworkMismatchEpisodeWindow,
    right: StreamNetworkMismatchEpisodeWindow,
): StreamNetworkMismatchEpisodeMergeDecision {
    if (
        left.firstObservedAt.getTime() > right.recentUntil.getTime() ||
        right.firstObservedAt.getTime() > left.recentUntil.getTime()
    ) {
        return { kind: 'separate' };
    }
    return {
        kind: 'merged',
        episode: {
            firstObservedAt: earlierDate(left.firstObservedAt, right.firstObservedAt),
            lastObservedAt: laterDate(left.lastObservedAt, right.lastObservedAt),
            recentUntil: laterDate(left.recentUntil, right.recentUntil),
        },
    };
}

function earlierDate(left: Date, right: Date): Date {
    return left.getTime() <= right.getTime() ? left : right;
}

function laterDate(left: Date, right: Date): Date {
    return left.getTime() >= right.getTime() ? left : right;
}
