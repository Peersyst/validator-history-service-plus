import type { NodePublicKey } from './values/node-public-key.ts';

/** Closed probe-outcome union. Each value maps 1:1 to a rollup count column (probe rollups, section 8.2). */
export type ProbeResult = 'success' | 'timeout' | 'connect_failed' | 'handshake_failed' | 'identity_mismatch';
export type ProbeFailureResult = Exclude<ProbeResult, 'success'>;

interface NodeProbeContext {
    readonly nodePublicKey: NodePublicKey;
    readonly observedAt: Date;
}

export type NodeProbeObservationInput = NodeProbeContext &
    (
        | { readonly result: 'success'; readonly rttMs: number }
        | { readonly result: ProbeFailureResult; readonly rttMs?: never }
    );

/**
 * One observer-relative probe of one node (observer -> node round trip). Keys on canonical
 * `NodePublicKey`, never validator identity. Successful probes carry a finite, nonnegative RTT.
 * Failure probes carry null because no round trip completed.
 */
export type NodeProbeObservation = NodeProbeContext &
    (
        | { readonly result: 'success'; readonly rttMs: number }
        | { readonly result: ProbeFailureResult; readonly rttMs: null }
    );

/** Construct one coherent probe observation from an internally measured outcome. */
export function createNodeProbeObservation(input: NodeProbeObservationInput): NodeProbeObservation {
    if (input.result === 'success') {
        if (!Number.isFinite(input.rttMs) || input.rttMs < 0) {
            throw new Error('probe success rttMs must be finite and nonnegative');
        }
        return input;
    }
    if ('rttMs' in input) {
        throw new Error('probe failure must not carry rttMs');
    }
    return { ...input, rttMs: null };
}
