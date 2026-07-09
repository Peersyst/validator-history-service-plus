import type { NodePublicKey } from './values/node-public-key.ts';

/**
 * Closed probe-outcome union. Each value maps 1:1 to a rollup count column (probe rollups, section
 * 8.2). `rttMs` on {@link NodeProbeObservation} is a number iff the result is `success`.
 */
export type ProbeResult = 'success' | 'timeout' | 'connect_failed' | 'handshake_failed' | 'identity_mismatch';

/**
 * One observer-relative probe of one node (observer -> node round trip). Keys on canonical
 * `NodePublicKey`, never validator identity. `rttMs` is the measured round trip in milliseconds and is
 * a number iff `result === 'success'`, null for every failure result. Rows are constructed internally
 * from a probe outcome, never parsed from an untrusted wire shape, so no parser is needed.
 */
export interface NodeProbeObservation {
    readonly nodePublicKey: NodePublicKey;
    readonly observedAt: Date;
    readonly rttMs: number | null;
    readonly result: ProbeResult;
}
