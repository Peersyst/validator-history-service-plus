import type { NodeProbeObservation, NodePublicKey, ProbeResult } from '@vhs-plus/domain';
import type { FactWriter } from '../../writer/writer.ts';

/**
 * Build one probe observation, enforcing the domain invariant that `rttMs` is non-null iff the result is
 * `success`. A success without a measured round trip is a caller bug (the RTT comes straight from the
 * pong timing), so it throws; a failure result never carries an RTT, so any stray value is normalized to
 * null rather than rejected.
 */
export function buildProbeObservation(args: {
    readonly nodePublicKey: NodePublicKey;
    readonly observedAt: Date;
    readonly rttMs: number | null;
    readonly result: ProbeResult;
}): NodeProbeObservation {
    if (args.result === 'success') {
        if (args.rttMs === null) {
            throw new Error('probe success observation requires a non-null rttMs');
        }
        return { nodePublicKey: args.nodePublicKey, observedAt: args.observedAt, rttMs: args.rttMs, result: 'success' };
    }
    return { nodePublicKey: args.nodePublicKey, observedAt: args.observedAt, rttMs: null, result: args.result };
}

/**
 * Enqueue a probe observation as a `node_probe` sample fact. It performs no Postgres await: the writer
 * queue owns batching and persistence, so socket callbacks stay free of DB round trips (invariant 2).
 */
export function enqueueProbe(writer: FactWriter, observation: NodeProbeObservation): void {
    writer.enqueue({ table: 'node_probe', payload: observation });
}
