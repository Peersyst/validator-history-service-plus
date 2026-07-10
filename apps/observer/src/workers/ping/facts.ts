import {
    createNodeProbeObservation,
    type NodeProbeObservation,
    type NodeProbeObservationInput,
} from '@vhs-plus/domain';
import type { FactWriter } from '../../writer/writer.ts';

/** Build one probe observation through the domain-owned outcome construction path. */
export function buildProbeObservation(args: NodeProbeObservationInput): NodeProbeObservation {
    return createNodeProbeObservation(args);
}

/**
 * Enqueue a probe observation as a `node_probe` sample fact. It performs no Postgres await: the writer
 * queue owns batching and persistence, so socket callbacks stay free of DB round trips.
 */
export function enqueueProbe(writer: FactWriter, observation: NodeProbeObservation): void {
    writer.enqueue({ table: 'node_probe', payload: observation });
}
