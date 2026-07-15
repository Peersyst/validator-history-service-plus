import { createNodeProbeObservation, type NodeProbeObservationInput } from '@vhs-plus/domain';
import { queuedFact } from '@vhs-plus/facts';
import type { FactWriter } from '../../writer/writer.ts';

/**
 * Construct and enqueue a node probe sample fact. It performs no Postgres await: the writer queue owns
 * batching and persistence, so socket callbacks stay free of DB round trips.
 */
export function enqueueProbeObservation(writer: FactWriter, input: NodeProbeObservationInput): void {
    writer.enqueue(queuedFact.nodeProbe(createNodeProbeObservation(input)));
}
