import { describe, expect, it } from '@jest/globals';
import { Result, parseNodePublicKey, type NodePublicKey } from '@vhs-plus/domain';
import type { Fact } from '@vhs-plus/facts';
import type { FactWriter } from '../../../src/writer/writer.ts';
import { enqueueProbeObservation } from '../../../src/workers/probe/facts.ts';

function nodeKey(fill: number): NodePublicKey {
    const bytes = new Uint8Array(33).fill(fill);
    bytes[0] = 0x02;
    const parsed = parseNodePublicKey(Buffer.from(bytes).toString('base64'));
    if (Result.isError(parsed)) {
        throw parsed.error;
    }
    return parsed.value;
}

describe('enqueueProbeObservation', () => {
    it('constructs and enqueues a node_probe sample fact', () => {
        const facts: Fact[] = [];
        const writer: FactWriter = { enqueue: (fact) => facts.push(fact) };
        const nodePublicKey = nodeKey(2);
        const observedAt = new Date('2026-07-09T12:00:00.000Z');

        enqueueProbeObservation(writer, {
            nodePublicKey,
            observedAt,
            rttMs: 5,
            result: 'success',
        });

        expect(facts).toEqual([
            {
                factType: 'node_probe',
                payload: { nodePublicKey, observedAt, rttMs: 5, result: 'success' },
            },
        ]);
    });
});
