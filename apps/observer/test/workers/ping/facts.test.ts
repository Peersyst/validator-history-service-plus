import { describe, expect, it } from '@jest/globals';
import { Result, parseNodePublicKey, type NodePublicKey } from '@vhs-plus/domain';
import type { Fact } from '@vhs-plus/facts';
import type { FactWriter } from '../../../src/writer/writer.ts';
import { buildProbeObservation, enqueueProbe } from '../../../src/workers/ping/facts.ts';

function nodeKey(fill: number): NodePublicKey {
    const bytes = new Uint8Array(33).fill(fill);
    bytes[0] = 0x02;
    const parsed = parseNodePublicKey(Buffer.from(bytes).toString('base64'));
    if (Result.isError(parsed)) {
        throw parsed.error;
    }
    return parsed.value;
}

const observedAt = new Date('2026-07-09T12:00:00.000Z');

describe('buildProbeObservation', () => {
    it('keeps a non-null rttMs for a success result', () => {
        const obs = buildProbeObservation({ nodePublicKey: nodeKey(1), observedAt, rttMs: 42, result: 'success' });
        expect(obs).toEqual({ nodePublicKey: nodeKey(1), observedAt, rttMs: 42, result: 'success' });
    });

    it('throws for a success result with a null rttMs', () => {
        expect(() => buildProbeObservation({ nodePublicKey: nodeKey(1), observedAt, rttMs: null, result: 'success' })).toThrow(
            /rttMs/,
        );
    });

    it.each(['timeout', 'connect_failed', 'handshake_failed', 'identity_mismatch'] as const)(
        'normalizes a stray non-null rttMs to null for the %s failure result',
        (result) => {
            const obs = buildProbeObservation({ nodePublicKey: nodeKey(1), observedAt, rttMs: 99, result });
            expect(obs.rttMs).toBeNull();
            expect(obs.result).toBe(result);
        },
    );

    it('keeps null rttMs for a failure result', () => {
        const obs = buildProbeObservation({ nodePublicKey: nodeKey(1), observedAt, rttMs: null, result: 'timeout' });
        expect(obs.rttMs).toBeNull();
    });
});

describe('enqueueProbe', () => {
    it('enqueues a node_probe sample fact and does not await', () => {
        const facts: Fact[] = [];
        const writer: FactWriter = { enqueue: (fact) => facts.push(fact) };
        const observation = buildProbeObservation({ nodePublicKey: nodeKey(2), observedAt, rttMs: 5, result: 'success' });

        enqueueProbe(writer, observation);
        expect(facts).toEqual([{ table: 'node_probe', payload: observation }]);
    });
});
