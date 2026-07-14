import { describe, expect, it } from '@jest/globals';
import { Result, parseNodePublicKey, type NodePublicKey } from '@vhs-plus/domain';
import type { Fact } from '@vhs-plus/facts';
import type { FactWriter } from '../../../src/writer/writer.ts';
import { buildProbeObservation, enqueueProbe } from '../../../src/workers/probe/facts.ts';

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

    it.each([-1, Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY])(
        'rejects an invalid successful RTT of %s through the domain construction path',
        (rttMs) => {
            expect(() =>
                buildProbeObservation({ nodePublicKey: nodeKey(1), observedAt, rttMs, result: 'success' }),
            ).toThrow('probe success rttMs must be finite and nonnegative');
        },
    );

    it.each(['timeout', 'connect_failed', 'handshake_failed', 'identity_mismatch'] as const)(
        'constructs the %s failure with a null RTT through the domain construction path',
        (result) => {
            const obs = buildProbeObservation({ nodePublicKey: nodeKey(1), observedAt, result });
            expect(obs.rttMs).toBeNull();
            expect(obs.result).toBe(result);
        },
    );

    it('rejects a failure carrying an RTT at runtime', () => {
        expect(() =>
            buildProbeObservation({
                nodePublicKey: nodeKey(1),
                observedAt,
                result: 'timeout',
                rttMs: 99,
            } as never),
        ).toThrow('probe failure must not carry rttMs');
    });
});

describe('enqueueProbe', () => {
    it('enqueues a node_probe sample fact and does not await', () => {
        const facts: Fact[] = [];
        const writer: FactWriter = { enqueue: (fact) => facts.push(fact) };
        const observation = buildProbeObservation({
            nodePublicKey: nodeKey(2),
            observedAt,
            rttMs: 5,
            result: 'success',
        });

        enqueueProbe(writer, observation);
        expect(facts).toEqual([{ table: 'node_probe', payload: observation }]);
    });
});
