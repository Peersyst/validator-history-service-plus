import { describe, expect, it } from '@jest/globals';
import {
    createNodeProbeObservation,
    parseNodePublicKey,
    Result,
    type NodePublicKey,
    type ProbeFailureResult,
} from '../src/index.ts';

function nodeKey(): NodePublicKey {
    const bytes = new Uint8Array(33).fill(1);
    bytes[0] = 0x02;
    const parsed = parseNodePublicKey(Buffer.from(bytes).toString('base64'));
    if (Result.isError(parsed)) {
        throw parsed.error;
    }
    return parsed.value;
}

const nodePublicKey = nodeKey();
const observedAt = new Date('2026-07-09T12:00:00.000Z');

describe('createNodeProbeObservation', () => {
    it.each([0, 42])('constructs a successful probe with %s ms RTT', (rttMs) => {
        expect(createNodeProbeObservation({ nodePublicKey, observedAt, result: 'success', rttMs })).toEqual({
            nodePublicKey,
            observedAt,
            result: 'success',
            rttMs,
        });
    });

    it.each([-1, Number.NaN, Number.POSITIVE_INFINITY, Number.NEGATIVE_INFINITY])(
        'rejects an invalid successful RTT of %s',
        (rttMs) => {
            expect(() => createNodeProbeObservation({ nodePublicKey, observedAt, result: 'success', rttMs })).toThrow(
                'probe success rttMs must be finite and nonnegative',
            );
        },
    );

    it.each<ProbeFailureResult>(['timeout', 'connect_failed', 'handshake_failed', 'identity_mismatch'])(
        'constructs the %s failure without an RTT',
        (result) => {
            expect(createNodeProbeObservation({ nodePublicKey, observedAt, result })).toEqual({
                nodePublicKey,
                observedAt,
                result,
                rttMs: null,
            });
        },
    );

    it('rejects a failure carrying an RTT at runtime', () => {
        expect(() =>
            createNodeProbeObservation({
                nodePublicKey,
                observedAt,
                result: 'timeout',
                rttMs: 42,
            } as never),
        ).toThrow('probe failure must not carry rttMs');
    });
});
