import { describe, expect, it } from '@jest/globals';
import {
    createStreamNetworkMismatchObservation,
    decideStreamNetworkMismatchEpisodeMerge,
    type NodePublicKey,
    type StreamNetworkMismatchEpisodeWindow,
} from '../src/index.ts';

const nodePublicKey = 'N1' as NodePublicKey;

function window(
    firstObservedAt: string,
    lastObservedAt: string,
    recentUntil: string,
): StreamNetworkMismatchEpisodeWindow {
    return {
        firstObservedAt: new Date(firstObservedAt),
        lastObservedAt: new Date(lastObservedAt),
        recentUntil: new Date(recentUntil),
    };
}

describe('stream network mismatch observations', () => {
    it('derives the retry visibility horizon from observer policy', () => {
        const observedAt = new Date('2026-07-01T00:00:00.000Z');

        expect(
            createStreamNetworkMismatchObservation(
                {
                    nodePublicKey,
                    endpointUrl: 'wss://203.0.113.7:443',
                    expectedNetworkId: 0,
                    actualNetworkId: 1,
                    observedAt,
                },
                { attemptBackoffMaxMs: 4000, reconcileIntervalMs: 100 },
            ),
        ).toEqual({
            nodePublicKey,
            endpointUrl: 'wss://203.0.113.7:443',
            expectedNetworkId: 0,
            actualNetworkId: 1,
            observedAt,
            recentUntil: new Date('2026-07-01T00:00:08.100Z'),
        });
    });

    it('merges episode windows that contact exactly at the visibility horizon', () => {
        const left = window('2026-07-01T00:00:00.000Z', '2026-07-01T00:00:00.000Z', '2026-07-01T00:01:00.000Z');
        const right = window('2026-07-01T00:01:00.000Z', '2026-07-01T00:01:00.000Z', '2026-07-01T00:02:00.000Z');

        expect(decideStreamNetworkMismatchEpisodeMerge(left, right)).toEqual({
            kind: 'merged',
            episode: window('2026-07-01T00:00:00.000Z', '2026-07-01T00:01:00.000Z', '2026-07-01T00:02:00.000Z'),
        });
    });

    it('keeps episode windows separate across a one-millisecond visibility gap', () => {
        const left = window('2026-07-01T00:00:00.000Z', '2026-07-01T00:00:00.000Z', '2026-07-01T00:01:00.000Z');
        const right = window('2026-07-01T00:01:00.001Z', '2026-07-01T00:01:00.001Z', '2026-07-01T00:02:00.001Z');

        expect(decideStreamNetworkMismatchEpisodeMerge(left, right)).toEqual({ kind: 'separate' });
    });

    it('returns the same merged episode regardless of argument order', () => {
        const left = window('2026-07-01T00:00:00.000Z', '2026-07-01T00:00:30.000Z', '2026-07-01T00:01:00.000Z');
        const right = window('2026-07-01T00:00:45.000Z', '2026-07-01T00:01:15.000Z', '2026-07-01T00:02:00.000Z');

        expect(decideStreamNetworkMismatchEpisodeMerge(left, right)).toEqual(
            decideStreamNetworkMismatchEpisodeMerge(right, left),
        );
    });
});
