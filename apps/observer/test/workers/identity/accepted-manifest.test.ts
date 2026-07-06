import { describe, expect, it } from '@jest/globals';
import type {
    ManifestObservation,
    ManifestSequence,
    NodePublicKey,
    ValidatorMasterPublicKey,
    ValidatorSigningPublicKey,
} from '@vhs-plus/domain';
import { makeStreamSubscribedEvent, type Fact } from '@vhs-plus/facts';
import { enqueueFactThenWarmCache } from '../../../src/workers/identity/accepted-manifest.ts';

function manifest(over: Partial<ManifestObservation> = {}): ManifestObservation {
    return {
        masterKey: 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf' as ValidatorMasterPublicKey,
        seq: 1 as ManifestSequence,
        observedAt: new Date('2026-07-01T00:00:00.000Z'),
        signingKey: 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc' as ValidatorSigningPublicKey,
        domain: 'example.com',
        revoked: false,
        manifestHex: 'AA',
        ...over,
    };
}

function manifestFact(payload: ManifestObservation): Fact {
    return { table: 'manifest', observedAt: payload.observedAt, payload };
}

function harness() {
    const calls: string[] = [];
    const applied: ManifestObservation[] = [];
    let enqueueError: Error | null = null;
    return {
        calls,
        applied,
        writer: {
            enqueue: () => {
                if (enqueueError !== null) {
                    throw enqueueError;
                }
                calls.push('enqueue');
            },
        },
        cache: {
            applyManifest: (payload: ManifestObservation) => {
                calls.push('apply');
                applied.push(payload);
            },
        },
        rejectEnqueue: (error: Error) => {
            enqueueError = error;
        },
    };
}

describe('accepted manifest cache warming', () => {
    it('warms the cache only after the writer accepts a verified manifest fact', () => {
        const h = harness();
        const payload = manifest();

        enqueueFactThenWarmCache(h.writer, h.cache, manifestFact(payload));

        expect(h.calls).toEqual(['enqueue', 'apply']);
        expect(h.applied).toEqual([payload]);
    });

    it('does not warm the cache when the write path rejects the manifest fact', () => {
        const h = harness();
        h.rejectEnqueue(new Error('writer queue is full'));

        expect(() => enqueueFactThenWarmCache(h.writer, h.cache, manifestFact(manifest()))).toThrow(
            'writer queue is full',
        );
        expect(h.applied).toEqual([]);
    });

    it('does not warm the cache from a blobless manifest claim', () => {
        const h = harness();

        enqueueFactThenWarmCache(h.writer, h.cache, manifestFact(manifest({ manifestHex: null })));

        expect(h.calls).toEqual(['enqueue']);
        expect(h.applied).toEqual([]);
    });

    it('enqueues a non-manifest fact unchanged without touching the cache', () => {
        const h = harness();
        const fact = makeStreamSubscribedEvent({
            observedAt: new Date('2026-07-01T00:00:00.000Z'),
            nodePublicKey: 'N1' as NodePublicKey,
        });

        enqueueFactThenWarmCache(h.writer, h.cache, fact);

        expect(h.calls).toEqual(['enqueue']);
        expect(h.applied).toEqual([]);
    });
});
