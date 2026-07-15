import { describe, expect, it } from '@jest/globals';
import { createStreamHealth } from '../../../src/workers/streams/health.ts';
import { connectedNodesOf } from '../../support/stream-health.ts';

describe('stream health', () => {
    it('reports zero connected nodes and null stream timestamps before any activity', () => {
        const health = createStreamHealth();

        const snapshot = health.snapshot({ observedAt: new Date('2026-07-01T00:00:00.000Z'), version: '1.2.3' });

        expect(snapshot).toEqual({
            observedAt: new Date('2026-07-01T00:00:00.000Z'),
            connectedNodes: 0,
            ledgerStreamLastMsg: null,
            validationsStreamLastMsg: null,
            manifestsStreamLastMsg: null,
            version: '1.2.3',
        });
    });

    it('carries the supervisor-set connected count and per-stream last-message times', () => {
        const health = createStreamHealth();

        health.setConnectedNodes(4);
        health.markMessage('ledger', new Date('2026-07-01T00:00:01.000Z'));
        health.markMessage('validations', new Date('2026-07-01T00:00:02.000Z'));
        health.markMessage('validations', new Date('2026-07-01T00:00:03.000Z'));

        expect(connectedNodesOf(health)).toBe(4);
        const snapshot = health.snapshot({ observedAt: new Date('2026-07-01T00:00:04.000Z'), version: '1.2.3' });
        expect(snapshot.connectedNodes).toBe(4);
        expect(snapshot.ledgerStreamLastMsg?.toISOString()).toBe('2026-07-01T00:00:01.000Z');
        expect(snapshot.validationsStreamLastMsg?.toISOString()).toBe('2026-07-01T00:00:03.000Z');
        expect(snapshot.manifestsStreamLastMsg).toBeNull();
    });

    it('owns marked timestamps and returns fresh snapshot dates', () => {
        const health = createStreamHealth();
        const markedAt = new Date('2026-07-01T00:00:01.000Z');
        health.markMessage('ledger', markedAt);

        markedAt.setUTCFullYear(2030);
        const first = health.snapshot({ observedAt: new Date('2026-07-01T00:00:02.000Z'), version: '1.2.3' });
        expect(first.ledgerStreamLastMsg?.toISOString()).toBe('2026-07-01T00:00:01.000Z');

        const exposedTimestamp = first.ledgerStreamLastMsg;
        if (exposedTimestamp === null) {
            throw new Error('expected ledger stream timestamp');
        }
        exposedTimestamp.setUTCFullYear(2040);

        const second = health.snapshot({ observedAt: new Date('2026-07-01T00:00:03.000Z'), version: '1.2.3' });
        expect(second.ledgerStreamLastMsg?.toISOString()).toBe('2026-07-01T00:00:01.000Z');
        expect(second.ledgerStreamLastMsg).not.toBe(exposedTimestamp);
    });
});
