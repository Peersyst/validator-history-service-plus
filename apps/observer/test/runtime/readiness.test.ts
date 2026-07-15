import { describe, expect, it, jest } from '@jest/globals';
import { createStreamHealth } from '../../src/workers/streams/health.ts';
import { createReadinessProbe, evaluateReadiness } from '../../src/runtime/readiness.ts';

const now = new Date('2026-07-10T12:00:00.000Z');

describe('readiness', () => {
    it('is not ready during startup when connections and required stream timestamps are absent', () => {
        const readiness = evaluateReadiness({
            databaseReady: true,
            observedAt: now,
            minConnectedNodes: 2,
            streamStaleMs: 120_000,
            stream: {
                observedAt: now,
                connectedNodes: 0,
                ledgerStreamLastMsg: null,
                validationsStreamLastMsg: null,
                manifestsStreamLastMsg: null,
                version: '1.0.0',
            },
        });

        expect(readiness.status).toBe('not_ready');
        expect(readiness.checks).toEqual({
            database: { ready: true },
            connectedNodes: { ready: false, count: 0, minimum: 2 },
            ledgerStream: { ready: false, lastMessageAt: null },
            validationsStream: { ready: false, lastMessageAt: null },
        });
    });

    it('requires enough nodes and fresh ledger and validation streams, but not manifests', () => {
        const readiness = evaluateReadiness({
            databaseReady: true,
            observedAt: now,
            minConnectedNodes: 2,
            streamStaleMs: 120_000,
            stream: {
                observedAt: now,
                connectedNodes: 2,
                ledgerStreamLastMsg: new Date(now.getTime() - 120_000),
                validationsStreamLastMsg: new Date(now.getTime() - 1),
                manifestsStreamLastMsg: null,
                version: '1.0.0',
            },
        });

        expect(readiness.status).toBe('ready');
        expect(readiness.checks.ledgerStream.ready).toBe(true);
        expect(readiness.checks.validationsStream.ready).toBe(true);
        expect(readiness.checks).not.toHaveProperty('manifestsStream');
    });

    it('rejects stale or future required stream timestamps', () => {
        const base = {
            databaseReady: true,
            observedAt: now,
            minConnectedNodes: 2,
            streamStaleMs: 120_000,
            stream: {
                observedAt: now,
                connectedNodes: 2,
                ledgerStreamLastMsg: new Date(now.getTime() - 120_001),
                validationsStreamLastMsg: new Date(now.getTime() + 1),
                manifestsStreamLastMsg: now,
                version: '1.0.0',
            },
        } as const;

        const readiness = evaluateReadiness(base);

        expect(readiness.status).toBe('not_ready');
        expect(readiness.checks.ledgerStream.ready).toBe(false);
        expect(readiness.checks.validationsStream.ready).toBe(false);
    });

    it('turns a current database failure into a safe failed check', async () => {
        const health = createStreamHealth();
        health.setConnectedNodes(2);
        health.markMessage('ledger', now);
        health.markMessage('validations', now);
        const pingDatabase = jest.fn<() => Promise<void>>().mockRejectedValue(new Error('secret database detail'));
        const probe = createReadinessProbe({
            pingDatabase,
            streamHealth: health,
            minConnectedNodes: 2,
            streamStaleMs: 120_000,
            version: '1.0.0',
            now: () => now,
        });

        const readiness = await probe();

        expect(readiness.status).toBe('not_ready');
        expect(readiness.checks.database).toEqual({ ready: false });
        expect(JSON.stringify(readiness)).not.toContain('secret database detail');
        expect(pingDatabase).toHaveBeenCalledTimes(1);
    });

    it('includes database ping latency when deciding stream freshness through a snapshot-only reader', async () => {
        let clock = now;
        const streamHealth = {
            snapshot: ({ observedAt, version }: { readonly observedAt: Date; readonly version: string }) => ({
                observedAt,
                connectedNodes: 2,
                ledgerStreamLastMsg: now,
                validationsStreamLastMsg: now,
                manifestsStreamLastMsg: null,
                version,
            }),
        };
        const probe = createReadinessProbe({
            pingDatabase: async () => {
                clock = new Date(now.getTime() + 120_001);
            },
            streamHealth,
            minConnectedNodes: 2,
            streamStaleMs: 120_000,
            version: '1.0.0',
            now: () => clock,
        });

        const readiness = await probe();

        expect(readiness.observedAt).toBe('2026-07-10T12:02:00.001Z');
        expect(readiness.status).toBe('not_ready');
        expect(readiness.checks.ledgerStream.ready).toBe(false);
        expect(readiness.checks.validationsStream.ready).toBe(false);
    });
});
