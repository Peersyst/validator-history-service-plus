import { describe, it, expect } from '@jest/globals';
import type { ErrorLogFields, Logger } from '../../src/runtime/logger.ts';
import { HealthServer, type HealthInfo } from '../../src/runtime/health.ts';
import type { ReadinessInfo } from '../../src/runtime/readiness.ts';
import { silentLogger } from '../support/logger.ts';

function capturingLogger(): { logger: Logger; errors: ErrorLogFields[] } {
    const errors: ErrorLogFields[] = [];
    const logger: Logger = {
        debug() {},
        info() {},
        warn() {},
        error(fields) {
            errors.push(fields);
        },
    };
    return { logger, errors };
}

const info = (): HealthInfo => ({
    status: 'ok',
    uptimeSeconds: 12,
    version: '0.0.0',
    network: 'mainnet',
});

const ready = (): Promise<ReadinessInfo> =>
    Promise.resolve({
        status: 'ready',
        observedAt: '2026-07-10T12:00:00.000Z',
        checks: {
            database: { ready: true },
            connectedNodes: { ready: true, count: 2, minimum: 2 },
            ledgerStream: { ready: true, lastMessageAt: '2026-07-10T12:00:00.000Z' },
            validationsStream: { ready: true, lastMessageAt: '2026-07-10T12:00:00.000Z' },
        },
    });

describe('health-server', () => {
    it('serves liveness independently, readiness by probe result, 404s unknown routes, and stops', async () => {
        let readiness: ReadinessInfo = await ready();
        const server = new HealthServer({ logger: silentLogger, port: 0, info, readiness: async () => readiness });
        await server.start();
        const base = `http://127.0.0.1:${server.port}`;

        const ok = await fetch(`${base}/healthz`);
        expect(ok.status).toBe(200);
        expect(await ok.json()).toEqual(info());

        const readyResponse = await fetch(`${base}/readyz`);
        expect(readyResponse.status).toBe(200);
        expect(await readyResponse.json()).toEqual(readiness);

        readiness = {
            ...readiness,
            status: 'not_ready',
            checks: { ...readiness.checks, database: { ready: false } },
        };
        const unavailable = await fetch(`${base}/readyz`);
        expect(unavailable.status).toBe(503);
        expect(await unavailable.json()).toEqual(readiness);

        const stillLive = await fetch(`${base}/healthz`);
        expect(stillLive.status).toBe(200);

        const missing = await fetch(`${base}/nope`);
        expect(missing.status).toBe(404);

        await server.stop();

        await expect(fetch(`${base}/healthz`)).rejects.toThrow();
    });

    it('logs a server error emitted after listen instead of throwing it', async () => {
        const { logger, errors } = capturingLogger();
        const server = new HealthServer({ logger, port: 0, info, readiness: ready });
        await server.start();

        // A post-listen 'error' event would be an unhandled error without a persistent listener.
        const underlying = (server as unknown as { readonly server: import('node:http').Server }).server;
        expect(() => underlying.emit('error', new Error('boom'))).not.toThrow();

        expect(errors).toHaveLength(1);
        expect(errors[0]).toMatchObject({ module: 'health-server' });
        expect(String((errors[0] as ErrorLogFields).err)).toContain('boom');

        await server.stop();
    });
});
