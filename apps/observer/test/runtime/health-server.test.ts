import { describe, it, expect } from '@jest/globals';
import pino from 'pino';
import { HealthServer, type HealthInfo } from '../../src/runtime/health-server.ts';

const silentLogger = (): pino.Logger => pino({ level: 'silent' });

const info = (): HealthInfo => ({
    status: 'ok',
    uptimeSeconds: 12,
    version: '0.0.0',
    network: 'mainnet',
});

describe('health-server', () => {
    it('GET /healthz returns 200 with the health body, unknown path 404, and stop closes', async () => {
        const server = new HealthServer({ logger: silentLogger(), port: 0, info });
        await server.start();
        const base = `http://127.0.0.1:${server.port}`;

        const ok = await fetch(`${base}/healthz`);
        expect(ok.status).toBe(200);
        expect(await ok.json()).toEqual(info());

        const missing = await fetch(`${base}/nope`);
        expect(missing.status).toBe(404);

        await server.stop();

        await expect(fetch(`${base}/healthz`)).rejects.toThrow();
    });
});
