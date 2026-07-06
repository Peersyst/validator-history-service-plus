import { describe, it, expect } from '@jest/globals';
import pino from 'pino';
import type { ErrorLogFields, Logger } from '../../src/runtime/logger.ts';
import { HealthServer, type HealthInfo } from '../../src/runtime/health.ts';

const silentLogger = (): pino.Logger => pino({ level: 'silent' });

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

    it('logs a server error emitted after listen instead of throwing it', async () => {
        const { logger, errors } = capturingLogger();
        const server = new HealthServer({ logger, port: 0, info });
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
