import { describe, it, expect } from '@jest/globals';
import { loadConfig } from '../../src/runtime/config.ts';

describe('config', () => {
    it('applies defaults when env is empty', () => {
        const config = loadConfig({});
        expect(config.network).toBe('mainnet');
        expect(config.nodeEnv).toBe('development');
        expect(config.logLevel).toBe('info');
        expect(config.healthPort).toBe(8080);
        expect(config.heartbeatIntervalMs).toBe(30000);
        expect(typeof config.version).toBe('string');
    });

    it('parses valid env', () => {
        const config = loadConfig({
            NETWORK: 'testnet',
            NODE_ENV: 'production',
            LOG_LEVEL: 'debug',
            HEALTH_PORT: '9090',
            HEARTBEAT_INTERVAL_MS: '5000',
        });
        expect(config.network).toBe('testnet');
        expect(config.nodeEnv).toBe('production');
        expect(config.logLevel).toBe('debug');
        expect(config.healthPort).toBe(9090);
        expect(config.heartbeatIntervalMs).toBe(5000);
    });

    it('throws on invalid LOG_LEVEL', () => {
        expect(() => loadConfig({ LOG_LEVEL: 'verbose' })).toThrow(/Invalid LOG_LEVEL/);
    });

    it('throws on non-positive-int HEALTH_PORT', () => {
        expect(() => loadConfig({ HEALTH_PORT: '0' })).toThrow(/Invalid HEALTH_PORT/);
        expect(() => loadConfig({ HEALTH_PORT: '-1' })).toThrow(/Invalid HEALTH_PORT/);
        expect(() => loadConfig({ HEALTH_PORT: '8.5' })).toThrow(/Invalid HEALTH_PORT/);
        expect(() => loadConfig({ HEALTH_PORT: 'abc' })).toThrow(/Invalid HEALTH_PORT/);
    });

    it('throws on non-positive-int HEARTBEAT_INTERVAL_MS', () => {
        expect(() => loadConfig({ HEARTBEAT_INTERVAL_MS: '0' })).toThrow(/Invalid HEARTBEAT_INTERVAL_MS/);
        expect(() => loadConfig({ HEARTBEAT_INTERVAL_MS: '-100' })).toThrow(/Invalid HEARTBEAT_INTERVAL_MS/);
    });
});
