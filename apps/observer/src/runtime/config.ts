import { readFileSync } from 'node:fs';
import type { LogLevel } from './logger.ts';

export interface Config {
    network: string; // NETWORK (default 'mainnet'), the single chain this deployment observes
    nodeEnv: string; // NODE_ENV (default 'development')
    logLevel: LogLevel; // LOG_LEVEL (default 'info'), validated against the union
    healthPort: number; // HEALTH_PORT (default 8080), positive int
    heartbeatIntervalMs: number; // HEARTBEAT_INTERVAL_MS (default 30000), positive int
    version: string; // read from package.json
}

const LOG_LEVELS: readonly LogLevel[] = ['debug', 'info', 'warn', 'error'];

function parseLogLevel(value: string | undefined): LogLevel {
    if (value === undefined) {
        return 'info';
    }
    if ((LOG_LEVELS as readonly string[]).includes(value)) {
        return value as LogLevel;
    }
    throw new Error(`Invalid LOG_LEVEL '${value}', expected one of: ${LOG_LEVELS.join(', ')}`);
}

function parsePositiveInt(name: string, value: string | undefined, fallback: number): number {
    if (value === undefined) {
        return fallback;
    }
    const parsed = Number(value);
    if (!Number.isInteger(parsed) || parsed <= 0) {
        throw new Error(`Invalid ${name} '${value}', expected a positive integer`);
    }
    return parsed;
}

function readVersion(): string {
    const pkgUrl = new URL('../../package.json', import.meta.url);
    const pkg = JSON.parse(readFileSync(pkgUrl, 'utf8')) as { version?: string };
    return pkg.version ?? '0.0.0';
}

export function loadConfig(env: NodeJS.ProcessEnv = process.env): Config {
    return {
        network: env.NETWORK ?? 'mainnet',
        nodeEnv: env.NODE_ENV ?? 'development',
        logLevel: parseLogLevel(env.LOG_LEVEL),
        healthPort: parsePositiveInt('HEALTH_PORT', env.HEALTH_PORT, 8080),
        heartbeatIntervalMs: parsePositiveInt('HEARTBEAT_INTERVAL_MS', env.HEARTBEAT_INTERVAL_MS, 30000),
        version: readVersion(),
    };
}
