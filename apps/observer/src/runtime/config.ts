import { readFileSync } from 'node:fs';
import type { LogLevel } from './logger.ts';

export interface Config {
    network: string; // NETWORK (default 'mainnet'), the single chain this deployment observes
    nodeEnv: string; // NODE_ENV (default 'development')
    logLevel: LogLevel; // LOG_LEVEL (default 'info'), validated against the union
    healthPort: number; // HEALTH_PORT (default 8080), positive int
    heartbeatIntervalMs: number; // HEARTBEAT_INTERVAL_MS (default 30000), positive int
    // DATABASE_URL (default local docker-compose), the single product datastore. Credential-bearing
    // (embeds the DB password), never log this field or interpolate it into errors.
    databaseUrl: string;
    writerMaxBufferedFacts: number; // WRITER_MAX_BUFFERED_FACTS (default 100000), emergency queue limit before dropping oldest samples
    writerBatchSize: number; // WRITER_BATCH_SIZE (default 1000), queue depth that triggers an immediate flush
    writerFlushIntervalMs: number; // WRITER_FLUSH_INTERVAL_MS (default 1000), flush cadence regardless of size
    version: string; // read from package.json
}

const DEFAULT_DATABASE_URL = 'postgres://vhs:vhs@localhost:55432/vhs_plus';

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
    const raw: unknown = JSON.parse(readFileSync(pkgUrl, 'utf8'));
    if (typeof raw === 'object' && raw !== null && 'version' in raw && typeof raw.version === 'string') {
        return raw.version;
    }
    return '0.0.0';
}

export function loadConfig(env: NodeJS.ProcessEnv = process.env): Config {
    const writerMaxBufferedFacts = parsePositiveInt('WRITER_MAX_BUFFERED_FACTS', env.WRITER_MAX_BUFFERED_FACTS, 100000);
    const writerBatchSize = parsePositiveInt('WRITER_BATCH_SIZE', env.WRITER_BATCH_SIZE, 1000);
    if (writerBatchSize > writerMaxBufferedFacts) {
        // Otherwise the size-triggered flush never fires: drops keep the queue pinned below batchSize.
        throw new Error(
            `Invalid WRITER_BATCH_SIZE '${writerBatchSize}', must not exceed WRITER_MAX_BUFFERED_FACTS '${writerMaxBufferedFacts}'`,
        );
    }
    return {
        network: env.NETWORK ?? 'mainnet',
        nodeEnv: env.NODE_ENV ?? 'development',
        logLevel: parseLogLevel(env.LOG_LEVEL),
        healthPort: parsePositiveInt('HEALTH_PORT', env.HEALTH_PORT, 8080),
        heartbeatIntervalMs: parsePositiveInt('HEARTBEAT_INTERVAL_MS', env.HEARTBEAT_INTERVAL_MS, 30000),
        databaseUrl: env.DATABASE_URL || DEFAULT_DATABASE_URL,
        writerMaxBufferedFacts,
        writerBatchSize,
        writerFlushIntervalMs: parsePositiveInt('WRITER_FLUSH_INTERVAL_MS', env.WRITER_FLUSH_INTERVAL_MS, 1000),
        version: readVersion(),
    };
}
