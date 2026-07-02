import { readFileSync } from 'node:fs';
import { isIP } from 'node:net';
import type { CrawlSeed } from '@vhs-plus/xrpl';
import type { LogLevel } from './logger.ts';

export interface Config {
    network: string; // NETWORK (default 'mainnet')
    nodeEnv: string; // NODE_ENV (default 'development')
    logLevel: LogLevel; // LOG_LEVEL (default 'info')
    healthPort: number; // HEALTH_PORT (default 8080)
    heartbeatIntervalMs: number; // HEARTBEAT_INTERVAL_MS (default 30000)
    databaseUrl: string; // DATABASE_URL (default local docker-compose)
    writerMaxBufferedFacts: number; // WRITER_MAX_BUFFERED_FACTS (default 100000), emergency queue limit before dropping oldest samples
    writerBatchSize: number; // WRITER_BATCH_SIZE (default 1000), queue depth that triggers an immediate flush
    writerFlushIntervalMs: number; // WRITER_FLUSH_INTERVAL_MS (default 1000), flush cadence regardless of size
    crawlSeeds: CrawlSeed[]; // CRAWL_SEEDS, comma-separated host[:port] or [ipv6][:port]
    crawlIntervalMs: number; // CRAWL_INTERVAL_MS (default 120000)
    crawlConcurrency: number; // CRAWL_CONCURRENCY (default 50), max concurrent /crawl fetches
    crawlLedgerRangeThreshold: number; // CRAWL_LEDGER_RANGE (default 100000)
    crawlTimeoutMs: number; // CRAWL_TIMEOUT_MS (default 6000), per-request fetch timeout
    streamWsPorts: readonly number[]; // STREAM_WS_PORTS (default 443,80,6005,6006,51233,51234)
    streamWsProtocols: readonly ('wss' | 'ws')[]; // STREAM_WS_PROTOCOLS (default wss,ws)
    streamConnectTimeoutMs: number; // STREAM_CONNECT_TIMEOUT_MS (default 10000), handshake and subscribe timeout
    streamAttemptBackoffBaseMs: number; // STREAM_ATTEMPT_BACKOFF_BASE_MS (default 1000)
    streamAttemptBackoffMaxMs: number; // STREAM_ATTEMPT_BACKOFF_MAX_MS (default 1800000), cap for candidates that keep failing
    streamReconcileIntervalMs: number; // STREAM_RECONCILE_INTERVAL_MS (default 60000)
    streamConnectConcurrency: number; // STREAM_CONNECT_CONCURRENCY (default 25), max concurrent connect attempts
    streamHealthIntervalMs: number; // STREAM_HEALTH_INTERVAL_MS (default 30000), observer_status sample cadence
    expectedNetworkId: number | null; // NETWORK_ID (default 0 for mainnet, otherwise unset)
    streamValidationMaxLedgerLag: number; // STREAM_VALIDATION_MAX_LEDGER_LAG (default 256), stale validation cutoff behind latest ledger stream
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

function parseOptionalNonNegativeInt(name: string, value: string | undefined, fallback: number | null): number | null {
    const trimmed = value?.trim();
    if (trimmed === undefined || trimmed === '') {
        return fallback;
    }
    const parsed = Number(trimmed);
    if (!/^\d+$/.test(trimmed) || !Number.isInteger(parsed)) {
        throw new Error(`Invalid ${name} '${value}', expected a non-negative integer`);
    }
    return parsed;
}

function defaultNetworkId(network: string): number | null {
    return network.toLowerCase() === 'mainnet' ? 0 : null;
}

function parseCrawlSeedPort(entry: string, portText: string): number {
    const port = Number(portText);
    if (!/^\d+$/.test(portText) || port < 1 || port > 65535) {
        throw new Error(`Invalid CRAWL_SEEDS entry '${entry}', port must be an integer between 1 and 65535`);
    }
    return port;
}

function parseCrawlSeed(entry: string): CrawlSeed {
    if (entry.startsWith('[')) {
        const closeBracket = entry.indexOf(']');
        if (closeBracket === -1) {
            throw new Error(`Invalid CRAWL_SEEDS entry '${entry}', expected host[:port] or [ipv6][:port]`);
        }
        const host = entry.slice(1, closeBracket);
        if (host === '' || isIP(host) !== 6) {
            throw new Error(`Invalid CRAWL_SEEDS entry '${entry}', expected bracketed IPv6 literal`);
        }
        const suffix = entry.slice(closeBracket + 1);
        if (suffix === '') {
            return { host, port: undefined };
        }
        if (!suffix.startsWith(':')) {
            throw new Error(`Invalid CRAWL_SEEDS entry '${entry}', expected host[:port] or [ipv6][:port]`);
        }
        return { host, port: parseCrawlSeedPort(entry, suffix.slice(1)) };
    }

    const firstColon = entry.indexOf(':');
    if (firstColon === -1) {
        return { host: entry, port: undefined };
    }

    if (firstColon !== entry.lastIndexOf(':')) {
        if (isIP(entry) === 6) {
            return { host: entry, port: undefined };
        }
        throw new Error(`Invalid CRAWL_SEEDS entry '${entry}', expected host[:port] or [ipv6][:port]`);
    }

    const host = entry.slice(0, firstColon);
    if (host === '') {
        throw new Error(`Invalid CRAWL_SEEDS entry '${entry}', expected host[:port]`);
    }
    return { host, port: parseCrawlSeedPort(entry, entry.slice(firstColon + 1)) };
}

function parseCrawlSeeds(value: string | undefined): CrawlSeed[] {
    if (value === undefined || value.trim() === '') {
        return [];
    }
    return value
        .split(',')
        .map((entry) => entry.trim())
        .filter((entry) => entry !== '')
        .map(parseCrawlSeed);
}

const DEFAULT_STREAM_WS_PORTS: readonly number[] = [443, 80, 6005, 6006, 51233, 51234];
const DEFAULT_STREAM_WS_PROTOCOLS: readonly ('wss' | 'ws')[] = ['wss', 'ws'];

function parseStreamWsPorts(value: string | undefined): readonly number[] {
    if (value === undefined || value.trim() === '') {
        return DEFAULT_STREAM_WS_PORTS;
    }
    return value
        .split(',')
        .map((entry) => entry.trim())
        .filter((entry) => entry !== '')
        .map((entry) => {
            const port = Number(entry);
            if (!/^\d+$/.test(entry) || port < 1 || port > 65535) {
                throw new Error(`Invalid STREAM_WS_PORTS entry '${entry}', expected an integer between 1 and 65535`);
            }
            return port;
        });
}

function parseStreamWsProtocols(value: string | undefined): readonly ('wss' | 'ws')[] {
    if (value === undefined || value.trim() === '') {
        return DEFAULT_STREAM_WS_PROTOCOLS;
    }
    return value
        .split(',')
        .map((entry) => entry.trim())
        .filter((entry) => entry !== '')
        .map((entry) => {
            if (entry !== 'wss' && entry !== 'ws') {
                throw new Error(`Invalid STREAM_WS_PROTOCOLS entry '${entry}', expected 'wss' or 'ws'`);
            }
            return entry;
        });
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
    const network = env.NETWORK ?? 'mainnet';
    const writerMaxBufferedFacts = parsePositiveInt('WRITER_MAX_BUFFERED_FACTS', env.WRITER_MAX_BUFFERED_FACTS, 100000);
    const writerBatchSize = parsePositiveInt('WRITER_BATCH_SIZE', env.WRITER_BATCH_SIZE, 1000);
    if (writerBatchSize > writerMaxBufferedFacts) {
        // Otherwise the size-triggered flush never fires: drops keep the queue pinned below batchSize.
        throw new Error(
            `Invalid WRITER_BATCH_SIZE '${writerBatchSize}', must not exceed WRITER_MAX_BUFFERED_FACTS '${writerMaxBufferedFacts}'`,
        );
    }
    const streamAttemptBackoffBaseMs = parsePositiveInt(
        'STREAM_ATTEMPT_BACKOFF_BASE_MS',
        env.STREAM_ATTEMPT_BACKOFF_BASE_MS,
        1000,
    );
    const streamAttemptBackoffMaxMs = parsePositiveInt(
        'STREAM_ATTEMPT_BACKOFF_MAX_MS',
        env.STREAM_ATTEMPT_BACKOFF_MAX_MS,
        1800000,
    );
    if (streamAttemptBackoffMaxMs < streamAttemptBackoffBaseMs) {
        // A cap below the base would make the backoff schedule meaningless.
        throw new Error(
            `Invalid STREAM_ATTEMPT_BACKOFF_MAX_MS '${streamAttemptBackoffMaxMs}', must be at least STREAM_ATTEMPT_BACKOFF_BASE_MS '${streamAttemptBackoffBaseMs}'`,
        );
    }
    return {
        network,
        nodeEnv: env.NODE_ENV ?? 'development',
        logLevel: parseLogLevel(env.LOG_LEVEL),
        healthPort: parsePositiveInt('HEALTH_PORT', env.HEALTH_PORT, 8080),
        heartbeatIntervalMs: parsePositiveInt('HEARTBEAT_INTERVAL_MS', env.HEARTBEAT_INTERVAL_MS, 30000),
        databaseUrl: env.DATABASE_URL || DEFAULT_DATABASE_URL,
        writerMaxBufferedFacts,
        writerBatchSize,
        writerFlushIntervalMs: parsePositiveInt('WRITER_FLUSH_INTERVAL_MS', env.WRITER_FLUSH_INTERVAL_MS, 1000),
        crawlSeeds: parseCrawlSeeds(env.CRAWL_SEEDS),
        crawlIntervalMs: parsePositiveInt('CRAWL_INTERVAL_MS', env.CRAWL_INTERVAL_MS, 120000),
        crawlConcurrency: parsePositiveInt('CRAWL_CONCURRENCY', env.CRAWL_CONCURRENCY, 50),
        crawlLedgerRangeThreshold: parsePositiveInt('CRAWL_LEDGER_RANGE', env.CRAWL_LEDGER_RANGE, 100000),
        crawlTimeoutMs: parsePositiveInt('CRAWL_TIMEOUT_MS', env.CRAWL_TIMEOUT_MS, 6000),
        streamWsPorts: parseStreamWsPorts(env.STREAM_WS_PORTS),
        streamWsProtocols: parseStreamWsProtocols(env.STREAM_WS_PROTOCOLS),
        streamConnectTimeoutMs: parsePositiveInt('STREAM_CONNECT_TIMEOUT_MS', env.STREAM_CONNECT_TIMEOUT_MS, 10000),
        streamAttemptBackoffBaseMs,
        streamAttemptBackoffMaxMs,
        streamReconcileIntervalMs: parsePositiveInt(
            'STREAM_RECONCILE_INTERVAL_MS',
            env.STREAM_RECONCILE_INTERVAL_MS,
            60000,
        ),
        streamConnectConcurrency: parsePositiveInt('STREAM_CONNECT_CONCURRENCY', env.STREAM_CONNECT_CONCURRENCY, 25),
        streamHealthIntervalMs: parsePositiveInt('STREAM_HEALTH_INTERVAL_MS', env.STREAM_HEALTH_INTERVAL_MS, 30000),
        expectedNetworkId: parseOptionalNonNegativeInt('NETWORK_ID', env.NETWORK_ID, defaultNetworkId(network)),
        streamValidationMaxLedgerLag: parsePositiveInt(
            'STREAM_VALIDATION_MAX_LEDGER_LAG',
            env.STREAM_VALIDATION_MAX_LEDGER_LAG,
            256,
        ),
        version: readVersion(),
    };
}
