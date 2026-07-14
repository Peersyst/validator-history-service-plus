import { isIP } from 'node:net';
import { parsePublisherMasterPublicKey, Result } from '@vhs-plus/domain';
import { MAX_FACT_ROWS_PER_INSERT, VALIDATION_PARTITION_LEDGERS, type PostgresSslOptions } from '@vhs-plus/postgres';
import type { CrawlSeed, ValidatorListPublisherConfig } from '@vhs-plus/xrpl';
import { PROBE_PING_JITTER_FRACTION } from '../workers/probe/policy.ts';
import type { LogLevel } from './logger.ts';

export type NodeEnvironment = 'development' | 'test' | 'production';

export interface Config {
    network: string; // NETWORK (default 'mainnet')
    nodeEnv: NodeEnvironment; // NODE_ENV (default 'development')
    logLevel: LogLevel; // LOG_LEVEL (default 'info')
    healthPort: number; // HEALTH_PORT (default 8080)
    heartbeatIntervalMs: number; // HEARTBEAT_INTERVAL_MS (default 30000)
    databaseUrl: string; // DATABASE_URL (default local docker-compose)
    postgresPoolMax: number; // POSTGRES_POOL_MAX (default 10)
    postgresIdleTimeoutMs: number; // POSTGRES_IDLE_TIMEOUT_MS (default 10000)
    postgresConnectTimeoutMs: number; // POSTGRES_CONNECT_TIMEOUT_MS (default 5000)
    postgresQueryTimeoutMs: number; // POSTGRES_QUERY_TIMEOUT_MS (default 30000), client and statement deadline
    postgresIdleInTransactionTimeoutMs: number; // POSTGRES_IDLE_IN_TRANSACTION_TIMEOUT_MS (default 30000)
    postgresMaxLifetimeSeconds: number; // POSTGRES_MAX_LIFETIME_SECONDS (default 300)
    postgresSsl: PostgresSslOptions; // POSTGRES_SSL_MODE and POSTGRES_SSL_CA
    readinessMinConnectedNodes: number; // READINESS_MIN_CONNECTED_NODES (default 2)
    readinessStreamStaleMs: number; // READINESS_STREAM_STALE_MS (default 120000)
    writerMaxBufferedFacts: number; // WRITER_MAX_BUFFERED_FACTS (default 100000), emergency queue limit before dropping oldest samples
    writerBatchSize: number; // WRITER_BATCH_SIZE (default 1000), queue depth that triggers an immediate flush
    writerFlushIntervalMs: number; // WRITER_FLUSH_INTERVAL_MS (default 1000), flush cadence regardless of size
    shutdownGraceMs: number; // SHUTDOWN_GRACE_MS (default 43000), cooperative cancellation deadline
    shutdownWatchdogMs: number; // SHUTDOWN_WATCHDOG_MS (default 45000), hard process-exit deadline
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
    streamValidationMaxLedgerLag: number; // STREAM_VALIDATION_MAX_LEDGER_LAG (default 256), stale validation cutoff behind the agreed ledger index
    validationHotWindowLedgers: number; // VALIDATION_HOT_WINDOW_LEDGERS (default 1024), ingestion window around the agreed ledger index, a multiple of the validation partition size
    compactionIntervalMs: number; // COMPACTION_INTERVAL_MS (default 300000)
    rollupHourlyRetentionDays: number; // ROLLUP_HOURLY_RETENTION_DAYS (default 7, floor 2 so the daily aggregation never races the prune)
    rollupDailyRetentionDays: number; // ROLLUP_DAILY_RETENTION_DAYS (default 0, 0 keeps forever)
    retentionDays: number; // RETENTION_DAYS (default 90, 0 keeps forever), row-retention window for the flat ops and operational tables
    nodePeerListingRetentionDays: number; // NODE_PEER_LISTING_RETENTION_DAYS (default 30, 0 keeps closed intervals forever)
    retentionIntervalMs: number; // RETENTION_INTERVAL_MS (default 86400000, daily), row-retention worker cadence
    unlPublishers: readonly ValidatorListPublisherConfig[]; // UNL_PUBLISHERS JSON, defaults to mainnet Ripple and XRPLF
    unlRefreshIntervalMs: number; // UNL_REFRESH_INTERVAL_MS (default 3600000)
    unlFetchTimeoutMs: number; // UNL_FETCH_TIMEOUT_MS (default 10000)
    unlFetchConcurrency: number; // UNL_FETCH_CONCURRENCY (default 4)
    manifestRpcUrls: readonly string[]; // MANIFEST_RPC_URLS comma-separated, mandatory
    manifestRpcMinIntervalMs: number; // MANIFEST_RPC_MIN_INTERVAL_MS (default 1000)
    manifestRpcTimeoutMs: number; // MANIFEST_RPC_TIMEOUT_MS (default 10000), per-request manifest RPC fetch timeout
    ledgerBackfillRpcUrls: readonly string[]; // LEDGER_BACKFILL_RPC_URLS, at least two distinct archive-capable URLs
    ledgerBackfillTimeoutMs: number; // LEDGER_BACKFILL_TIMEOUT_MS (default 10000)
    ledgerBackfillConcurrency: number; // LEDGER_BACKFILL_CONCURRENCY (default 4), global request ceiling
    negativeUnlCheckIntervalMs: number; // NEGATIVE_UNL_CHECK_INTERVAL_MS, alias NEGATIVE_UNL_REFRESH_INTERVAL_MS (default 5000)
    negativeUnlRefreshGraceMs: number; // NEGATIVE_UNL_REFRESH_GRACE_MS, alias NEGATIVE_UNL_GRACE_PERIOD_MS (default 30000)
    amendmentRefreshIntervalMs: number; // AMENDMENT_REFRESH_INTERVAL_MS (default 3600000)
    ledgerStateRpcTimeoutMs: number; // LEDGER_STATE_RPC_TIMEOUT_MS (default 10000), negative-unl and feature reads
    probePingIntervalMs: number; // PROBE_PING_INTERVAL_MS (default 15000), jittered +/-20% per connection
    probePongTimeoutMs: number; // PROBE_PONG_TIMEOUT_MS (default 10000)
    probeConnectTimeoutMs: number; // PROBE_CONNECT_TIMEOUT_MS (default 10000)
    probeHandshakeTimeoutMs: number; // PROBE_HANDSHAKE_TIMEOUT_MS (default 10000)
    probeMaxConnections: number; // PROBE_MAX_CONNECTIONS (default 150), ceiling on open+opening peer sockets
    probeConnectCooldownMs: number; // PROBE_CONNECT_COOLDOWN_MS (default 900000)
    probeTargetRecencyMs: number; // PROBE_TARGET_RECENCY_MS (default 3 * crawlIntervalMs)
    probeReconcileIntervalMs: number; // PROBE_RECONCILE_INTERVAL_MS (default crawlIntervalMs)
    probeHotWindowMs: number; // PROBE_HOT_WINDOW_MS (default 3600000), raw node_probe retained-raw window
    geoRefreshIntervalMs: number; // GEO_REFRESH_INTERVAL_MS (default 3600000)
    geoStalenessDays: number; // GEO_STALENESS_DAYS (default 6)
    geoTargetRecencyMs: number; // GEO_TARGET_RECENCY_MS (default 3 * crawlIntervalMs)
    geoLookupTimeoutMs: number; // GEO_LOOKUP_TIMEOUT_MS (default 10000)
    geoConcurrency: number; // GEO_CONCURRENCY (default 4)
    version: string; // VERSION (default '0.0.0')
}

const DEFAULT_DATABASE_URL = 'postgres://vhs:vhs@localhost:55432/vhs_plus';

class InvalidConfigurationError extends Error {
    readonly _tag: string;

    constructor(setting: string, message: string) {
        super(message);
        this.name = 'InvalidConfigurationError';
        this._tag = `InvalidConfig_${setting}`;
    }
}

// Floor for the raw validation hot window, in ledgers. See the validation in loadConfig for the rule.
const VALIDATION_HOT_WINDOW_MIN_LEDGERS = 1024;

// A genuinely absent variable keeps its default (dev convenience). A present-but-empty or whitespace
// value is a misconfiguration, not a request for the default, so it fails fast like the other knobs.
function parseNetwork(value: string | undefined): string {
    if (value === undefined) {
        return 'mainnet';
    }
    const trimmed = value.trim();
    if (trimmed === '') {
        throw new Error(`Invalid NETWORK '${value}', expected a non-empty string`);
    }
    // Return the trimmed value so accidental padding (for example ' mainnet' copied from an env file)
    // still matches the mainnet default checks for network id and UNL publishers.
    return trimmed;
}

function parseDatabaseUrl(value: string | undefined): string {
    if (value === undefined) {
        return DEFAULT_DATABASE_URL;
    }
    if (value.trim() === '') {
        throw new Error(`Invalid DATABASE_URL '${value}', expected a non-empty connection string`);
    }
    return value;
}

const NODE_ENVIRONMENTS: readonly NodeEnvironment[] = ['development', 'test', 'production'];

function parseNodeEnvironment(value: string | undefined): NodeEnvironment {
    if (value === undefined) {
        return 'development';
    }
    if ((NODE_ENVIRONMENTS as readonly string[]).includes(value)) {
        return value as NodeEnvironment;
    }
    throw new Error(`Invalid NODE_ENV '${value}', expected one of: ${NODE_ENVIRONMENTS.join(', ')}`);
}

function parsePostgresSsl(
    nodeEnv: NodeEnvironment,
    modeValue: string | undefined,
    caValue: string | undefined,
): PostgresSslOptions {
    if (nodeEnv === 'production' && modeValue !== 'verify-full') {
        throw new Error('Invalid POSTGRES_SSL_MODE, production requires explicit verify-full');
    }

    const mode = modeValue ?? 'disable';
    if (mode !== 'disable' && mode !== 'require' && mode !== 'verify-full') {
        throw new Error(`Invalid POSTGRES_SSL_MODE '${mode}', expected one of: disable, require, verify-full`);
    }
    if (mode === 'require') {
        return { mode };
    }
    if (mode === 'verify-full') {
        if (caValue === undefined || caValue.trim() === '') {
            throw new Error('Invalid POSTGRES_SSL_CA, verify-full requires a non-empty CA');
        }
        return { mode, ca: caValue };
    }
    return { mode };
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

function parseDecimalSafeInteger(
    text: string,
    minimum: number,
    maximum: number,
    errorMessage: string,
): number {
    const parsed = Number(text);
    if (!/^\d+$/.test(text) || !Number.isSafeInteger(parsed) || parsed < minimum || parsed > maximum) {
        throw new Error(errorMessage);
    }
    return parsed;
}

function parsePositiveInt(name: string, value: string | undefined, fallback: number): number {
    const text = value ?? String(fallback);
    return parseDecimalSafeInteger(
        text,
        1,
        Number.MAX_SAFE_INTEGER,
        `Invalid ${name} '${text}', expected a positive integer`,
    );
}

const MAX_TIMER_DELAY_MS = 2_147_483_647;
const MAX_TIMER_DELAY_SECONDS = Math.floor(MAX_TIMER_DELAY_MS / 1000);
// Account for the worker's maximum positive jitter before passing the delay to setTimeout.
const MAX_JITTERED_PING_INTERVAL_MS = Math.floor((MAX_TIMER_DELAY_MS + 0.5) / (1 + PROBE_PING_JITTER_FRACTION));

function parseMilliseconds(
    name: string,
    value: string | undefined,
    fallback: number,
    maximum = MAX_TIMER_DELAY_MS,
): number {
    const text = value ?? String(fallback);
    return parseDecimalSafeInteger(
        text,
        1,
        maximum,
        `Invalid ${name} '${text}', expected a positive safe integer no greater than ${maximum}`,
    );
}

function parseTimerSeconds(name: string, value: string | undefined, fallback: number): number {
    const text = value ?? String(fallback);
    return parseDecimalSafeInteger(
        text,
        1,
        MAX_TIMER_DELAY_SECONDS,
        `Invalid ${name} '${text}', expected a positive safe integer no greater than ${MAX_TIMER_DELAY_SECONDS}`,
    );
}

function parseMillisecondsWithAlias(
    name: string,
    value: string | undefined,
    aliasName: string,
    aliasValue: string | undefined,
    fallback: number,
): number {
    if (value !== undefined) {
        return parseMilliseconds(name, value, fallback);
    }
    return parseMilliseconds(aliasName, aliasValue, fallback);
}

function parseNonNegativeIntWithAlias(
    name: string,
    value: string | undefined,
    aliasName: string,
    aliasValue: string | undefined,
    fallback: number,
): number {
    if (value !== undefined) {
        return parseNonNegativeInt(name, value, fallback);
    }
    return parseNonNegativeInt(aliasName, aliasValue, fallback);
}

function parseNonNegativeInt(name: string, value: string | undefined, fallback: number): number {
    const text = value ?? String(fallback);
    return parseDecimalSafeInteger(
        text,
        0,
        Number.MAX_SAFE_INTEGER,
        `Invalid ${name} '${text}', expected a non-negative integer`,
    );
}

function isPortInRange(text: string): boolean {
    return /^\d+$/.test(text) && Number(text) >= 1 && Number(text) <= 65535;
}

function parsePort(name: string, value: string | undefined, fallback: number): number {
    if (value === undefined) {
        return fallback;
    }
    if (!isPortInRange(value)) {
        throw new Error(`Invalid ${name} '${value}', expected an integer between 1 and 65535`);
    }
    return Number(value);
}

function parseOptionalNonNegativeInt(name: string, value: string | undefined, fallback: number | null): number | null {
    const trimmed = value?.trim();
    if (trimmed === undefined || trimmed === '') {
        return fallback;
    }
    return parseDecimalSafeInteger(
        trimmed,
        0,
        Number.MAX_SAFE_INTEGER,
        `Invalid ${name} '${value}', expected a non-negative integer`,
    );
}

function defaultNetworkId(network: string): number | null {
    return network.toLowerCase() === 'mainnet' ? 0 : null;
}

function parseCrawlSeedPort(entry: string, portText: string): number {
    if (!isPortInRange(portText)) {
        throw new Error(`Invalid CRAWL_SEEDS entry '${entry}', port must be an integer between 1 and 65535`);
    }
    return Number(portText);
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

function splitCsv(value: string): string[] {
    return value
        .split(',')
        .map((entry) => entry.trim())
        .filter((entry) => entry !== '');
}

// Seeds have no network default: unlike UNL publishers, there is no fallback list, and the crawler
// is wired unconditionally, so at least one seed is mandatory. An absent, blank, or comma-only value
// resolves to zero seeds and fails fast like the other knobs.
function parseCrawlSeeds(value: string | undefined): CrawlSeed[] {
    const seeds = value === undefined ? [] : splitCsv(value).map(parseCrawlSeed);
    if (seeds.length === 0) {
        throw new Error(
            `Invalid CRAWL_SEEDS '${value ?? ''}', expected at least one comma-separated host[:port] or [ipv6][:port]`,
        );
    }
    return seeds;
}

const DEFAULT_STREAM_WS_PORTS: readonly number[] = [443, 80, 6005, 6006, 51233, 51234];
const DEFAULT_STREAM_WS_PROTOCOLS: readonly ('wss' | 'ws')[] = ['wss', 'ws'];

function parseStreamWsPorts(value: string | undefined): readonly number[] {
    if (value === undefined || value.trim() === '') {
        return DEFAULT_STREAM_WS_PORTS;
    }
    const ports = splitCsv(value).map((entry) => {
        if (!isPortInRange(entry)) {
            throw new Error(`Invalid STREAM_WS_PORTS entry '${entry}', expected an integer between 1 and 65535`);
        }
        return Number(entry);
    });
    if (ports.length === 0) {
        throw new Error(`Invalid STREAM_WS_PORTS '${value}', expected at least one port`);
    }
    return ports;
}

function parseStreamWsProtocols(value: string | undefined): readonly ('wss' | 'ws')[] {
    if (value === undefined || value.trim() === '') {
        return DEFAULT_STREAM_WS_PROTOCOLS;
    }
    const protocols = splitCsv(value).map((entry) => {
        if (entry !== 'wss' && entry !== 'ws') {
            throw new Error(`Invalid STREAM_WS_PROTOCOLS entry '${entry}', expected 'wss' or 'ws'`);
        }
        return entry;
    });
    if (protocols.length === 0) {
        throw new Error(`Invalid STREAM_WS_PROTOCOLS '${value}', expected at least one protocol`);
    }
    return protocols;
}

const MAINNET_UNL_PUBLISHERS = [
    {
        name: 'Ripple',
        uri: 'https://vl.ripple.com',
        publisherPublicKey: 'ED2677ABFFD1B33AC6FBC3062B71F1E8397C1505E1C42C64D11AD1B28FF73F4734',
    },
    {
        name: 'XRPLF',
        uri: 'https://unl.xrplf.org',
        publisherPublicKey: 'ED42AEC58B701EEBB77356FFFEC26F83C1F0407263530F068C7C73D392C7E06FD1',
    },
] as const;

function parseUnlPublishers(value: string | undefined, network: string): readonly ValidatorListPublisherConfig[] {
    if (value === undefined || value.trim() === '') {
        return network.toLowerCase() === 'mainnet' ? MAINNET_UNL_PUBLISHERS.map(parseUnlPublisherConfig) : [];
    }
    let parsed: unknown;
    try {
        parsed = JSON.parse(value);
    } catch {
        throw new Error('Invalid UNL_PUBLISHERS, expected a JSON array');
    }
    if (!Array.isArray(parsed)) {
        throw new Error('Invalid UNL_PUBLISHERS, expected a JSON array');
    }
    return parsed.map(parseUnlPublisherConfig);
}

function parseHttpUrl(value: string, errorMessage: string): string {
    try {
        const parsed = new URL(value);
        if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
            throw new Error('unsupported protocol');
        }
        return parsed.toString();
    } catch {
        throw new Error(errorMessage);
    }
}

function parseUnlPublisherConfig(value: unknown): ValidatorListPublisherConfig {
    if (typeof value !== 'object' || value === null || Array.isArray(value)) {
        throw new Error('Invalid UNL_PUBLISHERS entry, expected an object');
    }
    const record = value as Record<string, unknown>;
    if (typeof record.name !== 'string' || record.name.trim() === '') {
        throw new Error('Invalid UNL_PUBLISHERS entry, name must be a non-empty string');
    }
    if (typeof record.uri !== 'string' || record.uri.trim() === '') {
        throw new Error('Invalid UNL_PUBLISHERS entry, uri must be a non-empty string');
    }
    const uri = parseHttpUrl(record.uri, 'Invalid UNL_PUBLISHERS entry, uri must be an HTTP or HTTPS URL');
    const publisherPublicKey = parsePublisherMasterPublicKey(record.publisherPublicKey);
    if (Result.isError(publisherPublicKey)) {
        throw new Error(`Invalid UNL_PUBLISHERS entry, publisherPublicKey ${publisherPublicKey.error.reason}`);
    }
    return { name: record.name, uri, publisherPublicKey: publisherPublicKey.value };
}

function parseManifestRpcUrls(value: string | undefined): readonly string[] {
    const urls = value === undefined ? [] : splitCsv(value);
    if (urls.length === 0) {
        throw new Error(`Invalid MANIFEST_RPC_URLS '${value ?? ''}', expected at least one comma-separated URL`);
    }
    return urls.map((url) => parseHttpUrl(url, 'Invalid MANIFEST_RPC_URLS, every entry must be an HTTP or HTTPS URL'));
}

function parseLedgerBackfillRpcUrls(value: string | undefined): readonly string[] {
    const urls = value === undefined ? [] : splitCsv(value);
    if (urls.length < 2) {
        throw new Error('Invalid LEDGER_BACKFILL_RPC_URLS, expected at least two comma-separated URLs');
    }
    const canonicalUrls = urls.map((url) =>
        parseHttpUrl(url, 'Invalid LEDGER_BACKFILL_RPC_URLS, every entry must be an HTTP or HTTPS URL'),
    );
    if (new Set(canonicalUrls).size !== canonicalUrls.length) {
        throw new Error('Invalid LEDGER_BACKFILL_RPC_URLS, URLs must be distinct');
    }
    return canonicalUrls;
}

function parseVersion(value: string | undefined): string {
    if (value === undefined) {
        return '0.0.0';
    }
    const trimmed = value.trim();
    if (trimmed === '') {
        throw new Error(`Invalid VERSION '${value}', expected a non-empty string`);
    }
    return trimmed;
}

type RuntimeConfig = Pick<
    Config,
    | 'network'
    | 'nodeEnv'
    | 'logLevel'
    | 'healthPort'
    | 'heartbeatIntervalMs'
    | 'databaseUrl'
    | 'postgresPoolMax'
    | 'postgresIdleTimeoutMs'
    | 'postgresConnectTimeoutMs'
    | 'postgresQueryTimeoutMs'
    | 'postgresIdleInTransactionTimeoutMs'
    | 'postgresMaxLifetimeSeconds'
    | 'postgresSsl'
    | 'readinessMinConnectedNodes'
    | 'readinessStreamStaleMs'
    | 'shutdownGraceMs'
    | 'shutdownWatchdogMs'
>;

type WriterConfig = Pick<Config, 'writerMaxBufferedFacts' | 'writerBatchSize' | 'writerFlushIntervalMs'>;

type CrawlConfig = Pick<
    Config,
    'crawlSeeds' | 'crawlIntervalMs' | 'crawlConcurrency' | 'crawlLedgerRangeThreshold' | 'crawlTimeoutMs'
>;

type StreamConfig = Pick<
    Config,
    | 'streamWsPorts'
    | 'streamWsProtocols'
    | 'streamConnectTimeoutMs'
    | 'streamAttemptBackoffBaseMs'
    | 'streamAttemptBackoffMaxMs'
    | 'streamReconcileIntervalMs'
    | 'streamConnectConcurrency'
    | 'streamHealthIntervalMs'
    | 'expectedNetworkId'
    | 'streamValidationMaxLedgerLag'
    | 'validationHotWindowLedgers'
>;

type RetentionConfig = Pick<
    Config,
    | 'compactionIntervalMs'
    | 'rollupHourlyRetentionDays'
    | 'rollupDailyRetentionDays'
    | 'retentionDays'
    | 'nodePeerListingRetentionDays'
    | 'retentionIntervalMs'
>;

type LedgerStateConfig = Pick<
    Config,
    | 'unlPublishers'
    | 'unlRefreshIntervalMs'
    | 'unlFetchTimeoutMs'
    | 'unlFetchConcurrency'
    | 'manifestRpcUrls'
    | 'manifestRpcMinIntervalMs'
    | 'manifestRpcTimeoutMs'
    | 'ledgerBackfillRpcUrls'
    | 'ledgerBackfillTimeoutMs'
    | 'ledgerBackfillConcurrency'
    | 'negativeUnlCheckIntervalMs'
    | 'negativeUnlRefreshGraceMs'
    | 'amendmentRefreshIntervalMs'
    | 'ledgerStateRpcTimeoutMs'
>;

type ProbeAndGeoConfig = Pick<
    Config,
    | 'probePingIntervalMs'
    | 'probePongTimeoutMs'
    | 'probeConnectTimeoutMs'
    | 'probeHandshakeTimeoutMs'
    | 'probeMaxConnections'
    | 'probeConnectCooldownMs'
    | 'probeTargetRecencyMs'
    | 'probeReconcileIntervalMs'
    | 'probeHotWindowMs'
    | 'geoRefreshIntervalMs'
    | 'geoStalenessDays'
    | 'geoTargetRecencyMs'
    | 'geoLookupTimeoutMs'
    | 'geoConcurrency'
>;

type StreamAdmissionConfig = Pick<
    StreamConfig,
    | 'streamAttemptBackoffBaseMs'
    | 'streamAttemptBackoffMaxMs'
    | 'streamValidationMaxLedgerLag'
    | 'validationHotWindowLedgers'
>;

type ProbeTimingConfig = Pick<ProbeAndGeoConfig, 'probePingIntervalMs' | 'probePongTimeoutMs'>;

type ShutdownAndPostgresDeadlineConfig = Pick<
    RuntimeConfig,
    'shutdownGraceMs' | 'shutdownWatchdogMs' | 'postgresConnectTimeoutMs' | 'postgresQueryTimeoutMs'
>;

function parseWriterConfig(env: NodeJS.ProcessEnv): WriterConfig {
    const writerMaxBufferedFacts = parsePositiveInt('WRITER_MAX_BUFFERED_FACTS', env.WRITER_MAX_BUFFERED_FACTS, 100000);
    const writerBatchSize = parsePositiveInt('WRITER_BATCH_SIZE', env.WRITER_BATCH_SIZE, 1000);
    if (writerBatchSize > writerMaxBufferedFacts) {
        // Otherwise the size-triggered flush never fires: drops keep the queue pinned below batchSize.
        throw new Error(
            `Invalid WRITER_BATCH_SIZE '${writerBatchSize}', must not exceed WRITER_MAX_BUFFERED_FACTS '${writerMaxBufferedFacts}'`,
        );
    }
    if (writerBatchSize > MAX_FACT_ROWS_PER_INSERT) {
        // MAX_FACT_ROWS_PER_INSERT is owned by packages/postgres, derived from the queued fact schema
        // beside the fact-batch routing. Above it an oversized batch makes every chunked INSERT exceed Postgres's 65535
        // bind-parameter cap, so the group requeues whole and retries at the same size forever (flushGroup).
        throw new Error(
            `Invalid WRITER_BATCH_SIZE '${writerBatchSize}', must not exceed '${MAX_FACT_ROWS_PER_INSERT}', the Postgres bind-parameter ceiling for the widest queued fact row`,
        );
    }

    return {
        writerMaxBufferedFacts,
        writerBatchSize,
        writerFlushIntervalMs: parseMilliseconds('WRITER_FLUSH_INTERVAL_MS', env.WRITER_FLUSH_INTERVAL_MS, 1000),
    };
}

function parseStreamAdmissionConfig(env: NodeJS.ProcessEnv): StreamAdmissionConfig {
    const streamAttemptBackoffBaseMs = parseMilliseconds(
        'STREAM_ATTEMPT_BACKOFF_BASE_MS',
        env.STREAM_ATTEMPT_BACKOFF_BASE_MS,
        1000,
    );
    const streamAttemptBackoffMaxMs = parseMilliseconds(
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

    const validationHotWindowLedgers = parsePositiveInt(
        'VALIDATION_HOT_WINDOW_LEDGERS',
        env.VALIDATION_HOT_WINDOW_LEDGERS,
        1024,
    );
    if (
        validationHotWindowLedgers < VALIDATION_HOT_WINDOW_MIN_LEDGERS ||
        validationHotWindowLedgers % VALIDATION_PARTITION_LEDGERS !== 0
    ) {
        // Two rules guard compaction correctness. Alignment: a window that is not a multiple of the
        // partition size would place its lower edge inside a partition, so compaction could not drop a
        // fully-aged partition without cutting into still-hot data. Floor: hourly rollups only compact a
        // clock hour once the retained raw span (window to 2x window) fully covers it, so the span must
        // exceed one hour plus one partition step at the fastest plausible ledger cadence (about 3 seconds);
        // below 1024 most hours would be dropped without ever being rolled up, silently losing history.
        throw new Error(
            `Invalid VALIDATION_HOT_WINDOW_LEDGERS '${validationHotWindowLedgers}', must be at least '${VALIDATION_HOT_WINDOW_MIN_LEDGERS}' and an exact multiple of VALIDATION_PARTITION_LEDGERS '${VALIDATION_PARTITION_LEDGERS}'`,
        );
    }

    const streamValidationMaxLedgerLag = parsePositiveInt(
        'STREAM_VALIDATION_MAX_LEDGER_LAG',
        env.STREAM_VALIDATION_MAX_LEDGER_LAG,
        256,
    );
    if (streamValidationMaxLedgerLag > validationHotWindowLedgers) {
        // The two knobs set the lower bound near the agreed ledger index independently: the converter
        // drops a validation below agreed - lag, the quorum admits one only above agreed - hotWindow. A
        // lag wider than the window lets the converter dedup and signature-verify validations the
        // admission gate then drops as outside_hot_window, paying CPU for facts that never land. Keep the
        // lag inside the window.
        throw new Error(
            `Invalid STREAM_VALIDATION_MAX_LEDGER_LAG '${streamValidationMaxLedgerLag}', must not exceed VALIDATION_HOT_WINDOW_LEDGERS '${validationHotWindowLedgers}'`,
        );
    }

    return {
        streamAttemptBackoffBaseMs,
        streamAttemptBackoffMaxMs,
        streamValidationMaxLedgerLag,
        validationHotWindowLedgers,
    };
}

function parseRollupHourlyRetentionDays(env: NodeJS.ProcessEnv): number {
    const rollupHourlyRetentionDays = parsePositiveInt(
        'ROLLUP_HOURLY_RETENTION_DAYS',
        env.ROLLUP_HOURLY_RETENTION_DAYS,
        7,
    );
    if (rollupHourlyRetentionDays < 2) {
        // The daily rollup for day D is aggregated from D's hourly rows shortly after midnight, once
        // coverage crosses it. With a 1-day retention the prune can delete D's earliest hours minutes
        // before that aggregation runs, silently undercounting the daily row. Two days is the floor
        // that removes the race with the same 2x margin the partition window uses.
        throw new Error(
            `Invalid ROLLUP_HOURLY_RETENTION_DAYS '${rollupHourlyRetentionDays}', must be at least 2 so a day is aggregated before its hourly rows can be pruned`,
        );
    }
    return rollupHourlyRetentionDays;
}

function parseProbeTimingConfig(env: NodeJS.ProcessEnv): ProbeTimingConfig {
    // Bound the pong timeout below the nominal ping interval. Negative jitter may schedule the next ping
    // sooner, so this is not a strict no-overlap guarantee.
    const probePingIntervalMs = parseMilliseconds(
        'PROBE_PING_INTERVAL_MS',
        env.PROBE_PING_INTERVAL_MS,
        15000,
        MAX_JITTERED_PING_INTERVAL_MS,
    );
    const probePongTimeoutMs = parseMilliseconds('PROBE_PONG_TIMEOUT_MS', env.PROBE_PONG_TIMEOUT_MS, 10000);
    if (probePongTimeoutMs >= probePingIntervalMs) {
        throw new Error(
            `Invalid PROBE_PONG_TIMEOUT_MS '${probePongTimeoutMs}', must be less than PROBE_PING_INTERVAL_MS '${probePingIntervalMs}' so a pong times out before the next ping`,
        );
    }
    return { probePingIntervalMs, probePongTimeoutMs };
}

function parseShutdownAndPostgresDeadlineConfig(env: NodeJS.ProcessEnv): ShutdownAndPostgresDeadlineConfig {
    const shutdownGraceMs = parseMilliseconds('SHUTDOWN_GRACE_MS', env.SHUTDOWN_GRACE_MS, 43_000);
    const shutdownWatchdogMs = parseMilliseconds('SHUTDOWN_WATCHDOG_MS', env.SHUTDOWN_WATCHDOG_MS, 45_000);
    if (shutdownWatchdogMs <= shutdownGraceMs) {
        throw new Error(
            `Invalid SHUTDOWN_WATCHDOG_MS '${shutdownWatchdogMs}', must be greater than SHUTDOWN_GRACE_MS '${shutdownGraceMs}'`,
        );
    }

    const postgresQueryTimeoutMs = parseMilliseconds(
        'POSTGRES_QUERY_TIMEOUT_MS',
        env.POSTGRES_QUERY_TIMEOUT_MS,
        30_000,
    );
    if (postgresQueryTimeoutMs >= shutdownGraceMs) {
        throw new Error(
            `Invalid POSTGRES_QUERY_TIMEOUT_MS '${postgresQueryTimeoutMs}', must be less than SHUTDOWN_GRACE_MS '${shutdownGraceMs}'`,
        );
    }

    const postgresConnectTimeoutMs = parseMilliseconds(
        'POSTGRES_CONNECT_TIMEOUT_MS',
        env.POSTGRES_CONNECT_TIMEOUT_MS,
        5_000,
    );
    if (postgresConnectTimeoutMs >= shutdownGraceMs) {
        throw new Error(
            `Invalid POSTGRES_CONNECT_TIMEOUT_MS '${postgresConnectTimeoutMs}', must be less than SHUTDOWN_GRACE_MS '${shutdownGraceMs}'`,
        );
    }

    return { shutdownGraceMs, shutdownWatchdogMs, postgresQueryTimeoutMs, postgresConnectTimeoutMs };
}

function parseRuntimeConfig(
    env: NodeJS.ProcessEnv,
    network: string,
    nodeEnv: NodeEnvironment,
    deadlines: ShutdownAndPostgresDeadlineConfig,
): RuntimeConfig {
    return {
        network,
        nodeEnv,
        logLevel: parseLogLevel(env.LOG_LEVEL),
        healthPort: parsePort('HEALTH_PORT', env.HEALTH_PORT, 8080),
        heartbeatIntervalMs: parseMilliseconds('HEARTBEAT_INTERVAL_MS', env.HEARTBEAT_INTERVAL_MS, 30000),
        databaseUrl: parseDatabaseUrl(env.DATABASE_URL),
        postgresPoolMax: parsePositiveInt('POSTGRES_POOL_MAX', env.POSTGRES_POOL_MAX, 10),
        postgresIdleTimeoutMs: parseMilliseconds('POSTGRES_IDLE_TIMEOUT_MS', env.POSTGRES_IDLE_TIMEOUT_MS, 10_000),
        postgresConnectTimeoutMs: deadlines.postgresConnectTimeoutMs,
        postgresQueryTimeoutMs: deadlines.postgresQueryTimeoutMs,
        postgresIdleInTransactionTimeoutMs: parseMilliseconds(
            'POSTGRES_IDLE_IN_TRANSACTION_TIMEOUT_MS',
            env.POSTGRES_IDLE_IN_TRANSACTION_TIMEOUT_MS,
            30_000,
        ),
        postgresMaxLifetimeSeconds: parseTimerSeconds(
            'POSTGRES_MAX_LIFETIME_SECONDS',
            env.POSTGRES_MAX_LIFETIME_SECONDS,
            300,
        ),
        postgresSsl: parsePostgresSsl(nodeEnv, env.POSTGRES_SSL_MODE, env.POSTGRES_SSL_CA),
        readinessMinConnectedNodes: parsePositiveInt(
            'READINESS_MIN_CONNECTED_NODES',
            env.READINESS_MIN_CONNECTED_NODES,
            2,
        ),
        readinessStreamStaleMs: parseMilliseconds('READINESS_STREAM_STALE_MS', env.READINESS_STREAM_STALE_MS, 120_000),
        shutdownGraceMs: deadlines.shutdownGraceMs,
        shutdownWatchdogMs: deadlines.shutdownWatchdogMs,
    };
}

function parseCrawlConfig(env: NodeJS.ProcessEnv, crawlIntervalMs: number): CrawlConfig {
    return {
        crawlSeeds: parseCrawlSeeds(env.CRAWL_SEEDS),
        crawlIntervalMs,
        crawlConcurrency: parsePositiveInt('CRAWL_CONCURRENCY', env.CRAWL_CONCURRENCY, 50),
        crawlLedgerRangeThreshold: parsePositiveInt('CRAWL_LEDGER_RANGE', env.CRAWL_LEDGER_RANGE, 100000),
        crawlTimeoutMs: parseMilliseconds('CRAWL_TIMEOUT_MS', env.CRAWL_TIMEOUT_MS, 6000),
    };
}

function parseStreamConfig(env: NodeJS.ProcessEnv, network: string, admission: StreamAdmissionConfig): StreamConfig {
    return {
        streamWsPorts: parseStreamWsPorts(env.STREAM_WS_PORTS),
        streamWsProtocols: parseStreamWsProtocols(env.STREAM_WS_PROTOCOLS),
        streamConnectTimeoutMs: parseMilliseconds('STREAM_CONNECT_TIMEOUT_MS', env.STREAM_CONNECT_TIMEOUT_MS, 10000),
        streamAttemptBackoffBaseMs: admission.streamAttemptBackoffBaseMs,
        streamAttemptBackoffMaxMs: admission.streamAttemptBackoffMaxMs,
        streamReconcileIntervalMs: parseMilliseconds(
            'STREAM_RECONCILE_INTERVAL_MS',
            env.STREAM_RECONCILE_INTERVAL_MS,
            60000,
        ),
        streamConnectConcurrency: parsePositiveInt('STREAM_CONNECT_CONCURRENCY', env.STREAM_CONNECT_CONCURRENCY, 25),
        streamHealthIntervalMs: parseMilliseconds('STREAM_HEALTH_INTERVAL_MS', env.STREAM_HEALTH_INTERVAL_MS, 30000),
        expectedNetworkId: parseOptionalNonNegativeInt('NETWORK_ID', env.NETWORK_ID, defaultNetworkId(network)),
        streamValidationMaxLedgerLag: admission.streamValidationMaxLedgerLag,
        validationHotWindowLedgers: admission.validationHotWindowLedgers,
    };
}

function parseRetentionConfig(env: NodeJS.ProcessEnv, rollupHourlyRetentionDays: number): RetentionConfig {
    return {
        compactionIntervalMs: parseMilliseconds('COMPACTION_INTERVAL_MS', env.COMPACTION_INTERVAL_MS, 300000),
        rollupHourlyRetentionDays,
        rollupDailyRetentionDays: parseNonNegativeInt(
            'ROLLUP_DAILY_RETENTION_DAYS',
            env.ROLLUP_DAILY_RETENTION_DAYS,
            0,
        ),
        retentionDays: parseNonNegativeIntWithAlias(
            'RETENTION_DAYS',
            env.RETENTION_DAYS,
            'OPS_RETENTION_DAYS',
            env.OPS_RETENTION_DAYS,
            90,
        ),
        // 30 days bounds the largest table (~6M rows steady state) while keeping a month of closed
        // topology intervals for incident forensics. Open intervals are kept regardless of age.
        nodePeerListingRetentionDays: parseNonNegativeInt(
            'NODE_PEER_LISTING_RETENTION_DAYS',
            env.NODE_PEER_LISTING_RETENTION_DAYS,
            30,
        ),
        retentionIntervalMs: parseMilliseconds('RETENTION_INTERVAL_MS', env.RETENTION_INTERVAL_MS, 86400000),
    };
}

function parseLedgerStateConfig(
    env: NodeJS.ProcessEnv,
    unlPublishers: readonly ValidatorListPublisherConfig[],
): LedgerStateConfig {
    return {
        unlPublishers,
        unlRefreshIntervalMs: parseMilliseconds('UNL_REFRESH_INTERVAL_MS', env.UNL_REFRESH_INTERVAL_MS, 3600000),
        unlFetchTimeoutMs: parseMilliseconds('UNL_FETCH_TIMEOUT_MS', env.UNL_FETCH_TIMEOUT_MS, 10000),
        unlFetchConcurrency: parsePositiveInt('UNL_FETCH_CONCURRENCY', env.UNL_FETCH_CONCURRENCY, 4),
        manifestRpcUrls: parseManifestRpcUrls(env.MANIFEST_RPC_URLS),
        manifestRpcMinIntervalMs: parseMilliseconds(
            'MANIFEST_RPC_MIN_INTERVAL_MS',
            env.MANIFEST_RPC_MIN_INTERVAL_MS,
            1000,
        ),
        manifestRpcTimeoutMs: parseMilliseconds('MANIFEST_RPC_TIMEOUT_MS', env.MANIFEST_RPC_TIMEOUT_MS, 10000),
        ledgerBackfillRpcUrls: parseLedgerBackfillRpcUrls(env.LEDGER_BACKFILL_RPC_URLS),
        ledgerBackfillTimeoutMs: parseMilliseconds('LEDGER_BACKFILL_TIMEOUT_MS', env.LEDGER_BACKFILL_TIMEOUT_MS, 10000),
        ledgerBackfillConcurrency: parsePositiveInt('LEDGER_BACKFILL_CONCURRENCY', env.LEDGER_BACKFILL_CONCURRENCY, 4),
        negativeUnlCheckIntervalMs: parseMillisecondsWithAlias(
            'NEGATIVE_UNL_CHECK_INTERVAL_MS',
            env.NEGATIVE_UNL_CHECK_INTERVAL_MS,
            'NEGATIVE_UNL_REFRESH_INTERVAL_MS',
            env.NEGATIVE_UNL_REFRESH_INTERVAL_MS,
            5000,
        ),
        negativeUnlRefreshGraceMs: parseMillisecondsWithAlias(
            'NEGATIVE_UNL_REFRESH_GRACE_MS',
            env.NEGATIVE_UNL_REFRESH_GRACE_MS,
            'NEGATIVE_UNL_GRACE_PERIOD_MS',
            env.NEGATIVE_UNL_GRACE_PERIOD_MS,
            30000,
        ),
        amendmentRefreshIntervalMs: parseMilliseconds(
            'AMENDMENT_REFRESH_INTERVAL_MS',
            env.AMENDMENT_REFRESH_INTERVAL_MS,
            3600000,
        ),
        ledgerStateRpcTimeoutMs: parseMilliseconds(
            'LEDGER_STATE_RPC_TIMEOUT_MS',
            env.LEDGER_STATE_RPC_TIMEOUT_MS,
            10000,
        ),
    };
}

function parseProbeAndGeoConfig(
    env: NodeJS.ProcessEnv,
    crawlIntervalMs: number,
    timing: ProbeTimingConfig,
): ProbeAndGeoConfig {
    return {
        probePingIntervalMs: timing.probePingIntervalMs,
        probePongTimeoutMs: timing.probePongTimeoutMs,
        probeConnectTimeoutMs: parseMilliseconds('PROBE_CONNECT_TIMEOUT_MS', env.PROBE_CONNECT_TIMEOUT_MS, 10000),
        probeHandshakeTimeoutMs: parseMilliseconds('PROBE_HANDSHAKE_TIMEOUT_MS', env.PROBE_HANDSHAKE_TIMEOUT_MS, 10000),
        probeMaxConnections: parsePositiveInt('PROBE_MAX_CONNECTIONS', env.PROBE_MAX_CONNECTIONS, 150),
        probeConnectCooldownMs: parseMilliseconds('PROBE_CONNECT_COOLDOWN_MS', env.PROBE_CONNECT_COOLDOWN_MS, 900000),
        probeTargetRecencyMs: parseMilliseconds(
            'PROBE_TARGET_RECENCY_MS',
            env.PROBE_TARGET_RECENCY_MS,
            3 * crawlIntervalMs,
        ),
        probeReconcileIntervalMs: parseMilliseconds(
            'PROBE_RECONCILE_INTERVAL_MS',
            env.PROBE_RECONCILE_INTERVAL_MS,
            crawlIntervalMs,
        ),
        probeHotWindowMs: parseMilliseconds('PROBE_HOT_WINDOW_MS', env.PROBE_HOT_WINDOW_MS, 3600000),
        geoRefreshIntervalMs: parseMilliseconds('GEO_REFRESH_INTERVAL_MS', env.GEO_REFRESH_INTERVAL_MS, 3600000),
        geoStalenessDays: parsePositiveInt('GEO_STALENESS_DAYS', env.GEO_STALENESS_DAYS, 6),
        geoTargetRecencyMs: parseMilliseconds('GEO_TARGET_RECENCY_MS', env.GEO_TARGET_RECENCY_MS, 3 * crawlIntervalMs),
        geoLookupTimeoutMs: parseMilliseconds('GEO_LOOKUP_TIMEOUT_MS', env.GEO_LOOKUP_TIMEOUT_MS, 10000),
        geoConcurrency: parsePositiveInt('GEO_CONCURRENCY', env.GEO_CONCURRENCY, 4),
    };
}

export function loadConfig(env: NodeJS.ProcessEnv = process.env): Config {
    try {
        const network = parseNetwork(env.NETWORK);
        const nodeEnv = parseNodeEnvironment(env.NODE_ENV);
        const writer = parseWriterConfig(env);
        const streamAdmission = parseStreamAdmissionConfig(env);
        const rollupHourlyRetentionDays = parseRollupHourlyRetentionDays(env);
        const unlPublishers = parseUnlPublishers(env.UNL_PUBLISHERS, network);
        // Probe/geo target-recency and probe reconcile defaults derive from the crawl cadence.
        const crawlIntervalMs = parseMilliseconds('CRAWL_INTERVAL_MS', env.CRAWL_INTERVAL_MS, 120000);
        const probeTiming = parseProbeTimingConfig(env);
        const deadlines = parseShutdownAndPostgresDeadlineConfig(env);

        return {
            ...parseRuntimeConfig(env, network, nodeEnv, deadlines),
            ...writer,
            ...parseCrawlConfig(env, crawlIntervalMs),
            ...parseStreamConfig(env, network, streamAdmission),
            ...parseRetentionConfig(env, rollupHourlyRetentionDays),
            ...parseLedgerStateConfig(env, unlPublishers),
            ...parseProbeAndGeoConfig(env, crawlIntervalMs, probeTiming),
            version: parseVersion(env.VERSION),
        };
    } catch (error: unknown) {
        if (error instanceof Error) {
            const setting = /^Invalid ([A-Z][A-Z0-9_]*)\b/.exec(error.message)?.[1];
            if (setting !== undefined) {
                throw new InvalidConfigurationError(setting, error.message);
            }
        }
        throw error;
    }
}
