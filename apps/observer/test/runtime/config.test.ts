import { describe, it, expect } from '@jest/globals';
import { MAX_FACT_ROWS_PER_INSERT } from '@vhs-plus/postgres';
import { candidateStreamUrls } from '@vhs-plus/xrpl';
import { loadConfig } from '../../src/runtime/config.ts';
import { safeErrorTag } from '../../src/runtime/error-tag.ts';

// CRAWL_SEEDS, MANIFEST_RPC_URLS, and LEDGER_BACKFILL_RPC_URLS are mandatory, so full configs supply all.
// Cases that exercise one mandatory parser set or omit values to drive that check directly,
// and throw cases whose target validation runs before those parses can stay minimal.
const baseEnv = {
    CRAWL_SEEDS: 'seed.example.com',
    MANIFEST_RPC_URLS: 'https://rpc.example',
    LEDGER_BACKFILL_RPC_URLS: 'https://archive-1.example,https://archive-2.example',
};

describe('config', () => {
    it('applies defaults when all mandatory source lists are set', () => {
        const config = loadConfig({ ...baseEnv });
        expect(config.network).toBe('mainnet');
        expect(config.nodeEnv).toBe('development');
        expect(config.logLevel).toBe('info');
        expect(config.healthPort).toBe(8080);
        expect(config.heartbeatIntervalMs).toBe(30000);
        expect(config.databaseUrl).toBe('postgres://vhs:vhs@localhost:55432/vhs_plus');
        expect(config.postgresPoolMax).toBe(10);
        expect(config.postgresIdleTimeoutMs).toBe(10000);
        expect(config.postgresConnectTimeoutMs).toBe(5000);
        expect(config.postgresQueryTimeoutMs).toBe(30000);
        expect(config.postgresIdleInTransactionTimeoutMs).toBe(30000);
        expect(config.postgresMaxLifetimeSeconds).toBe(300);
        expect(config.postgresSsl).toEqual({ mode: 'disable' });
        expect(config.readinessMinConnectedNodes).toBe(2);
        expect(config.readinessStreamStaleMs).toBe(120000);
        expect(config.writerMaxBufferedFacts).toBe(100000);
        expect(config.writerBatchSize).toBe(1000);
        expect(config.writerFlushIntervalMs).toBe(1000);
        expect(config.shutdownGraceMs).toBe(43000);
        expect(config.shutdownWatchdogMs).toBe(45000);
        expect(config.version).toBe('0.0.0');
        expect(config.crawlSeeds).toEqual([{ host: 'seed.example.com', port: undefined }]);
        expect(config.crawlIntervalMs).toBe(120000);
        expect(config.crawlConcurrency).toBe(50);
        expect(config.crawlLedgerRangeThreshold).toBe(100000);
        expect(config.crawlTimeoutMs).toBe(6000);
        expect(config.streamWsPorts).toEqual([443, 80, 6005, 6006, 51233, 51234]);
        expect(config.streamWsProtocols).toEqual(['wss', 'ws']);
        expect(config.streamConnectTimeoutMs).toBe(10000);
        expect(config.streamAttemptBackoffBaseMs).toBe(1000);
        expect(config.streamAttemptBackoffMaxMs).toBe(1800000);
        expect(config.streamReconcileIntervalMs).toBe(60000);
        expect(config.streamConnectConcurrency).toBe(25);
        expect(config.streamHealthIntervalMs).toBe(30000);
        expect(config.expectedNetworkId).toBe(0);
        expect(config.streamValidationMaxLedgerLag).toBe(256);
        expect(config.validationHotWindowLedgers).toBe(1024);
        expect(config.compactionIntervalMs).toBe(300000);
        expect(config.rollupHourlyRetentionDays).toBe(7);
        expect(config.rollupDailyRetentionDays).toBe(0);
        expect(config.retentionDays).toBe(90);
        expect(config.nodePeerListingRetentionDays).toBe(30);
        expect(config.retentionIntervalMs).toBe(86400000);
        expect(config.unlPublishers.map((publisher) => publisher.name)).toEqual(['Ripple', 'XRPLF']);
        expect(config.unlRefreshIntervalMs).toBe(3600000);
        expect(config.unlFetchTimeoutMs).toBe(10000);
        expect(config.unlFetchConcurrency).toBe(4);
        expect(config.manifestRpcUrls).toEqual(['https://rpc.example/']);
        expect(config.manifestRpcMinIntervalMs).toBe(1000);
        expect(config.manifestRpcTimeoutMs).toBe(10000);
        expect(config.ledgerBackfillRpcUrls).toEqual(['https://archive-1.example/', 'https://archive-2.example/']);
        expect(config.ledgerBackfillTimeoutMs).toBe(10000);
        expect(config.ledgerBackfillConcurrency).toBe(4);
        expect(config.negativeUnlCheckIntervalMs).toBe(5000);
        expect(config.negativeUnlRefreshGraceMs).toBe(30000);
        expect(config.amendmentRefreshIntervalMs).toBe(3600000);
        expect(config.ledgerStateRpcTimeoutMs).toBe(10000);
        expect(config.probePingIntervalMs).toBe(15000);
        expect(config.probePongTimeoutMs).toBe(10000);
        expect(config.probeConnectTimeoutMs).toBe(10000);
        expect(config.probeHandshakeTimeoutMs).toBe(10000);
        expect(config.probeMaxConnections).toBe(150);
        expect(config.probeConnectCooldownMs).toBe(900000);
        expect(config.probeTargetRecencyMs).toBe(3 * 120000);
        expect(config.probeReconcileIntervalMs).toBe(120000);
        expect(config.probeHotWindowMs).toBe(3600000);
        expect(config.geoRefreshIntervalMs).toBe(3600000);
        expect(config.geoStalenessDays).toBe(6);
        expect(config.geoTargetRecencyMs).toBe(3 * 120000);
        expect(config.geoLookupTimeoutMs).toBe(10000);
        expect(config.geoConcurrency).toBe(4);
    });

    it('reads the observer version from runtime config and rejects blank values', () => {
        expect(loadConfig({ ...baseEnv, VERSION: '1.2.3' }).version).toBe('1.2.3');
        expect(() => loadConfig({ ...baseEnv, VERSION: '   ' })).toThrow(/Invalid VERSION/);
    });

    it('tags configuration failures with the invalid setting for safe bootstrap logging', () => {
        const cases = [
            { env: { ...baseEnv, VERSION: '   ' }, tag: 'InvalidConfig_VERSION' },
            { env: { ...baseEnv, MANIFEST_RPC_URLS: '' }, tag: 'InvalidConfig_MANIFEST_RPC_URLS' },
            {
                env: { ...baseEnv, WRITER_FLUSH_INTERVAL_MS: 'secret-value' },
                tag: 'InvalidConfig_WRITER_FLUSH_INTERVAL_MS',
            },
        ];

        for (const testCase of cases) {
            let failure: unknown;
            try {
                loadConfig(testCase.env);
            } catch (error: unknown) {
                failure = error;
            }
            expect(safeErrorTag(failure)).toBe(testCase.tag);
            expect(safeErrorTag(failure)).not.toContain('secret-value');
        }
    });

    it('parses shutdown timing and keeps the watchdog after the cooperative deadline', () => {
        const config = loadConfig({
            ...baseEnv,
            SHUTDOWN_GRACE_MS: '12000',
            SHUTDOWN_WATCHDOG_MS: '13000',
            POSTGRES_QUERY_TIMEOUT_MS: '11000',
        });

        expect(config.shutdownGraceMs).toBe(12000);
        expect(config.shutdownWatchdogMs).toBe(13000);
        expect(() => loadConfig({ ...baseEnv, SHUTDOWN_GRACE_MS: '13000', SHUTDOWN_WATCHDOG_MS: '13000' })).toThrow(
            /SHUTDOWN_WATCHDOG_MS.*greater than SHUTDOWN_GRACE_MS/,
        );
    });

    it('parses bounded Postgres pool and readiness settings', () => {
        const config = loadConfig({
            ...baseEnv,
            POSTGRES_POOL_MAX: '20',
            POSTGRES_IDLE_TIMEOUT_MS: '11000',
            POSTGRES_CONNECT_TIMEOUT_MS: '6000',
            POSTGRES_QUERY_TIMEOUT_MS: '12000',
            POSTGRES_IDLE_IN_TRANSACTION_TIMEOUT_MS: '13000',
            POSTGRES_MAX_LIFETIME_SECONDS: '600',
            READINESS_MIN_CONNECTED_NODES: '4',
            READINESS_STREAM_STALE_MS: '90000',
        });

        expect(config.postgresPoolMax).toBe(20);
        expect(config.postgresIdleTimeoutMs).toBe(11000);
        expect(config.postgresConnectTimeoutMs).toBe(6000);
        expect(config.postgresQueryTimeoutMs).toBe(12000);
        expect(config.postgresIdleInTransactionTimeoutMs).toBe(13000);
        expect(config.postgresMaxLifetimeSeconds).toBe(600);
        expect(config.readinessMinConnectedNodes).toBe(4);
        expect(config.readinessStreamStaleMs).toBe(90000);
    });

    it('rejects invalid Postgres and readiness numbers and a query timeout that reaches shutdown grace', () => {
        for (const name of [
            'POSTGRES_POOL_MAX',
            'POSTGRES_IDLE_TIMEOUT_MS',
            'POSTGRES_CONNECT_TIMEOUT_MS',
            'POSTGRES_QUERY_TIMEOUT_MS',
            'POSTGRES_IDLE_IN_TRANSACTION_TIMEOUT_MS',
            'POSTGRES_MAX_LIFETIME_SECONDS',
            'READINESS_MIN_CONNECTED_NODES',
            'READINESS_STREAM_STALE_MS',
        ]) {
            expect(() => loadConfig({ ...baseEnv, [name]: '0' })).toThrow(new RegExp(`Invalid ${name}`));
        }
        expect(() =>
            loadConfig({ ...baseEnv, POSTGRES_QUERY_TIMEOUT_MS: '43000', SHUTDOWN_GRACE_MS: '43000' }),
        ).toThrow(/POSTGRES_QUERY_TIMEOUT_MS.*less than SHUTDOWN_GRACE_MS/);
        expect(() =>
            loadConfig({ ...baseEnv, POSTGRES_CONNECT_TIMEOUT_MS: '43000', SHUTDOWN_GRACE_MS: '43000' }),
        ).toThrow(/POSTGRES_CONNECT_TIMEOUT_MS.*less than SHUTDOWN_GRACE_MS/);
    });

    it('accepts only supported NODE_ENV values', () => {
        expect(loadConfig({ ...baseEnv, NODE_ENV: 'development' }).nodeEnv).toBe('development');
        expect(loadConfig({ ...baseEnv, NODE_ENV: 'test' }).nodeEnv).toBe('test');
        expect(() => loadConfig({ ...baseEnv, NODE_ENV: '' })).toThrow(/Invalid NODE_ENV/);
        expect(() => loadConfig({ ...baseEnv, NODE_ENV: ' production' })).toThrow(/Invalid NODE_ENV/);
        expect(() => loadConfig({ ...baseEnv, NODE_ENV: 'prodution' })).toThrow(/Invalid NODE_ENV/);
    });

    it('enforces explicit verify-full TLS with a CA in production', () => {
        expect(() => loadConfig({ ...baseEnv, NODE_ENV: 'production' })).toThrow(
            /POSTGRES_SSL_MODE.*production.*verify-full/,
        );
        expect(() => loadConfig({ ...baseEnv, NODE_ENV: 'production', POSTGRES_SSL_MODE: 'disable' })).toThrow(
            /POSTGRES_SSL_MODE.*production.*verify-full/,
        );
        expect(() => loadConfig({ ...baseEnv, NODE_ENV: 'production', POSTGRES_SSL_MODE: 'require' })).toThrow(
            /POSTGRES_SSL_MODE.*production.*verify-full/,
        );
        expect(() => loadConfig({ ...baseEnv, NODE_ENV: 'production', POSTGRES_SSL_MODE: 'verify-full' })).toThrow(
            /POSTGRES_SSL_CA.*non-empty/,
        );
        expect(() =>
            loadConfig({
                ...baseEnv,
                NODE_ENV: 'production',
                POSTGRES_SSL_MODE: 'verify-full',
                POSTGRES_SSL_CA: '   ',
            }),
        ).toThrow(/POSTGRES_SSL_CA.*non-empty/);

        expect(
            loadConfig({
                ...baseEnv,
                NODE_ENV: 'production',
                POSTGRES_SSL_MODE: 'verify-full',
                POSTGRES_SSL_CA: 'test-ca',
            }).postgresSsl,
        ).toEqual({ mode: 'verify-full', ca: 'test-ca' });
    });

    it('allows require without certificate verification only outside production', () => {
        expect(loadConfig({ ...baseEnv, POSTGRES_SSL_MODE: 'require' }).postgresSsl).toEqual({ mode: 'require' });
        expect(loadConfig({ ...baseEnv, NODE_ENV: 'test', POSTGRES_SSL_MODE: 'require' }).postgresSsl).toEqual({
            mode: 'require',
        });
        expect(() => loadConfig({ ...baseEnv, POSTGRES_SSL_MODE: 'prefer' })).toThrow(/Invalid POSTGRES_SSL_MODE/);
    });

    it('derives probe and geo recency and probe reconcile defaults from the crawl interval', () => {
        const config = loadConfig({ ...baseEnv, CRAWL_INTERVAL_MS: '90000' });
        expect(config.probeReconcileIntervalMs).toBe(90000); // crawlIntervalMs
        expect(config.probeTargetRecencyMs).toBe(3 * 90000); // 3 * crawlIntervalMs
        expect(config.geoTargetRecencyMs).toBe(3 * 90000); // 3 * crawlIntervalMs
    });

    it('honors explicit probe and geo overrides over the crawl-derived defaults', () => {
        const config = loadConfig({
            ...baseEnv,
            CRAWL_INTERVAL_MS: '90000',
            PROBE_RECONCILE_INTERVAL_MS: '45000',
            PROBE_TARGET_RECENCY_MS: '111111',
            GEO_TARGET_RECENCY_MS: '222222',
            PROBE_HOT_WINDOW_MS: '7200000',
        });
        expect(config.probeReconcileIntervalMs).toBe(45000);
        expect(config.probeTargetRecencyMs).toBe(111111);
        expect(config.geoTargetRecencyMs).toBe(222222);
        expect(config.probeHotWindowMs).toBe(7200000);
    });

    it('rejects invalid probe numeric knobs', () => {
        expect(() => loadConfig({ ...baseEnv, PROBE_PING_INTERVAL_MS: '0' })).toThrow(/Invalid PROBE_PING_INTERVAL_MS/);
        expect(() => loadConfig({ ...baseEnv, PROBE_PONG_TIMEOUT_MS: '-1' })).toThrow(/Invalid PROBE_PONG_TIMEOUT_MS/);
        expect(() => loadConfig({ ...baseEnv, PROBE_CONNECT_TIMEOUT_MS: 'abc' })).toThrow(
            /Invalid PROBE_CONNECT_TIMEOUT_MS/,
        );
        expect(() => loadConfig({ ...baseEnv, PROBE_HANDSHAKE_TIMEOUT_MS: '1.5' })).toThrow(
            /Invalid PROBE_HANDSHAKE_TIMEOUT_MS/,
        );
        expect(() => loadConfig({ ...baseEnv, PROBE_MAX_CONNECTIONS: '0' })).toThrow(/Invalid PROBE_MAX_CONNECTIONS/);
        expect(() => loadConfig({ ...baseEnv, PROBE_CONNECT_COOLDOWN_MS: '-5' })).toThrow(
            /Invalid PROBE_CONNECT_COOLDOWN_MS/,
        );
        expect(() => loadConfig({ ...baseEnv, PROBE_TARGET_RECENCY_MS: '0' })).toThrow(
            /Invalid PROBE_TARGET_RECENCY_MS/,
        );
        expect(() => loadConfig({ ...baseEnv, PROBE_RECONCILE_INTERVAL_MS: 'x' })).toThrow(
            /Invalid PROBE_RECONCILE_INTERVAL_MS/,
        );
        expect(() => loadConfig({ ...baseEnv, PROBE_HOT_WINDOW_MS: '0' })).toThrow(/Invalid PROBE_HOT_WINDOW_MS/);
    });

    it('rejects invalid geo numeric knobs', () => {
        expect(() => loadConfig({ ...baseEnv, GEO_REFRESH_INTERVAL_MS: '0' })).toThrow(
            /Invalid GEO_REFRESH_INTERVAL_MS/,
        );
        expect(() => loadConfig({ ...baseEnv, GEO_STALENESS_DAYS: '-1' })).toThrow(/Invalid GEO_STALENESS_DAYS/);
        expect(() => loadConfig({ ...baseEnv, GEO_TARGET_RECENCY_MS: 'abc' })).toThrow(/Invalid GEO_TARGET_RECENCY_MS/);
        expect(() => loadConfig({ ...baseEnv, GEO_LOOKUP_TIMEOUT_MS: '0' })).toThrow(/Invalid GEO_LOOKUP_TIMEOUT_MS/);
        expect(() => loadConfig({ ...baseEnv, GEO_CONCURRENCY: '1.5' })).toThrow(/Invalid GEO_CONCURRENCY/);
    });

    it('uses stream endpoint defaults for absent or blank values', () => {
        const config = loadConfig({ ...baseEnv, STREAM_WS_PORTS: '   ', STREAM_WS_PROTOCOLS: '   ' });
        expect(config.streamWsPorts).toEqual([443, 80, 6005, 6006, 51233, 51234]);
        expect(config.streamWsProtocols).toEqual(['wss', 'ws']);
        const urls = candidateStreamUrls('1.1.1.1', {
            ports: config.streamWsPorts,
            protocols: config.streamWsProtocols,
        });
        expect(urls).toHaveLength(config.streamWsPorts.length * config.streamWsProtocols.length);
        expect(urls.slice(0, 2)).toEqual(['wss://1.1.1.1:443', 'ws://1.1.1.1:443']);
    });

    it('parses singleton and comma-separated stream ports and protocols', () => {
        const singleton = loadConfig({ ...baseEnv, STREAM_WS_PORTS: '443', STREAM_WS_PROTOCOLS: 'wss' });
        expect(singleton.streamWsPorts).toEqual([443]);
        expect(singleton.streamWsProtocols).toEqual(['wss']);

        const config = loadConfig({ ...baseEnv, STREAM_WS_PORTS: '443, ,51233', STREAM_WS_PROTOCOLS: 'wss, ,ws' });
        expect(config.streamWsPorts).toEqual([443, 51233]);
        expect(config.streamWsProtocols).toEqual(['wss', 'ws']);
    });

    it('rejects stream endpoint lists that contain only empty entries', () => {
        expect(() => loadConfig({ ...baseEnv, STREAM_WS_PORTS: ', ,' })).toThrow(
            /Invalid STREAM_WS_PORTS.*at least one/,
        );
        expect(() => loadConfig({ ...baseEnv, STREAM_WS_PROTOCOLS: ', ,' })).toThrow(
            /Invalid STREAM_WS_PROTOCOLS.*at least one/,
        );
    });

    it('rejects an out-of-range or non-integer stream port', () => {
        expect(() => loadConfig({ ...baseEnv, STREAM_WS_PORTS: '443,70000' })).toThrow(/Invalid STREAM_WS_PORTS/);
        expect(() => loadConfig({ ...baseEnv, STREAM_WS_PORTS: 'abc' })).toThrow(/Invalid STREAM_WS_PORTS/);
    });

    it('rejects a stream protocol other than wss or ws', () => {
        expect(() => loadConfig({ ...baseEnv, STREAM_WS_PROTOCOLS: 'wss,http' })).toThrow(
            /Invalid STREAM_WS_PROTOCOLS/,
        );
    });

    it('rejects a stream backoff cap below the base', () => {
        expect(() =>
            loadConfig({ ...baseEnv, STREAM_ATTEMPT_BACKOFF_BASE_MS: '5000', STREAM_ATTEMPT_BACKOFF_MAX_MS: '4000' }),
        ).toThrow(/Invalid STREAM_ATTEMPT_BACKOFF_MAX_MS/);
    });

    it('rejects a probe pong timeout at or above the ping interval', () => {
        expect(() =>
            loadConfig({ ...baseEnv, PROBE_PING_INTERVAL_MS: '10000', PROBE_PONG_TIMEOUT_MS: '10000' }),
        ).toThrow(/Invalid PROBE_PONG_TIMEOUT_MS/);
        expect(() =>
            loadConfig({ ...baseEnv, PROBE_PING_INTERVAL_MS: '10000', PROBE_PONG_TIMEOUT_MS: '15000' }),
        ).toThrow(/Invalid PROBE_PONG_TIMEOUT_MS/);
    });

    it('parses network id and validation ledger lag filters', () => {
        const config = loadConfig({
            ...baseEnv,
            NETWORK: 'sidechain',
            NETWORK_ID: '21337',
            STREAM_VALIDATION_MAX_LEDGER_LAG: '64',
        });
        expect(config.network).toBe('sidechain');
        expect(config.expectedNetworkId).toBe(21337);
        expect(config.streamValidationMaxLedgerLag).toBe(64);
        expect(loadConfig({ ...baseEnv, NETWORK: 'testnet' }).expectedNetworkId).toBeNull();
    });

    it('rejects invalid stream filter numbers', () => {
        expect(() => loadConfig({ ...baseEnv, NETWORK_ID: '-1' })).toThrow(/Invalid NETWORK_ID/);
        expect(() => loadConfig({ ...baseEnv, NETWORK_ID: '1.5' })).toThrow(/Invalid NETWORK_ID/);
        expect(() => loadConfig({ ...baseEnv, STREAM_VALIDATION_MAX_LEDGER_LAG: '0' })).toThrow(
            /Invalid STREAM_VALIDATION_MAX_LEDGER_LAG/,
        );
    });

    it('parses the compaction, rollup, and row-retention config', () => {
        const config = loadConfig({
            ...baseEnv,
            VALIDATION_HOT_WINDOW_LEDGERS: '2048',
            COMPACTION_INTERVAL_MS: '60000',
            ROLLUP_HOURLY_RETENTION_DAYS: '30',
            ROLLUP_DAILY_RETENTION_DAYS: '365',
            RETENTION_DAYS: '14',
            NODE_PEER_LISTING_RETENTION_DAYS: '45',
            RETENTION_INTERVAL_MS: '43200000',
        });
        expect(config.validationHotWindowLedgers).toBe(2048);
        expect(config.compactionIntervalMs).toBe(60000);
        expect(config.rollupHourlyRetentionDays).toBe(30);
        expect(config.rollupDailyRetentionDays).toBe(365);
        expect(config.retentionDays).toBe(14);
        expect(config.nodePeerListingRetentionDays).toBe(45);
        expect(config.retentionIntervalMs).toBe(43200000);
    });

    it('keeps OPS_RETENTION_DAYS as the backwards-compatible alias for RETENTION_DAYS', () => {
        expect(loadConfig({ ...baseEnv, OPS_RETENTION_DAYS: '21' }).retentionDays).toBe(21);
        expect(loadConfig({ ...baseEnv, OPS_RETENTION_DAYS: '21', RETENTION_DAYS: '14' }).retentionDays).toBe(14);
    });

    it('accepts VALIDATION_HOT_WINDOW_LEDGERS at the floor', () => {
        expect(loadConfig({ ...baseEnv, VALIDATION_HOT_WINDOW_LEDGERS: '1024' }).validationHotWindowLedgers).toBe(1024);
    });

    it('rejects VALIDATION_HOT_WINDOW_LEDGERS that is not a multiple of the partition size', () => {
        expect(() => loadConfig({ ...baseEnv, VALIDATION_HOT_WINDOW_LEDGERS: '1500' })).toThrow(
            /Invalid VALIDATION_HOT_WINDOW_LEDGERS/,
        );
    });

    it('rejects VALIDATION_HOT_WINDOW_LEDGERS below the floor, where hours would drop unrolled', () => {
        expect(() => loadConfig({ ...baseEnv, VALIDATION_HOT_WINDOW_LEDGERS: '512' })).toThrow(
            /Invalid VALIDATION_HOT_WINDOW_LEDGERS/,
        );
        expect(() => loadConfig({ ...baseEnv, VALIDATION_HOT_WINDOW_LEDGERS: '256' })).toThrow(
            /Invalid VALIDATION_HOT_WINDOW_LEDGERS/,
        );
    });

    it('rejects a non-integer VALIDATION_HOT_WINDOW_LEDGERS', () => {
        expect(() => loadConfig({ ...baseEnv, VALIDATION_HOT_WINDOW_LEDGERS: '1024.5' })).toThrow(
            /Invalid VALIDATION_HOT_WINDOW_LEDGERS/,
        );
        expect(() => loadConfig({ ...baseEnv, VALIDATION_HOT_WINDOW_LEDGERS: '0' })).toThrow(
            /Invalid VALIDATION_HOT_WINDOW_LEDGERS/,
        );
    });

    it('rejects non-positive compaction and rollup-hourly values, and a negative retention window', () => {
        expect(() => loadConfig({ ...baseEnv, COMPACTION_INTERVAL_MS: '0' })).toThrow(/Invalid COMPACTION_INTERVAL_MS/);
        expect(() => loadConfig({ ...baseEnv, ROLLUP_HOURLY_RETENTION_DAYS: '0' })).toThrow(
            /Invalid ROLLUP_HOURLY_RETENTION_DAYS/,
        );
        expect(() => loadConfig({ ...baseEnv, ROLLUP_HOURLY_RETENTION_DAYS: '-1' })).toThrow(
            /Invalid ROLLUP_HOURLY_RETENTION_DAYS/,
        );
        expect(() => loadConfig({ ...baseEnv, ROLLUP_HOURLY_RETENTION_DAYS: '1' })).toThrow(
            /must be at least 2 so a day is aggregated/,
        );
        expect(loadConfig({ ...baseEnv, ROLLUP_HOURLY_RETENTION_DAYS: '2' }).rollupHourlyRetentionDays).toBe(2);
        expect(() => loadConfig({ ...baseEnv, RETENTION_DAYS: '-5' })).toThrow(/Invalid RETENTION_DAYS/);
        // RETENTION_DAYS of 0 is the keep-forever escape hatch, not an error.
        expect(loadConfig({ ...baseEnv, RETENTION_DAYS: '0' }).retentionDays).toBe(0);
        expect(() => loadConfig({ ...baseEnv, NODE_PEER_LISTING_RETENTION_DAYS: '-5' })).toThrow(
            /Invalid NODE_PEER_LISTING_RETENTION_DAYS/,
        );
        expect(loadConfig({ ...baseEnv, NODE_PEER_LISTING_RETENTION_DAYS: '0' }).nodePeerListingRetentionDays).toBe(0);
    });

    it('rejects a negative or non-integer ROLLUP_DAILY_RETENTION_DAYS but accepts zero', () => {
        expect(loadConfig({ ...baseEnv, ROLLUP_DAILY_RETENTION_DAYS: '0' }).rollupDailyRetentionDays).toBe(0);
        expect(() => loadConfig({ ...baseEnv, ROLLUP_DAILY_RETENTION_DAYS: '-1' })).toThrow(
            /Invalid ROLLUP_DAILY_RETENTION_DAYS/,
        );
        expect(() => loadConfig({ ...baseEnv, ROLLUP_DAILY_RETENTION_DAYS: '1.5' })).toThrow(
            /Invalid ROLLUP_DAILY_RETENTION_DAYS/,
        );
    });

    it('rejects a present-but-empty integer knob instead of coercing it to zero', () => {
        // Number('') === 0, so an empty non-negative knob would silently configure 0. It must fail fast.
        expect(() => loadConfig({ ...baseEnv, ROLLUP_DAILY_RETENTION_DAYS: '' })).toThrow(
            /Invalid ROLLUP_DAILY_RETENTION_DAYS/,
        );
        expect(() => loadConfig({ ...baseEnv, HEARTBEAT_INTERVAL_MS: '' })).toThrow(/Invalid HEARTBEAT_INTERVAL_MS/);
    });

    it('bounds millisecond timers to Node schedulable delays', () => {
        expect(loadConfig({ ...baseEnv, HEARTBEAT_INTERVAL_MS: '1' }).heartbeatIntervalMs).toBe(1);
        expect(loadConfig({ ...baseEnv, HEARTBEAT_INTERVAL_MS: '2147483647' }).heartbeatIntervalMs).toBe(2147483647);
        expect(() => loadConfig({ ...baseEnv, HEARTBEAT_INTERVAL_MS: '2147483648' })).toThrow(
            /Invalid HEARTBEAT_INTERVAL_MS.*2147483647/,
        );
        expect(() => loadConfig({ ...baseEnv, HEARTBEAT_INTERVAL_MS: '9007199254740992' })).toThrow(
            /Invalid HEARTBEAT_INTERVAL_MS/,
        );
        expect(() => loadConfig({ ...baseEnv, HEARTBEAT_INTERVAL_MS: 'Infinity' })).toThrow(
            /Invalid HEARTBEAT_INTERVAL_MS/,
        );
        expect(() => loadConfig({ ...baseEnv, HEARTBEAT_INTERVAL_MS: ' 1000 ' })).toThrow(
            /Invalid HEARTBEAT_INTERVAL_MS/,
        );
    });

    it('bounds PostgreSQL connection lifetime before conversion to milliseconds', () => {
        expect(loadConfig({ ...baseEnv, POSTGRES_MAX_LIFETIME_SECONDS: '2147483' }).postgresMaxLifetimeSeconds).toBe(
            2147483,
        );
        expect(() => loadConfig({ ...baseEnv, POSTGRES_MAX_LIFETIME_SECONDS: '2147484' })).toThrow(
            /Invalid POSTGRES_MAX_LIFETIME_SECONDS.*2147483/,
        );
    });

    it('bounds the probe ping interval before applying positive jitter', () => {
        expect(
            loadConfig({ ...baseEnv, PROBE_PING_INTERVAL_MS: '1789569706', PROBE_PONG_TIMEOUT_MS: '1' })
                .probePingIntervalMs,
        ).toBe(1789569706);
        expect(() =>
            loadConfig({ ...baseEnv, PROBE_PING_INTERVAL_MS: '1789569707', PROBE_PONG_TIMEOUT_MS: '1' }),
        ).toThrow(/Invalid PROBE_PING_INTERVAL_MS.*1789569706/);
    });

    it('keeps count settings separate from timer bounds', () => {
        expect(loadConfig({ ...baseEnv, POSTGRES_POOL_MAX: '2147483648' }).postgresPoolMax).toBe(2147483648);
    });

    it('rejects integer settings that exceed JavaScript safe integer precision', () => {
        for (const name of [
            'POSTGRES_POOL_MAX',
            'WRITER_MAX_BUFFERED_FACTS',
            'NETWORK_ID',
            'VALIDATION_HOT_WINDOW_LEDGERS',
            'ROLLUP_DAILY_RETENTION_DAYS',
        ]) {
            expect(() => loadConfig({ ...baseEnv, [name]: '9007199254740993' })).toThrow(new RegExp(`Invalid ${name}`));
        }
    });

    it('rejects derived timer defaults above the schedulable limit', () => {
        expect(() => loadConfig({ ...baseEnv, CRAWL_INTERVAL_MS: '2147483647' })).toThrow(
            /Invalid PROBE_TARGET_RECENCY_MS.*2147483647/,
        );
    });

    it('rejects integer knobs written in scientific or hex notation', () => {
        // Number coercion accepts '1e3' and '0x10'; the digit-only guard rejects them like ports do.
        expect(() => loadConfig({ ...baseEnv, ROLLUP_DAILY_RETENTION_DAYS: '0x10' })).toThrow(
            /Invalid ROLLUP_DAILY_RETENTION_DAYS/,
        );
        expect(() => loadConfig({ ...baseEnv, HEARTBEAT_INTERVAL_MS: '1e3' })).toThrow(/Invalid HEARTBEAT_INTERVAL_MS/);
    });

    it('fails fast when CRAWL_SEEDS resolves to zero seeds', () => {
        // Seeds have no network default and the crawler is wired unconditionally, so at least one is
        // required. Absent, blank, whitespace, and comma-only values all resolve to zero seeds.
        expect(() => loadConfig({})).toThrow(/Invalid CRAWL_SEEDS/);
        expect(() => loadConfig({ CRAWL_SEEDS: '  ' })).toThrow(/Invalid CRAWL_SEEDS/);
        expect(() => loadConfig({ CRAWL_SEEDS: ',,' })).toThrow(/Invalid CRAWL_SEEDS/);
    });

    it('fails fast when MANIFEST_RPC_URLS resolves to zero urls', () => {
        expect(() => loadConfig({ CRAWL_SEEDS: 'seed.example.com' })).toThrow(/Invalid MANIFEST_RPC_URLS/);
        expect(() => loadConfig({ CRAWL_SEEDS: 'seed.example.com', MANIFEST_RPC_URLS: '' })).toThrow(
            /Invalid MANIFEST_RPC_URLS/,
        );
        expect(() => loadConfig({ CRAWL_SEEDS: 'seed.example.com', MANIFEST_RPC_URLS: '   ' })).toThrow(
            /Invalid MANIFEST_RPC_URLS/,
        );
        expect(() => loadConfig({ CRAWL_SEEDS: 'seed.example.com', MANIFEST_RPC_URLS: ',,' })).toThrow(
            /Invalid MANIFEST_RPC_URLS/,
        );
        expect(() => loadConfig({ CRAWL_SEEDS: 'seed.example.com', MANIFEST_RPC_URLS: ' , , ' })).toThrow(
            /Invalid MANIFEST_RPC_URLS/,
        );
    });

    it('requires at least two distinct ledger backfill URLs without falling back to manifest RPC', () => {
        const withoutBackfill = { CRAWL_SEEDS: baseEnv.CRAWL_SEEDS, MANIFEST_RPC_URLS: baseEnv.MANIFEST_RPC_URLS };
        expect(() => loadConfig(withoutBackfill)).toThrow(/Invalid LEDGER_BACKFILL_RPC_URLS/);
        expect(() => loadConfig({ ...withoutBackfill, LEDGER_BACKFILL_RPC_URLS: '' })).toThrow(
            /Invalid LEDGER_BACKFILL_RPC_URLS/,
        );
        expect(() => loadConfig({ ...withoutBackfill, LEDGER_BACKFILL_RPC_URLS: 'https://only.example' })).toThrow(
            /at least two/,
        );
        expect(() =>
            loadConfig({
                ...withoutBackfill,
                LEDGER_BACKFILL_RPC_URLS: 'https://same.example, https://same.example',
            }),
        ).toThrow(/URLs must be distinct/);
        expect(() =>
            loadConfig({
                ...withoutBackfill,
                LEDGER_BACKFILL_RPC_URLS: 'https://same.example, https://same.example/',
            }),
        ).toThrow(/URLs must be distinct/);
        expect(() =>
            loadConfig({
                ...withoutBackfill,
                LEDGER_BACKFILL_RPC_URLS: 'ftp://archive-a.example, https://archive-b.example',
            }),
        ).toThrow(/HTTP or HTTPS URL/);
    });

    it('parses CRAWL_SEEDS into host/port pairs', () => {
        const config = loadConfig({ ...baseEnv, CRAWL_SEEDS: 'a.example.com, b.example.com:2459' });
        expect(config.crawlSeeds).toEqual([
            { host: 'a.example.com', port: undefined },
            { host: 'b.example.com', port: 2459 },
        ]);
    });

    it('preserves IPv6 CRAWL_SEEDS and supports bracketed IPv6 ports', () => {
        const config = loadConfig({ ...baseEnv, CRAWL_SEEDS: '2606:4700:4700::1111, [2001:4860:4860::8888]:51235' });
        expect(config.crawlSeeds).toEqual([
            { host: '2606:4700:4700::1111', port: undefined },
            { host: '2001:4860:4860::8888', port: 51235 },
        ]);
    });

    it('rejects ambiguous extra-colon CRAWL_SEEDS entries', () => {
        expect(() => loadConfig({ CRAWL_SEEDS: 'host:123:456' })).toThrow(/Invalid CRAWL_SEEDS/);
    });

    it('throws on a CRAWL_SEEDS entry with a non-positive-int port', () => {
        expect(() => loadConfig({ CRAWL_SEEDS: 'a.example.com:0' })).toThrow(/Invalid CRAWL_SEEDS/);
        expect(() => loadConfig({ CRAWL_SEEDS: 'a.example.com:nope' })).toThrow(/Invalid CRAWL_SEEDS/);
    });

    it('throws on a CRAWL_SEEDS port above 65535', () => {
        expect(() => loadConfig({ CRAWL_SEEDS: 'a.example.com:99999' })).toThrow(/Invalid CRAWL_SEEDS/);
    });

    it('rejects a CRAWL_SEEDS port written in scientific notation', () => {
        // Number('1e3') === 1000, which Number.isInteger would accept. The digit-only guard rejects it.
        expect(() => loadConfig({ CRAWL_SEEDS: 'a.example.com:1e3' })).toThrow(/Invalid CRAWL_SEEDS/);
    });

    it('rejects a bracketed CRAWL_SEEDS entry with no closing bracket', () => {
        expect(() => loadConfig({ CRAWL_SEEDS: '[::1' })).toThrow(
            "Invalid CRAWL_SEEDS entry '[::1', expected host[:port] or [ipv6][:port]",
        );
    });

    it('rejects a bracketed CRAWL_SEEDS entry that is not an IPv6 literal', () => {
        expect(() => loadConfig({ CRAWL_SEEDS: '[1.2.3.4]:2459' })).toThrow(
            "Invalid CRAWL_SEEDS entry '[1.2.3.4]:2459', expected bracketed IPv6 literal",
        );
    });

    it('rejects a bracketed CRAWL_SEEDS entry whose suffix is not a colon-port', () => {
        expect(() => loadConfig({ CRAWL_SEEDS: '[::1]80' })).toThrow(
            "Invalid CRAWL_SEEDS entry '[::1]80', expected host[:port] or [ipv6][:port]",
        );
    });

    it('rejects malformed UNL_PUBLISHERS without reflecting the configured value', () => {
        const secretUrl = 'https://user:password@publisher.example/list?token=secret';

        expect(() => loadConfig({ UNL_PUBLISHERS: `["${secretUrl}"` })).toThrow(
            /^Invalid UNL_PUBLISHERS, expected a JSON array$/,
        );
        expect(() => loadConfig({ UNL_PUBLISHERS: JSON.stringify(secretUrl) })).toThrow(
            /^Invalid UNL_PUBLISHERS, expected a JSON array$/,
        );
    });

    it('rejects a UNL_PUBLISHERS entry that is not an object', () => {
        expect(() => loadConfig({ UNL_PUBLISHERS: JSON.stringify(['not-an-object']) })).toThrow(
            'Invalid UNL_PUBLISHERS entry, expected an object',
        );
    });

    it('rejects a UNL_PUBLISHERS entry with an empty name', () => {
        expect(() =>
            loadConfig({
                UNL_PUBLISHERS: JSON.stringify([
                    { name: '', uri: 'https://u', publisherPublicKey: 'ed' + '1'.repeat(64) },
                ]),
            }),
        ).toThrow('Invalid UNL_PUBLISHERS entry, name must be a non-empty string');
    });

    it('rejects a UNL_PUBLISHERS entry with an empty uri', () => {
        expect(() =>
            loadConfig({
                UNL_PUBLISHERS: JSON.stringify([
                    { name: 'Custom', uri: '', publisherPublicKey: 'ed' + '1'.repeat(64) },
                ]),
            }),
        ).toThrow('Invalid UNL_PUBLISHERS entry, uri must be a non-empty string');
    });

    it('validates and canonicalizes configured public HTTP URLs', () => {
        const config = loadConfig({
            ...baseEnv,
            MANIFEST_RPC_URLS: 'http://rpc.example, https://secure-rpc.example/path',
            UNL_PUBLISHERS: JSON.stringify([
                {
                    name: 'Custom',
                    uri: 'https://publisher.example',
                    publisherPublicKey: 'ed' + '1'.repeat(64),
                },
            ]),
        });

        expect(config.manifestRpcUrls).toEqual(['http://rpc.example/', 'https://secure-rpc.example/path']);
        expect(config.unlPublishers[0]?.uri).toBe('https://publisher.example/');
    });

    it('rejects malformed or unsupported public HTTP URLs', () => {
        for (const url of ['not-a-url', 'file:///tmp/rpc', 'ftp://rpc.example', 'wss://rpc.example']) {
            expect(() => loadConfig({ ...baseEnv, MANIFEST_RPC_URLS: url })).toThrow(
                /Invalid MANIFEST_RPC_URLS.*HTTP or HTTPS URL/,
            );
            expect(() =>
                loadConfig({
                    ...baseEnv,
                    UNL_PUBLISHERS: JSON.stringify([
                        { name: 'Custom', uri: url, publisherPublicKey: 'ed' + '1'.repeat(64) },
                    ]),
                }),
            ).toThrow(/Invalid UNL_PUBLISHERS entry, uri must be an HTTP or HTTPS URL/);
        }
    });

    it('validates mainnet default publisher URLs through the startup URL parser', () => {
        expect(loadConfig({ ...baseEnv }).unlPublishers.map((publisher) => publisher.uri)).toEqual([
            'https://vl.ripple.com/',
            'https://unl.xrplf.org/',
        ]);
    });

    it('parses UNL publishers, manifest RPC, and ledger state refresh config', () => {
        const config = loadConfig({
            ...baseEnv,
            UNL_PUBLISHERS: JSON.stringify([
                {
                    name: 'Custom',
                    uri: 'https://example.test/unl',
                    publisherPublicKey: 'ed' + '1'.repeat(64),
                },
            ]),
            UNL_REFRESH_INTERVAL_MS: '10',
            UNL_FETCH_TIMEOUT_MS: '11',
            UNL_FETCH_CONCURRENCY: '2',
            MANIFEST_RPC_URLS: 'https://rpc1.example, https://rpc2.example',
            MANIFEST_RPC_MIN_INTERVAL_MS: '12',
            MANIFEST_RPC_TIMEOUT_MS: '13',
            LEDGER_BACKFILL_RPC_URLS: 'https://archive-a.example, https://archive-b.example',
            LEDGER_BACKFILL_TIMEOUT_MS: '18',
            LEDGER_BACKFILL_CONCURRENCY: '3',
            NEGATIVE_UNL_CHECK_INTERVAL_MS: '14',
            NEGATIVE_UNL_REFRESH_GRACE_MS: '15',
            AMENDMENT_REFRESH_INTERVAL_MS: '16',
            LEDGER_STATE_RPC_TIMEOUT_MS: '17',
        });

        expect(config.unlPublishers).toEqual([
            { name: 'Custom', uri: 'https://example.test/unl', publisherPublicKey: 'ED' + '1'.repeat(64) },
        ]);
        expect(config.unlRefreshIntervalMs).toBe(10);
        expect(config.unlFetchTimeoutMs).toBe(11);
        expect(config.unlFetchConcurrency).toBe(2);
        expect(config.manifestRpcUrls).toEqual(['https://rpc1.example/', 'https://rpc2.example/']);
        expect(config.manifestRpcMinIntervalMs).toBe(12);
        expect(config.manifestRpcTimeoutMs).toBe(13);
        expect(config.ledgerBackfillRpcUrls).toEqual(['https://archive-a.example/', 'https://archive-b.example/']);
        expect(config.ledgerBackfillTimeoutMs).toBe(18);
        expect(config.ledgerBackfillConcurrency).toBe(3);
        expect(config.negativeUnlCheckIntervalMs).toBe(14);
        expect(config.negativeUnlRefreshGraceMs).toBe(15);
        expect(config.amendmentRefreshIntervalMs).toBe(16);
        expect(config.ledgerStateRpcTimeoutMs).toBe(17);
    });

    it('rejects a non-positive MANIFEST_RPC_TIMEOUT_MS', () => {
        expect(() => loadConfig({ ...baseEnv, MANIFEST_RPC_TIMEOUT_MS: '0' })).toThrow(
            /Invalid MANIFEST_RPC_TIMEOUT_MS/,
        );
        expect(() => loadConfig({ ...baseEnv, MANIFEST_RPC_TIMEOUT_MS: '-1' })).toThrow(
            /Invalid MANIFEST_RPC_TIMEOUT_MS/,
        );
    });

    it('rejects non-positive ledger backfill timeout and concurrency', () => {
        expect(() => loadConfig({ ...baseEnv, LEDGER_BACKFILL_TIMEOUT_MS: '0' })).toThrow(
            /Invalid LEDGER_BACKFILL_TIMEOUT_MS/,
        );
        expect(() => loadConfig({ ...baseEnv, LEDGER_BACKFILL_CONCURRENCY: '0' })).toThrow(
            /Invalid LEDGER_BACKFILL_CONCURRENCY/,
        );
    });

    it('uses NEGATIVE_UNL_REFRESH_INTERVAL_MS as a check interval alias when the new name is absent', () => {
        const config = loadConfig({ ...baseEnv, NEGATIVE_UNL_REFRESH_INTERVAL_MS: '14' });
        expect(config.negativeUnlCheckIntervalMs).toBe(14);
    });

    it('lets NEGATIVE_UNL_CHECK_INTERVAL_MS win over the old refresh interval alias', () => {
        const config = loadConfig({
            ...baseEnv,
            NEGATIVE_UNL_CHECK_INTERVAL_MS: '15',
            NEGATIVE_UNL_REFRESH_INTERVAL_MS: '14',
        });
        expect(config.negativeUnlCheckIntervalMs).toBe(15);
    });

    it('uses NEGATIVE_UNL_GRACE_PERIOD_MS as a grace period alias when the new name is absent', () => {
        const config = loadConfig({ ...baseEnv, NEGATIVE_UNL_GRACE_PERIOD_MS: '25000' });
        expect(config.negativeUnlRefreshGraceMs).toBe(25000);
    });

    it('lets NEGATIVE_UNL_REFRESH_GRACE_MS win over the old grace period alias', () => {
        const config = loadConfig({
            ...baseEnv,
            NEGATIVE_UNL_REFRESH_GRACE_MS: '26000',
            NEGATIVE_UNL_GRACE_PERIOD_MS: '25000',
        });
        expect(config.negativeUnlRefreshGraceMs).toBe(26000);
    });

    it('rejects zero, negative, or junk NEGATIVE_UNL_CHECK_INTERVAL_MS', () => {
        expect(() => loadConfig({ ...baseEnv, NEGATIVE_UNL_CHECK_INTERVAL_MS: '0' })).toThrow(
            /Invalid NEGATIVE_UNL_CHECK_INTERVAL_MS/,
        );
        expect(() => loadConfig({ ...baseEnv, NEGATIVE_UNL_CHECK_INTERVAL_MS: '-1' })).toThrow(
            /Invalid NEGATIVE_UNL_CHECK_INTERVAL_MS/,
        );
        expect(() => loadConfig({ ...baseEnv, NEGATIVE_UNL_CHECK_INTERVAL_MS: 'junk' })).toThrow(
            /Invalid NEGATIVE_UNL_CHECK_INTERVAL_MS/,
        );
    });

    it('rejects zero, negative, or junk NEGATIVE_UNL_REFRESH_INTERVAL_MS alias', () => {
        expect(() => loadConfig({ ...baseEnv, NEGATIVE_UNL_REFRESH_INTERVAL_MS: '0' })).toThrow(
            /Invalid NEGATIVE_UNL_REFRESH_INTERVAL_MS/,
        );
        expect(() => loadConfig({ ...baseEnv, NEGATIVE_UNL_REFRESH_INTERVAL_MS: '-1' })).toThrow(
            /Invalid NEGATIVE_UNL_REFRESH_INTERVAL_MS/,
        );
        expect(() => loadConfig({ ...baseEnv, NEGATIVE_UNL_REFRESH_INTERVAL_MS: 'junk' })).toThrow(
            /Invalid NEGATIVE_UNL_REFRESH_INTERVAL_MS/,
        );
    });

    it('rejects zero, negative, or junk NEGATIVE_UNL_REFRESH_GRACE_MS', () => {
        expect(() => loadConfig({ ...baseEnv, NEGATIVE_UNL_REFRESH_GRACE_MS: '0' })).toThrow(
            /Invalid NEGATIVE_UNL_REFRESH_GRACE_MS/,
        );
        expect(() => loadConfig({ ...baseEnv, NEGATIVE_UNL_REFRESH_GRACE_MS: '-1' })).toThrow(
            /Invalid NEGATIVE_UNL_REFRESH_GRACE_MS/,
        );
        expect(() => loadConfig({ ...baseEnv, NEGATIVE_UNL_REFRESH_GRACE_MS: 'junk' })).toThrow(
            /Invalid NEGATIVE_UNL_REFRESH_GRACE_MS/,
        );
    });

    it('rejects zero, negative, or junk NEGATIVE_UNL_GRACE_PERIOD_MS alias', () => {
        expect(() => loadConfig({ ...baseEnv, NEGATIVE_UNL_GRACE_PERIOD_MS: '0' })).toThrow(
            /Invalid NEGATIVE_UNL_GRACE_PERIOD_MS/,
        );
        expect(() => loadConfig({ ...baseEnv, NEGATIVE_UNL_GRACE_PERIOD_MS: '-1' })).toThrow(
            /Invalid NEGATIVE_UNL_GRACE_PERIOD_MS/,
        );
        expect(() => loadConfig({ ...baseEnv, NEGATIVE_UNL_GRACE_PERIOD_MS: 'junk' })).toThrow(
            /Invalid NEGATIVE_UNL_GRACE_PERIOD_MS/,
        );
    });

    it('rejects zero, negative, or junk AMENDMENT_REFRESH_INTERVAL_MS', () => {
        expect(() => loadConfig({ ...baseEnv, AMENDMENT_REFRESH_INTERVAL_MS: '0' })).toThrow(
            /Invalid AMENDMENT_REFRESH_INTERVAL_MS/,
        );
        expect(() => loadConfig({ ...baseEnv, AMENDMENT_REFRESH_INTERVAL_MS: '-1' })).toThrow(
            /Invalid AMENDMENT_REFRESH_INTERVAL_MS/,
        );
        expect(() => loadConfig({ ...baseEnv, AMENDMENT_REFRESH_INTERVAL_MS: 'junk' })).toThrow(
            /Invalid AMENDMENT_REFRESH_INTERVAL_MS/,
        );
    });

    it('rejects zero, negative, or junk LEDGER_STATE_RPC_TIMEOUT_MS', () => {
        expect(() => loadConfig({ ...baseEnv, LEDGER_STATE_RPC_TIMEOUT_MS: '0' })).toThrow(
            /Invalid LEDGER_STATE_RPC_TIMEOUT_MS/,
        );
        expect(() => loadConfig({ ...baseEnv, LEDGER_STATE_RPC_TIMEOUT_MS: '-1' })).toThrow(
            /Invalid LEDGER_STATE_RPC_TIMEOUT_MS/,
        );
        expect(() => loadConfig({ ...baseEnv, LEDGER_STATE_RPC_TIMEOUT_MS: 'junk' })).toThrow(
            /Invalid LEDGER_STATE_RPC_TIMEOUT_MS/,
        );
    });

    it('defaults non-mainnet UNL publishers to empty while preserving explicit manifest RPC URLs', () => {
        const config = loadConfig({ ...baseEnv, NETWORK: 'testnet' });
        expect(config.unlPublishers).toEqual([]);
        expect(config.manifestRpcUrls).toEqual(['https://rpc.example/']);
    });

    it('rejects invalid UNL publisher JSON', () => {
        expect(() => loadConfig({ UNL_PUBLISHERS: 'not-json' })).toThrow(/Invalid UNL_PUBLISHERS/);
        expect(() =>
            loadConfig({
                UNL_PUBLISHERS: JSON.stringify([{ name: 'Bad', uri: 'https://u.example', publisherPublicKey: 'x' }]),
            }),
        ).toThrow(/publisherPublicKey/);
    });

    it('parses valid env', () => {
        const config = loadConfig({
            ...baseEnv,
            NETWORK: 'testnet',
            NODE_ENV: 'production',
            LOG_LEVEL: 'debug',
            HEALTH_PORT: '9090',
            HEARTBEAT_INTERVAL_MS: '5000',
            DATABASE_URL: 'postgres://u:p@db:5432/obs',
            POSTGRES_SSL_MODE: 'verify-full',
            POSTGRES_SSL_CA: 'test-ca',
            WRITER_MAX_BUFFERED_FACTS: '500',
            WRITER_BATCH_SIZE: '50',
            WRITER_FLUSH_INTERVAL_MS: '250',
        });
        expect(config.network).toBe('testnet');
        expect(config.nodeEnv).toBe('production');
        expect(config.logLevel).toBe('debug');
        expect(config.healthPort).toBe(9090);
        expect(config.heartbeatIntervalMs).toBe(5000);
        expect(config.databaseUrl).toBe('postgres://u:p@db:5432/obs');
        expect(config.writerMaxBufferedFacts).toBe(500);
        expect(config.writerBatchSize).toBe(50);
        expect(config.writerFlushIntervalMs).toBe(250);
    });

    it('defaults DATABASE_URL only when the variable is genuinely absent', () => {
        // An absent variable keeps the dev-convenience default.
        expect(loadConfig({ ...baseEnv }).databaseUrl).toBe('postgres://vhs:vhs@localhost:55432/vhs_plus');
        // A present-but-empty or whitespace value is a misconfiguration, not a request for the default.
        expect(() => loadConfig({ DATABASE_URL: '' })).toThrow(/Invalid DATABASE_URL/);
        expect(() => loadConfig({ DATABASE_URL: '   ' })).toThrow(/Invalid DATABASE_URL/);
    });

    it('defaults NETWORK only when the variable is genuinely absent', () => {
        expect(loadConfig({ ...baseEnv }).network).toBe('mainnet');
        expect(() => loadConfig({ NETWORK: '' })).toThrow(/Invalid NETWORK/);
        expect(() => loadConfig({ NETWORK: '   ' })).toThrow(/Invalid NETWORK/);
    });

    it('trims padded NETWORK so accidental padding still selects the mainnet defaults', () => {
        // ' mainnet' copied from an env file must not silently disable the mainnet defaults.
        const config = loadConfig({ ...baseEnv, NETWORK: ' mainnet' });
        expect(config.network).toBe('mainnet');
        expect(config.expectedNetworkId).toBe(0);
        expect(config.unlPublishers.map((publisher) => publisher.name)).toEqual(['Ripple', 'XRPLF']);
        expect(config.manifestRpcUrls).toEqual(['https://rpc.example/']);
    });

    it('rejects a validation ledger lag wider than the hot window, accepting them equal', () => {
        // A lag above the window makes the converter dedup and verify validations the gate then drops.
        expect(() =>
            loadConfig({ STREAM_VALIDATION_MAX_LEDGER_LAG: '1025', VALIDATION_HOT_WINDOW_LEDGERS: '1024' }),
        ).toThrow(/Invalid STREAM_VALIDATION_MAX_LEDGER_LAG/);
        // The boundary where lag equals the window is allowed.
        const config = loadConfig({
            ...baseEnv,
            STREAM_VALIDATION_MAX_LEDGER_LAG: '1024',
            VALIDATION_HOT_WINDOW_LEDGERS: '1024',
        });
        expect(config.streamValidationMaxLedgerLag).toBe(1024);
    });

    it('throws when WRITER_BATCH_SIZE exceeds WRITER_MAX_BUFFERED_FACTS', () => {
        expect(() => loadConfig({ WRITER_MAX_BUFFERED_FACTS: '100', WRITER_BATCH_SIZE: '200' })).toThrow(
            /Invalid WRITER_BATCH_SIZE/,
        );
    });

    it('throws when WRITER_BATCH_SIZE exceeds the bind-parameter ceiling, accepting it at the ceiling', () => {
        // Above the ceiling a batchSize-chunked INSERT can blow past Postgres's 65535 bind-parameter cap
        // and the writer would retry the failing group at the same size forever. The ceiling is owned by
        // packages/postgres beside the insert projections, so assert against the exported constant. A
        // generous buffer keeps the max-buffered check from tripping first.
        const overCeiling = String(MAX_FACT_ROWS_PER_INSERT + 1);
        expect(() => loadConfig({ WRITER_MAX_BUFFERED_FACTS: '70000', WRITER_BATCH_SIZE: overCeiling })).toThrow(
            new RegExp(`Invalid WRITER_BATCH_SIZE '${overCeiling}', must not exceed '${MAX_FACT_ROWS_PER_INSERT}'`),
        );
        const config = loadConfig({
            ...baseEnv,
            WRITER_MAX_BUFFERED_FACTS: '70000',
            WRITER_BATCH_SIZE: String(MAX_FACT_ROWS_PER_INSERT),
        });
        expect(config.writerBatchSize).toBe(MAX_FACT_ROWS_PER_INSERT);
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

    it('rejects a HEALTH_PORT above 65535', () => {
        expect(() => loadConfig({ HEALTH_PORT: '99999' })).toThrow(/Invalid HEALTH_PORT/);
    });

    it('throws on non-positive-int HEARTBEAT_INTERVAL_MS', () => {
        expect(() => loadConfig({ HEARTBEAT_INTERVAL_MS: '0' })).toThrow(/Invalid HEARTBEAT_INTERVAL_MS/);
        expect(() => loadConfig({ HEARTBEAT_INTERVAL_MS: '-100' })).toThrow(/Invalid HEARTBEAT_INTERVAL_MS/);
    });
});
