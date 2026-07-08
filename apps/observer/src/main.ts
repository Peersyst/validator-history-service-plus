import { createPostgresStore } from '@vhs-plus/postgres';
import { createCrawlFetcherHandle, createXrplStreamClient } from '@vhs-plus/xrpl';
import { createAmendmentRefreshTask } from './workers/amendments/task.ts';
import { createCrawlTask } from './workers/crawl/task.ts';
import { createStreamCandidateRegistry } from './workers/streams/registry.ts';
import { createStreamHealth, createStreamHealthTask } from './workers/streams/health.ts';
import { createMessageDispatch } from './workers/streams/dispatch.ts';
import { StreamSupervisor } from './workers/streams/supervisor.ts';
import { createValidationDeduper } from './workers/streams/deduper.ts';
import { createLedgerQuorum } from './workers/streams/ledger-quorum.ts';
import { ManifestBackfillQueue } from './workers/identity/manifest.ts';
import { SigningKeyResolverCache } from './workers/identity/signing-key.ts';
import { createSigningKeySeedComponent } from './workers/identity/seed.ts';
import { createNegativeUnlTask } from './workers/negative-unl/task.ts';
import { createUnlTask } from './workers/unl/task.ts';
import { createCompactionTask } from './workers/compaction/task.ts';
import { loadConfig } from './runtime/config.ts';
import { HealthServer, type HealthInfo } from './runtime/health.ts';
import { Application, installSignalHandlers, type Component } from './runtime/lifecycle.ts';
import { createAgreedLedgerState } from './runtime/agreed-ledger.ts';
import { createLogger } from './runtime/logger.ts';
import { Scheduler } from './runtime/scheduler.ts';
import { Writer } from './writer/writer.ts';

async function main(): Promise<void> {
    const config = loadConfig();
    const logger = createLogger({ level: config.logLevel, name: 'observer' });

    logger.info(
        {
            module: 'observer',
            data: {
                network: config.network,
                nodeEnv: config.nodeEnv,
                version: config.version,
            },
        },
        'starting observer',
    );

    const startedAt = Date.now();
    const uptimeSeconds = (): number => Math.floor((Date.now() - startedAt) / 1000);

    const store = createPostgresStore(config.databaseUrl, {
        onPoolError: (error) => {
            logger.error({ module: 'postgres', err: error }, 'postgres pool idle client error');
        },
    });
    const storeComponent: Component = {
        name: 'postgres',
        start: () => store.ping(),
        stop: () => store.close(),
    };

    const writer = new Writer({
        persistFactBatch: store.persistFactBatch,
        logger,
        maxBufferedFacts: config.writerMaxBufferedFacts,
        batchSize: config.writerBatchSize,
        flushIntervalMs: config.writerFlushIntervalMs,
    });

    const signingKeys = new SigningKeyResolverCache();
    const signingKeySeed = createSigningKeySeedComponent({ store: store.identity, cache: signingKeys, logger });

    const manifestBackfill = new ManifestBackfillQueue({
        rpcUrls: config.manifestRpcUrls,
        minIntervalMs: config.manifestRpcMinIntervalMs,
        timeoutMs: config.manifestRpcTimeoutMs,
        writer,
        cache: signingKeys,
        logger,
        now: () => new Date(),
    });

    const crawlFetcher = createCrawlFetcherHandle({ timeoutMs: config.crawlTimeoutMs });
    const crawlComponent: Component = {
        name: 'xrpl-crawl-http',
        start: async () => {},
        stop: () => crawlFetcher.close(),
    };

    const streamCandidates = createStreamCandidateRegistry();
    const streamHealth = createStreamHealth();
    const streamClient = createXrplStreamClient({ connectTimeoutMs: config.streamConnectTimeoutMs });
    const agreedLedger = createAgreedLedgerState();
    const ledgerQuorum = createLedgerQuorum({ hotWindowLedgers: config.validationHotWindowLedgers });
    const messageDispatch = createMessageDispatch({
        writer,
        health: streamHealth,
        deduper: createValidationDeduper(),
        ledgerQuorum,
        agreedLedger,
        logger,
        expectedNetworkId: config.expectedNetworkId,
        validationMaxLedgerLag: config.streamValidationMaxLedgerLag,
        signingKeys,
        manifestBackfill,
    });
    const streamSupervisor = new StreamSupervisor({
        writer,
        store: store.streams,
        candidates: streamCandidates,
        client: streamClient,
        health: streamHealth,
        messageDispatch,
        ledgerQuorum,
        agreedLedger,
        logger,
        now: () => new Date(),
        endpointDefaults: { protocols: config.streamWsProtocols, ports: config.streamWsPorts },
        attemptBackoffBaseMs: config.streamAttemptBackoffBaseMs,
        attemptBackoffMaxMs: config.streamAttemptBackoffMaxMs,
        reconcileIntervalMs: config.streamReconcileIntervalMs,
        connectConcurrency: config.streamConnectConcurrency,
    });

    const scheduler = new Scheduler({ logger });

    scheduler.register({
        name: 'heartbeat',
        intervalMs: config.heartbeatIntervalMs,
        runOnStart: true,
        run: () => {
            logger.info({ module: 'observer', data: { uptimeSeconds: uptimeSeconds() } }, 'heartbeat');
        },
    });

    scheduler.register(
        createCrawlTask({
            writer,
            store: store.crawl,
            fetchCrawl: crawlFetcher.fetchCrawl,
            seeds: config.crawlSeeds,
            intervalMs: config.crawlIntervalMs,
            concurrency: config.crawlConcurrency,
            ledgerRangeThreshold: config.crawlLedgerRangeThreshold,
            logger,
            onSuccessfulCrawl: (data) => {
                streamCandidates.applyCrawlSnapshot(data.streamCandidates);
            },
        }),
    );

    scheduler.register(
        createUnlTask({
            publishers: config.unlPublishers,
            intervalMs: config.unlRefreshIntervalMs,
            timeoutMs: config.unlFetchTimeoutMs,
            concurrency: config.unlFetchConcurrency,
            writer,
            store: store.unl,
            signingKeys,
            logger,
            now: () => new Date(),
        }),
    );

    scheduler.register(
        createNegativeUnlTask({
            rpcUrls: config.manifestRpcUrls,
            checkIntervalMs: config.negativeUnlCheckIntervalMs,
            graceMs: config.negativeUnlRefreshGraceMs,
            timeoutMs: config.ledgerStateRpcTimeoutMs,
            writer,
            store: store.unl,
            agreedLedger,
            logger,
            now: () => new Date(),
        }),
    );

    scheduler.register(
        createAmendmentRefreshTask({
            rpcUrls: config.manifestRpcUrls,
            intervalMs: config.amendmentRefreshIntervalMs,
            timeoutMs: config.ledgerStateRpcTimeoutMs,
            writer,
            store: store.amendments,
            logger,
            now: () => new Date(),
        }),
    );

    scheduler.register(
        createCompactionTask({
            store: store.compaction,
            intervalMs: config.compactionIntervalMs,
            hotWindowLedgers: config.validationHotWindowLedgers,
            opsRetentionDays: config.opsRetentionDays,
            hourlyRetentionDays: config.rollupHourlyRetentionDays,
            dailyRetentionDays: config.rollupDailyRetentionDays,
        }),
    );

    scheduler.register(
        createStreamHealthTask({
            writer,
            health: streamHealth,
            version: config.version,
            intervalMs: config.streamHealthIntervalMs,
        }),
    );

    const info = (): HealthInfo => ({
        status: 'ok',
        uptimeSeconds: uptimeSeconds(),
        version: config.version,
        network: config.network,
    });

    const health = new HealthServer({ logger, port: config.healthPort, info });

    // Components start in this order and stop in reverse: the store is registered first so it closes last, letting the writer flush everything before Postgres shuts down. The signing-key cache is seeded before stream subscription, and scheduler stops before direct UNL writes can race shutdown.
    const app = new Application({
        logger,
        components: [
            storeComponent,
            writer,
            crawlComponent,
            manifestBackfill,
            signingKeySeed,
            streamSupervisor,
            scheduler,
            health,
        ],
    });

    try {
        await app.start();
    } catch (error) {
        logger.error({ module: 'main', err: error }, 'fatal: failed to start');
        process.exit(1);
    }

    installSignalHandlers(app, logger);
}

main().catch((error) => {
    console.error('fatal: observer failed to start', error);
    process.exit(1);
});
