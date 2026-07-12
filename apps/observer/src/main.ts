import { Result } from '@vhs-plus/domain';
import { createPostgresStore } from '@vhs-plus/postgres';
import {
    createCrawlFetcherHandle,
    createXrplPeerProbeClient,
    createXrplStreamClient,
    generateProbeKeypair,
} from '@vhs-plus/xrpl';
import { createAmendmentRefreshTask } from './workers/amendments/task.ts';
import { createCrawlTask } from './workers/crawl/task.ts';
import { createListedKeyGate } from './workers/crawl/listed-key-gate.ts';
import { createIpwhoisGeoLookup } from './geo/geo-lookup.ts';
import { createGeoTask } from './workers/geo/task.ts';
import { ProbeSupervisor } from './workers/ping/supervisor.ts';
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
import { createLedgerBackfillService } from './workers/ledger-backfill/service.ts';
import { createRetentionTask } from './workers/retention/task.ts';
import { loadConfig } from './runtime/config.ts';
import { HealthServer, type HealthInfo } from './runtime/health.ts';
import { Application, installSignalHandlers, type Component } from './runtime/lifecycle.ts';
import { createAgreedLedgerState } from './runtime/agreed-ledger.ts';
import { createLogger } from './runtime/logger.ts';
import { createReadinessProbe } from './runtime/readiness.ts';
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
    // One injected clock shared by the Postgres probe admission guard, probe compaction drop, and the
    // geo/probe workers, so the wall-clock retention boundary is read from a single source.
    const now = (): Date => new Date();

    const store = createPostgresStore(config.databaseUrl, {
        onPoolError: (error) => {
            logger.error({ module: 'postgres', err: error }, 'postgres pool idle client error');
        },
        probeHotWindowMs: config.probeHotWindowMs,
        now,
        pool: {
            max: config.postgresPoolMax,
            idleTimeoutMillis: config.postgresIdleTimeoutMs,
            connectionTimeoutMillis: config.postgresConnectTimeoutMs,
            queryTimeoutMillis: config.postgresQueryTimeoutMs,
            idleInTransactionTimeoutMillis: config.postgresIdleInTransactionTimeoutMs,
            maxLifetimeSeconds: config.postgresMaxLifetimeSeconds,
        },
        ssl: config.postgresSsl,
    });
    const storeComponent: Component = {
        name: 'postgres',
        start: () => store.ping(),
        stop: () => store.close(),
    };
    const ledgerBackfill = createLedgerBackfillService({
        rpcUrls: config.ledgerBackfillRpcUrls,
        timeoutMs: config.ledgerBackfillTimeoutMs,
        concurrency: config.ledgerBackfillConcurrency,
        store: {
            recordCorroboratedLedgerBranches: async (branches) => {
                const result = await store.ledgerBackfill.recordCorroboratedLedgerBranches(branches);
                if (Result.isError(result)) {
                    throw result.error;
                }
            },
            loadBranchesMissingParentHash: async (args) => {
                const result = await store.ledgerBackfill.loadBranchesMissingParentHash(args);
                if (Result.isError(result)) {
                    throw result.error;
                }
                return result.value;
            },
            fillLedgerBranchParentHash: async (args) => {
                const result = await store.ledgerBackfill.fillLedgerBranchParentHash(args);
                if (Result.isError(result)) {
                    throw result.error;
                }
                return result.value;
            },
        },
        logger,
        now,
    });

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

    // The probe supervisor is mandatory (no enable flag). One ephemeral node keypair is generated here
    // and passed down so apps/observer never gains a ripple-* dependency.
    const probeKeypair = generateProbeKeypair();
    const probeClient = createXrplPeerProbeClient({
        connectTimeoutMs: config.probeConnectTimeoutMs,
        handshakeTimeoutMs: config.probeHandshakeTimeoutMs,
    });
    const probeSupervisor = new ProbeSupervisor({
        client: probeClient,
        store: store.probe,
        writer,
        keypair: probeKeypair.keypair,
        expectedNetworkId: config.expectedNetworkId,
        logger,
        now,
        pingIntervalMs: config.probePingIntervalMs,
        pongTimeoutMs: config.probePongTimeoutMs,
        maxConnections: config.probeMaxConnections,
        connectCooldownMs: config.probeConnectCooldownMs,
        targetRecencyMs: config.probeTargetRecencyMs,
        reconcileIntervalMs: config.probeReconcileIntervalMs,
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

    // Listed-only keys must recur before they anchor: hubs list one-shot ephemeral identities from
    // transient P2P tools, and the observer's own probe key is listed back by every probed node.
    // The staging TTL spans several crawl cycles so a real node's second sighting always lands.
    const listedKeyGate = createListedKeyGate({
        loadKnownNodeKeys: async () => {
            const known = await store.crawl.loadNodePublicKeys();
            if (Result.isError(known)) {
                throw known.error;
            }
            return known.value;
        },
        ownNodeKeys: [probeKeypair.nodePublicKeyBase58],
        now,
        stagingTtlMs: config.crawlIntervalMs * 5,
    });

    scheduler.register(
        createCrawlTask({
            writer,
            store: store.crawl,
            gate: listedKeyGate,
            fetchCrawl: crawlFetcher.fetchCrawl,
            seeds: config.crawlSeeds,
            intervalMs: config.crawlIntervalMs,
            concurrency: config.crawlConcurrency,
            ledgerRangeThreshold: config.crawlLedgerRangeThreshold,
            expectedNetworkId: config.expectedNetworkId,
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
            ledgerBackfill,
            intervalMs: config.compactionIntervalMs,
            hotWindowLedgers: config.validationHotWindowLedgers,
            configuredPublisherMasterKeys: config.unlPublishers.map((publisher) => publisher.publisherPublicKey),
            probeHotWindowMs: config.probeHotWindowMs,
        }),
    );

    // Row-level time retention runs on its own daily cadence, separate from compaction: it trims aged flat-table
    // rows, while compaction evicts whole partitions from the raw sample tables.
    scheduler.register(
        createRetentionTask({
            store: store.retention,
            intervalMs: config.retentionIntervalMs,
            days: {
                retention: config.retentionDays,
                nodePeerListing: config.nodePeerListingRetentionDays,
                hourly: config.rollupHourlyRetentionDays,
                daily: config.rollupDailyRetentionDays,
            },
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

    const geoLookup = createIpwhoisGeoLookup({ timeoutMs: config.geoLookupTimeoutMs });
    scheduler.register(
        createGeoTask({
            intervalMs: config.geoRefreshIntervalMs,
            stalenessDays: config.geoStalenessDays,
            recencyMs: config.geoTargetRecencyMs,
            concurrency: config.geoConcurrency,
            geoLookup,
            store: store.geo,
            writer,
            logger,
            now,
        }),
    );

    const info = (): HealthInfo => ({
        status: 'ok',
        uptimeSeconds: uptimeSeconds(),
        version: config.version,
        network: config.network,
    });

    const readiness = createReadinessProbe({
        pingDatabase: () => store.ping(),
        streamHealth,
        minConnectedNodes: config.readinessMinConnectedNodes,
        streamStaleMs: config.readinessStreamStaleMs,
        version: config.version,
        now,
    });
    const health = new HealthServer({ logger, port: config.healthPort, info, readiness });

    // Components start in this order and stop in reverse: the store is registered first so it closes last, letting the writer flush everything before Postgres shuts down. The signing-key cache is seeded before stream subscription, and scheduler stops before direct UNL writes can race shutdown. The probe supervisor sits after the writer and before the scheduler so, on stop, the scheduler halts first, then the probe supervisor closes its sockets and stops enqueuing probe rows, and only then does the writer drain.
    const app = new Application({
        logger,
        startupCleanup: {
            graceMs: config.shutdownGraceMs,
            watchdogMs: config.shutdownWatchdogMs,
        },
        components: [
            storeComponent,
            writer,
            crawlComponent,
            manifestBackfill,
            signingKeySeed,
            streamSupervisor,
            probeSupervisor,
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

    installSignalHandlers(app, logger, {
        shutdownGraceMs: config.shutdownGraceMs,
        shutdownWatchdogMs: config.shutdownWatchdogMs,
    });
}

main().catch((error) => {
    console.error('fatal: observer failed to start', error);
    process.exit(1);
});
