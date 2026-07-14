import { pathToFileURL } from 'node:url';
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
import { createIpqueryGeoLookup } from './geo/providers/ipquery.ts';
import { createGeoTask } from './workers/geo/task.ts';
import { ProbeSupervisor } from './workers/probe/supervisor.ts';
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
import { createProbeCompactionTask } from './workers/compaction/probe-task.ts';
import { createValidationCompactionTask } from './workers/compaction/validation-task.ts';
import { createLedgerBackfillService } from './workers/ledger-backfill/service.ts';
import { createRetentionTask } from './workers/retention/task.ts';
import { loadConfig, type Config } from './runtime/config.ts';
import { HealthServer, type HealthInfo } from './runtime/health.ts';
import { Application, installSignalHandlers, type Component } from './runtime/lifecycle.ts';
import { createAgreedLedgerState } from './runtime/agreed-ledger.ts';
import { safeErrorTag } from './runtime/error-tag.ts';
import { createLogger, type Logger } from './runtime/logger.ts';
import { createReadinessProbe } from './runtime/readiness.ts';
import { Scheduler, type ScheduledTask } from './runtime/scheduler.ts';
import { Writer } from './writer/writer.ts';

type ObserverStore = ReturnType<typeof createPostgresStore>;
type Now = () => Date;
type TaskRegistrar = Pick<Scheduler, 'register'>;

/** Inputs whose values determine the concrete observer process composition. */
export interface ObserverCompositionOptions {
    readonly config: Config;
    readonly logger: Logger;
    readonly now: Now;
    readonly uptimeSeconds: () => number;
}

/** Testable observer wiring assembled without starting components or installing process handlers. */
export interface ObserverComposition {
    readonly app: Application;
    readonly scheduledTaskNames: readonly string[];
    readonly componentNames: readonly string[];
}

function createPersistenceRuntime(config: Config, logger: Logger, now: Now) {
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
        // Pass the shutdown deadline so the pool close drains any late stream session-open workflow
        // (its row insert or compensating close) before ending the pool, without waiting unbounded.
        stop: (ctx) => store.close({ signal: ctx.signal }),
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

    return { store, storeComponent, ledgerBackfill, writer };
}

function createStreamRuntime(args: {
    readonly config: Config;
    readonly logger: Logger;
    readonly now: Now;
    readonly store: ObserverStore;
    readonly writer: Writer;
}) {
    const signingKeys = new SigningKeyResolverCache();
    const signingKeySeed = createSigningKeySeedComponent({
        store: args.store.identity,
        cache: signingKeys,
        logger: args.logger,
    });
    const manifestBackfill = new ManifestBackfillQueue({
        rpcUrls: args.config.manifestRpcUrls,
        minIntervalMs: args.config.manifestRpcMinIntervalMs,
        timeoutMs: args.config.manifestRpcTimeoutMs,
        writer: args.writer,
        cache: signingKeys,
        logger: args.logger,
        now: args.now,
    });

    const crawlFetcher = createCrawlFetcherHandle({ timeoutMs: args.config.crawlTimeoutMs });
    const crawlComponent: Component = {
        name: 'xrpl-crawl-http',
        start: async () => {},
        stop: () => crawlFetcher.close(),
    };

    const streamCandidates = createStreamCandidateRegistry();
    const streamHealth = createStreamHealth();
    const streamClient = createXrplStreamClient({ connectTimeoutMs: args.config.streamConnectTimeoutMs });
    const agreedLedger = createAgreedLedgerState();
    const ledgerQuorum = createLedgerQuorum({ hotWindowLedgers: args.config.validationHotWindowLedgers });
    const messageDispatch = createMessageDispatch({
        writer: args.writer,
        health: streamHealth,
        deduper: createValidationDeduper(),
        ledgerQuorum,
        agreedLedger,
        logger: args.logger,
        expectedNetworkId: args.config.expectedNetworkId,
        validationMaxLedgerLag: args.config.streamValidationMaxLedgerLag,
        signingKeys,
        manifestBackfill,
    });
    const streamSupervisor = new StreamSupervisor({
        writer: args.writer,
        store: args.store.streams,
        candidates: streamCandidates,
        client: streamClient,
        health: streamHealth,
        messageDispatch,
        ledgerQuorum,
        agreedLedger,
        logger: args.logger,
        now: args.now,
        endpointDefaults: { protocols: args.config.streamWsProtocols, ports: args.config.streamWsPorts },
        attemptBackoffBaseMs: args.config.streamAttemptBackoffBaseMs,
        attemptBackoffMaxMs: args.config.streamAttemptBackoffMaxMs,
        reconcileIntervalMs: args.config.streamReconcileIntervalMs,
        connectConcurrency: args.config.streamConnectConcurrency,
    });

    return {
        signingKeys,
        signingKeySeed,
        manifestBackfill,
        crawlFetcher,
        crawlComponent,
        streamCandidates,
        streamHealth,
        agreedLedger,
        streamSupervisor,
    };
}

function createProbeRuntime(args: {
    readonly config: Config;
    readonly logger: Logger;
    readonly now: Now;
    readonly store: ObserverStore;
    readonly writer: Writer;
}) {
    // The probe supervisor is mandatory (no enable flag). One ephemeral node keypair is generated here
    // and owned by the client so apps/observer never gains a ripple-* dependency.
    const probeKeypair = generateProbeKeypair();
    const probeClient = createXrplPeerProbeClient({
        keypair: probeKeypair.keypair,
        networkId: args.config.expectedNetworkId,
        connectTimeoutMs: args.config.probeConnectTimeoutMs,
        handshakeTimeoutMs: args.config.probeHandshakeTimeoutMs,
    });
    const probeSupervisor = new ProbeSupervisor({
        client: probeClient,
        store: args.store.probe,
        writer: args.writer,
        logger: args.logger,
        now: args.now,
        pingIntervalMs: args.config.probePingIntervalMs,
        pongTimeoutMs: args.config.probePongTimeoutMs,
        maxConnections: args.config.probeMaxConnections,
        connectCooldownMs: args.config.probeConnectCooldownMs,
        targetRecencyMs: args.config.probeTargetRecencyMs,
        reconcileIntervalMs: args.config.probeReconcileIntervalMs,
    });

    return { probeKeypair, probeSupervisor };
}

function registerHeartbeatAndCrawlTasks(args: {
    readonly config: Config;
    readonly logger: Logger;
    readonly now: Now;
    readonly uptimeSeconds: () => number;
    readonly scheduler: TaskRegistrar;
    readonly store: ObserverStore;
    readonly writer: Writer;
    readonly probeKeypair: ReturnType<typeof generateProbeKeypair>;
    readonly crawlFetcher: ReturnType<typeof createCrawlFetcherHandle>;
    readonly streamCandidates: ReturnType<typeof createStreamCandidateRegistry>;
}): void {
    args.scheduler.register({
        name: 'heartbeat',
        intervalMs: args.config.heartbeatIntervalMs,
        runOnStart: true,
        run: () => {
            args.logger.info({ module: 'observer', data: { uptimeSeconds: args.uptimeSeconds() } }, 'heartbeat');
        },
    });

    // Listed-only keys must recur before they anchor: hubs list one-shot ephemeral identities from
    // transient P2P tools, and the observer's own probe key is listed back by every probed node.
    // The staging TTL spans several crawl cycles so a real node's second sighting always lands.
    const listedKeyGate = createListedKeyGate({
        loadKnownNodeKeys: async () => {
            const known = await args.store.crawl.loadNodePublicKeys();
            if (Result.isError(known)) {
                throw known.error;
            }
            return known.value;
        },
        ownNodeKeys: [args.probeKeypair.nodePublicKeyBase58],
        now: args.now,
        stagingTtlMs: args.config.crawlIntervalMs * 5,
    });

    args.scheduler.register(
        createCrawlTask({
            writer: args.writer,
            store: args.store.crawl,
            gate: listedKeyGate,
            fetchCrawl: args.crawlFetcher.fetchCrawl,
            seeds: args.config.crawlSeeds,
            intervalMs: args.config.crawlIntervalMs,
            concurrency: args.config.crawlConcurrency,
            ledgerRangeThreshold: args.config.crawlLedgerRangeThreshold,
            expectedNetworkId: args.config.expectedNetworkId,
            logger: args.logger,
            onSuccessfulCrawl: (data) => {
                args.streamCandidates.applyCrawlSnapshot(data.streamCandidates);
            },
        }),
    );
}

function registerLedgerStateTasks(args: {
    readonly config: Config;
    readonly logger: Logger;
    readonly now: Now;
    readonly scheduler: TaskRegistrar;
    readonly store: ObserverStore;
    readonly writer: Writer;
    readonly signingKeys: SigningKeyResolverCache;
    readonly agreedLedger: ReturnType<typeof createAgreedLedgerState>;
}): void {
    args.scheduler.register(
        createUnlTask({
            publishers: args.config.unlPublishers,
            intervalMs: args.config.unlRefreshIntervalMs,
            timeoutMs: args.config.unlFetchTimeoutMs,
            concurrency: args.config.unlFetchConcurrency,
            writer: args.writer,
            store: args.store.publisherUnl,
            signingKeys: args.signingKeys,
            logger: args.logger,
            now: args.now,
        }),
    );

    args.scheduler.register(
        createNegativeUnlTask({
            rpcUrls: args.config.manifestRpcUrls,
            checkIntervalMs: args.config.negativeUnlCheckIntervalMs,
            graceMs: args.config.negativeUnlRefreshGraceMs,
            timeoutMs: args.config.ledgerStateRpcTimeoutMs,
            writer: args.writer,
            store: args.store.negativeUnl,
            agreedLedger: args.agreedLedger,
            logger: args.logger,
            now: args.now,
        }),
    );

    args.scheduler.register(
        createAmendmentRefreshTask({
            rpcUrls: args.config.manifestRpcUrls,
            intervalMs: args.config.amendmentRefreshIntervalMs,
            timeoutMs: args.config.ledgerStateRpcTimeoutMs,
            writer: args.writer,
            store: args.store.amendments,
            logger: args.logger,
            now: args.now,
        }),
    );
}

function registerMaintenanceTasks(args: {
    readonly config: Config;
    readonly logger: Logger;
    readonly now: Now;
    readonly scheduler: TaskRegistrar;
    readonly store: ObserverStore;
    readonly writer: Writer;
    readonly ledgerBackfill: ReturnType<typeof createLedgerBackfillService>;
    readonly streamHealth: ReturnType<typeof createStreamHealth>;
}): void {
    args.scheduler.register(
        createValidationCompactionTask({
            store: args.store.compaction,
            ledgerBackfill: args.ledgerBackfill,
            intervalMs: args.config.compactionIntervalMs,
            hotWindowLedgers: args.config.validationHotWindowLedgers,
            configuredPublisherMasterKeys: args.config.unlPublishers.map((publisher) => publisher.publisherPublicKey),
        }),
    );

    args.scheduler.register(
        createProbeCompactionTask({
            store: args.store.compaction,
            intervalMs: args.config.compactionIntervalMs,
            hotWindowMs: args.config.probeHotWindowMs,
        }),
    );

    // Row-level time retention runs on its own daily cadence, separate from compaction: it trims aged flat-table
    // rows, while compaction evicts whole partitions from the raw sample tables.
    args.scheduler.register(
        createRetentionTask({
            store: args.store.retention,
            intervalMs: args.config.retentionIntervalMs,
            days: {
                retention: args.config.retentionDays,
                nodePeerListing: args.config.nodePeerListingRetentionDays,
                hourly: args.config.rollupHourlyRetentionDays,
                daily: args.config.rollupDailyRetentionDays,
            },
        }),
    );

    args.scheduler.register(
        createStreamHealthTask({
            writer: args.writer,
            health: args.streamHealth,
            version: args.config.version,
            intervalMs: args.config.streamHealthIntervalMs,
        }),
    );

    const geoLookup = createIpqueryGeoLookup({ timeoutMs: args.config.geoLookupTimeoutMs });
    args.scheduler.register(
        createGeoTask({
            intervalMs: args.config.geoRefreshIntervalMs,
            stalenessDays: args.config.geoStalenessDays,
            recencyMs: args.config.geoTargetRecencyMs,
            concurrency: args.config.geoConcurrency,
            geoLookup,
            store: args.store.geo,
            writer: args.writer,
            logger: args.logger,
            now: args.now,
        }),
    );
}

/** Assemble the production task set and shutdown-sensitive component sequence without starting the process. */
export function createObserverComposition(options: ObserverCompositionOptions): ObserverComposition {
    const { config, logger, now, uptimeSeconds } = options;
    const { store, storeComponent, ledgerBackfill, writer } = createPersistenceRuntime(config, logger, now);
    const {
        signingKeys,
        signingKeySeed,
        manifestBackfill,
        crawlFetcher,
        crawlComponent,
        streamCandidates,
        streamHealth,
        agreedLedger,
        streamSupervisor,
    } = createStreamRuntime({ config, logger, now, store, writer });
    const { probeKeypair, probeSupervisor } = createProbeRuntime({ config, logger, now, store, writer });

    const scheduler = new Scheduler({ logger });
    const scheduledTaskNames: string[] = [];
    const taskRegistrar: TaskRegistrar = {
        register: (task: ScheduledTask): void => {
            scheduledTaskNames.push(task.name);
            scheduler.register(task);
        },
    };
    registerHeartbeatAndCrawlTasks({
        config,
        logger,
        now,
        uptimeSeconds,
        scheduler: taskRegistrar,
        store,
        writer,
        probeKeypair,
        crawlFetcher,
        streamCandidates,
    });
    registerLedgerStateTasks({
        config,
        logger,
        now,
        scheduler: taskRegistrar,
        store,
        writer,
        signingKeys,
        agreedLedger,
    });
    registerMaintenanceTasks({
        config,
        logger,
        now,
        scheduler: taskRegistrar,
        store,
        writer,
        ledgerBackfill,
        streamHealth,
    });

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

    // Components start in this order and stop in reverse. The store closes last, after the writer drains.
    // The signing-key cache is seeded before stream subscription, and the scheduler stops before direct
    // UNL writes or probe samples can race shutdown.
    const components: readonly Component[] = [
        storeComponent,
        writer,
        crawlComponent,
        manifestBackfill,
        signingKeySeed,
        streamSupervisor,
        probeSupervisor,
        scheduler,
        health,
    ];
    const app = new Application({
        logger,
        startupCleanup: {
            graceMs: config.shutdownGraceMs,
            watchdogMs: config.shutdownWatchdogMs,
        },
        components,
    });

    return {
        app,
        scheduledTaskNames: [...scheduledTaskNames],
        componentNames: components.map((component) => component.name),
    };
}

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
    const { app } = createObserverComposition({ config, logger, now, uptimeSeconds });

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

const entryPoint = process.argv[1];
if (entryPoint !== undefined && import.meta.url === pathToFileURL(entryPoint).href) {
    const bootstrapLogger = createLogger({ level: 'error', name: 'observer' });
    main().catch((error: unknown) => {
        bootstrapLogger.error(
            { module: 'main', data: { errorTag: safeErrorTag(error) } },
            'fatal: observer failed to start',
        );
        process.exit(1);
    });
}
