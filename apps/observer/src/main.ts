import { createPersistFactBatch, createPostgresStore } from '@vhs-plus/postgres';
import { createCrawlFetcher } from '@vhs-plus/xrpl';
import { createCrawlerTask } from './crawler/crawler-task.ts';
import { loadConfig } from './runtime/config.ts';
import { HealthServer, type HealthInfo } from './runtime/health-server.ts';
import { Application, installSignalHandlers, type Component } from './runtime/lifecycle.ts';
import { createLogger } from './runtime/logger.ts';
import { Scheduler } from './runtime/scheduler.ts';
import { Writer } from './writer/index.ts';

async function main(): Promise<void> {
    const config = loadConfig();
    const logger = createLogger({ level: config.logLevel, name: 'observer' });

    logger.info(
        {
            network: config.network,
            nodeEnv: config.nodeEnv,
            version: config.version,
        },
        'starting observer',
    );

    const startedAt = Date.now();
    const uptimeSeconds = (): number => Math.floor((Date.now() - startedAt) / 1000);

    const store = createPostgresStore(config.databaseUrl);
    // The pool closes after the writer drains: registered first so it stops last (reverse order).
    const datastore: Component = {
        name: 'postgres',
        start: () => store.ping(),
        stop: () => store.close(),
    };

    const writer = new Writer({
        persistFactBatch: createPersistFactBatch(store),
        logger,
        maxBufferedFacts: config.writerMaxBufferedFacts,
        batchSize: config.writerBatchSize,
        flushIntervalMs: config.writerFlushIntervalMs,
    });

    const scheduler = new Scheduler({ logger });
    scheduler.register({
        name: 'heartbeat',
        intervalMs: config.heartbeatIntervalMs,
        runOnStart: true,
        run: () => {
            logger.info({ uptimeSeconds: uptimeSeconds() }, 'heartbeat');
        },
    });

    scheduler.register(
        createCrawlerTask({
            writer,
            store,
            fetchCrawl: createCrawlFetcher({ timeoutMs: config.crawlTimeoutMs }),
            seeds: config.crawlSeeds,
            intervalMs: config.crawlIntervalMs,
            concurrency: config.crawlConcurrency,
            ledgerRangeThreshold: config.crawlLedgerRangeThreshold,
            logger,
        }),
    );

    const info = (): HealthInfo => ({
        status: 'ok',
        uptimeSeconds: uptimeSeconds(),
        version: config.version,
        network: config.network,
    });
    const health = new HealthServer({ logger, port: config.healthPort, info });

    const app = new Application({ logger, components: [datastore, writer, scheduler, health] });

    try {
        await app.start();
    } catch (error) {
        logger.error({ err: error }, 'fatal: failed to start');
        process.exit(1);
    }

    installSignalHandlers(app, logger);
}

main().catch((error) => {
    console.error('fatal: observer failed to start', error);
    process.exit(1);
});
