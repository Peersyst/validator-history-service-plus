import { loadConfig } from './runtime/config.ts';
import { HealthServer, type HealthInfo } from './runtime/health-server.ts';
import { Application, installSignalHandlers } from './runtime/lifecycle.ts';
import { createLogger } from './runtime/logger.ts';
import { Scheduler } from './runtime/scheduler.ts';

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

    const scheduler = new Scheduler({ logger });
    scheduler.register({
        name: 'heartbeat',
        intervalMs: config.heartbeatIntervalMs,
        runOnStart: true,
        run: () => {
            logger.info({ uptimeSeconds: uptimeSeconds() }, 'heartbeat');
        },
    });

    const info = (): HealthInfo => ({
        status: 'ok',
        uptimeSeconds: uptimeSeconds(),
        version: config.version,
        network: config.network,
    });
    const health = new HealthServer({ logger, port: config.healthPort, info });

    const app = new Application({ logger, components: [scheduler, health] });

    try {
        await app.start();
    } catch (error) {
        logger.error({ err: error }, 'fatal: failed to start');
        process.exit(1);
    }

    installSignalHandlers(app, logger);
}

void main();
