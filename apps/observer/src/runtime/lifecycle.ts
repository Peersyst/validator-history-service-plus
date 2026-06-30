import type { Logger } from './logger.ts';

/** A lifecycle participant the {@link Application} starts and stops in order. */
export interface Component {
    readonly name: string;
    start(): Promise<void>;
    stop(): Promise<void>;
}

/**
 * Orchestrates component lifecycle: starts components in registration order and, on any failure or
 * shutdown, stops the already-started ones in reverse. `stop` is idempotent.
 */
export class Application {
    private readonly logger: Logger;
    private readonly components: Component[];
    private started: Component[] = [];
    private stopped = false;

    constructor(deps: { readonly logger: Logger; readonly components: Component[] }) {
        this.logger = deps.logger;
        this.components = deps.components;
    }

    async start(): Promise<void> {
        for (const component of this.components) {
            try {
                this.logger.info({ module: 'application', data: { component: component.name } }, 'starting component');
                await component.start();
                this.logger.info({ module: 'application', data: { component: component.name } }, 'component started');
                this.started.push(component);
            } catch (error) {
                this.logger.error(
                    { module: 'application', err: error, data: { component: component.name } },
                    'component failed to start',
                );
                await this.stop();
                throw error;
            }
        }
    }

    async stop(): Promise<void> {
        if (this.stopped) {
            return;
        }
        this.stopped = true;
        for (const component of [...this.started].reverse()) {
            try {
                this.logger.info({ module: 'application', data: { component: component.name } }, 'stopping component');
                await component.stop();
                this.logger.info({ module: 'application', data: { component: component.name } }, 'component stopped');
            } catch (error) {
                this.logger.error(
                    { module: 'application', err: error, data: { component: component.name } },
                    'component failed to stop',
                );
            }
        }
        this.started = [];
    }
}

/**
 * Wire SIGTERM/SIGINT to a single graceful {@link Application.stop}, forcing exit if shutdown
 * exceeds `shutdownTimeoutMs` (default 10s) or a second signal arrives.
 */
export function installSignalHandlers(app: Application, logger: Logger, opts?: { shutdownTimeoutMs?: number }): void {
    const shutdownTimeoutMs = opts?.shutdownTimeoutMs ?? 10000;
    let shuttingDown = false;

    const onSignal = (signal: NodeJS.Signals): void => {
        if (shuttingDown) {
            logger.warn({ module: 'application', data: { signal } }, 'second signal received, forcing exit');
            process.exit(1);
        }
        shuttingDown = true;
        logger.info({ module: 'application', data: { signal } }, 'shutdown signal received');

        const timer = setTimeout(() => {
            logger.error(
                { module: 'application', err: new Error('Shutdown timed out'), data: { shutdownTimeoutMs } },
                'shutdown timed out, forcing exit',
            );
            process.exit(1);
        }, shutdownTimeoutMs);
        timer.unref();

        app.stop().then(
            () => {
                clearTimeout(timer);
                process.exit(0);
            },
            (error) => {
                clearTimeout(timer);
                logger.error({ module: 'application', err: error }, 'error during shutdown');
                process.exit(1);
            },
        );
    };

    process.on('SIGTERM', onSignal);
    process.on('SIGINT', onSignal);
}
