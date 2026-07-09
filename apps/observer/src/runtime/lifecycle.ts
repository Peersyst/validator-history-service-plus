import type { Logger } from './logger.ts';

/** Caller-owned cancellation budget shared by every component during shutdown. */
export interface ShutdownContext {
    readonly signal: AbortSignal;
}

/** A lifecycle participant the {@link Application} starts and stops in order. */
export interface Component {
    readonly name: string;
    start(): Promise<void>;
    stop(ctx: ShutdownContext): Promise<void>;
}

/** Safe summary of one component failure collected during application shutdown. */
export interface ComponentStopFailure {
    readonly component: string;
    readonly errorTag: string;
}

/** Aggregate failure returned after every started component has had a chance to stop. */
export class ApplicationStopError extends Error {
    readonly _tag = 'ApplicationStopFailed' as const;
    readonly failures: readonly ComponentStopFailure[];

    constructor(failures: readonly ComponentStopFailure[]) {
        const componentNames = failures.map((failure) => failure.component).join(', ');
        super(
            `Application shutdown failed for ${failures.length} component${failures.length === 1 ? '' : 's'}: ${componentNames}`,
        );
        this.name = 'ApplicationStopError';
        this.failures = failures;
    }
}

/** Time budget for cleaning up components after application startup fails. */
export interface StartupCleanupPolicy {
    readonly graceMs?: number;
    readonly watchdogMs?: number;
}

/** Dependencies and startup-cleanup policy for {@link Application}. */
export interface ApplicationOptions {
    readonly logger: Logger;
    readonly components: Component[];
    readonly startupCleanup?: StartupCleanupPolicy;
}

type StartupCleanupOutcome = 'completed' | 'failed' | 'watchdog-expired';

/**
 * Orchestrates component lifecycle: starts components in registration order and, on any failure or
 * shutdown, stops the already-started ones in reverse. `stop` is idempotent.
 */
export class Application {
    private readonly logger: Logger;
    private readonly components: Component[];
    private readonly startupCleanupGraceMs: number;
    private readonly startupCleanupWatchdogMs: number;
    private started: Component[] = [];
    private stopPromise: Promise<void> | undefined;

    constructor(deps: ApplicationOptions) {
        this.logger = deps.logger;
        this.components = deps.components;
        this.startupCleanupGraceMs = deps.startupCleanup?.graceMs ?? 43_000;
        this.startupCleanupWatchdogMs = deps.startupCleanup?.watchdogMs ?? 45_000;
        if (this.startupCleanupWatchdogMs <= this.startupCleanupGraceMs) {
            throw new Error('startup cleanup watchdogMs must be greater than graceMs');
        }
    }

    /** Start components in registration order, cleaning up boundedly if any start fails. */
    async start(): Promise<void> {
        for (const component of this.components) {
            try {
                this.logger.info({ module: 'application', data: { component: component.name } }, 'starting component');
                await component.start();
                this.logger.info({ module: 'application', data: { component: component.name } }, 'component started');
                this.started.push(component);
            } catch (error: unknown) {
                this.logger.error(
                    {
                        module: 'application',
                        data: { component: component.name, errorTag: safeErrorTag(error) },
                    },
                    'component failed to start',
                );
                await this.cleanupAfterStartFailure();
                throw error;
            }
        }
    }

    /** Stop started components once, sharing the same result between concurrent callers. */
    stop(ctx?: ShutdownContext): Promise<void> {
        if (this.stopPromise !== undefined) {
            return this.stopPromise;
        }
        const shutdownContext = ctx ?? { signal: new AbortController().signal };
        this.stopPromise = this.stopStartedComponents(shutdownContext);
        return this.stopPromise;
    }

    private async cleanupAfterStartFailure(): Promise<void> {
        const controller = new AbortController();
        const graceTimer = setTimeout(() => {
            const error = new StartupCleanupDeadlineError(this.startupCleanupGraceMs);
            this.logger.warn(
                {
                    module: 'application',
                    data: {
                        phase: 'startup_cleanup',
                        graceMs: this.startupCleanupGraceMs,
                        errorTag: error._tag,
                    },
                },
                'startup cleanup grace elapsed, cancelling component work',
            );
            controller.abort(error);
        }, this.startupCleanupGraceMs);
        graceTimer.unref();

        let watchdogTimer: ReturnType<typeof setTimeout> | undefined;
        const watchdogOutcome = new Promise<StartupCleanupOutcome>((resolve) => {
            watchdogTimer = setTimeout(() => {
                this.logger.error(
                    {
                        module: 'application',
                        data: {
                            phase: 'startup_cleanup',
                            graceMs: this.startupCleanupGraceMs,
                            watchdogMs: this.startupCleanupWatchdogMs,
                            errorTag: 'StartupCleanupWatchdogExpired',
                        },
                    },
                    'startup cleanup watchdog expired',
                );
                resolve('watchdog-expired');
            }, this.startupCleanupWatchdogMs);
            watchdogTimer.unref();
        });
        const cleanupOutcome = this.stop({ signal: controller.signal }).then(
            (): StartupCleanupOutcome => 'completed',
            (error: unknown): StartupCleanupOutcome => {
                this.logger.error(
                    {
                        module: 'application',
                        data: { phase: 'startup_cleanup', errorTag: safeErrorTag(error) },
                    },
                    'component cleanup failed after application start failure',
                );
                return 'failed';
            },
        );

        await Promise.race([cleanupOutcome, watchdogOutcome]);
        clearTimeout(graceTimer);
        if (watchdogTimer !== undefined) {
            clearTimeout(watchdogTimer);
        }
    }

    private async stopStartedComponents(ctx: ShutdownContext): Promise<void> {
        const failures: ComponentStopFailure[] = [];
        const started = [...this.started].reverse();
        this.started = [];
        for (const component of started) {
            try {
                this.logger.info({ module: 'application', data: { component: component.name } }, 'stopping component');
                await component.stop(ctx);
                this.logger.info({ module: 'application', data: { component: component.name } }, 'component stopped');
            } catch (error: unknown) {
                const errorTag = safeErrorTag(error);
                failures.push({ component: component.name, errorTag });
                this.logger.error(
                    { module: 'application', data: { component: component.name, errorTag } },
                    'component failed to stop',
                );
            }
        }
        if (failures.length > 0) {
            throw new ApplicationStopError(failures);
        }
    }
}

class StartupCleanupDeadlineError extends Error {
    readonly _tag = 'StartupCleanupDeadlineExceeded' as const;

    constructor(readonly graceMs: number) {
        super('Startup cleanup cooperative deadline exceeded');
        this.name = 'StartupCleanupDeadlineError';
    }
}

function safeErrorTag(error: unknown): string {
    if (typeof error === 'object' && error !== null && '_tag' in error) {
        const tag = error._tag;
        if (typeof tag === 'string' && isSafeErrorTag(tag)) {
            return tag;
        }
    }
    if (error instanceof Error && isSafeErrorTag(error.name)) {
        return error.name;
    }
    return 'UnknownError';
}

function isSafeErrorTag(value: string): boolean {
    return /^[A-Za-z][A-Za-z0-9_-]{0,63}$/.test(value);
}

/** Timing policy for process signal shutdown. */
export interface ShutdownSignalHandlerOptions {
    readonly shutdownGraceMs?: number;
    readonly shutdownWatchdogMs?: number;
}

class ShutdownDeadlineError extends Error {
    readonly _tag = 'ShutdownDeadlineExceeded' as const;

    constructor(readonly shutdownGraceMs: number) {
        super('Cooperative shutdown deadline exceeded');
        this.name = 'ShutdownDeadlineError';
    }
}

/**
 * Wire SIGTERM/SIGINT to one graceful {@link Application.stop}. Cancellation begins after the 43s
 * cooperative grace period, while a separate 45s watchdog handles components that ignore it.
 */
export function installSignalHandlers(app: Application, logger: Logger, opts?: ShutdownSignalHandlerOptions): void {
    const shutdownGraceMs = opts?.shutdownGraceMs ?? 43_000;
    const shutdownWatchdogMs = opts?.shutdownWatchdogMs ?? 45_000;
    if (shutdownWatchdogMs <= shutdownGraceMs) {
        throw new Error('shutdownWatchdogMs must be greater than shutdownGraceMs');
    }
    let shuttingDown = false;

    const onSignal = (signal: NodeJS.Signals): void => {
        if (shuttingDown) {
            logger.warn({ module: 'application', data: { signal } }, 'second signal received, forcing exit');
            process.exit(1);
        }
        shuttingDown = true;
        logger.info({ module: 'application', data: { signal } }, 'shutdown signal received');

        const shutdownController = new AbortController();
        let graceExpired = false;
        const graceTimer = setTimeout(() => {
            graceExpired = true;
            const error = new ShutdownDeadlineError(shutdownGraceMs);
            logger.warn(
                { module: 'application', data: { shutdownGraceMs, errorTag: error._tag } },
                'shutdown grace elapsed, cancelling component work',
            );
            shutdownController.abort(error);
        }, shutdownGraceMs);
        graceTimer.unref();

        const watchdogTimer = setTimeout(() => {
            logger.error(
                {
                    module: 'application',
                    data: { shutdownGraceMs, shutdownWatchdogMs, errorTag: 'ShutdownWatchdogExpired' },
                },
                'shutdown watchdog expired, forcing exit',
            );
            process.exit(1);
        }, shutdownWatchdogMs);
        watchdogTimer.unref();

        const clearTimers = (): void => {
            clearTimeout(graceTimer);
            clearTimeout(watchdogTimer);
        };

        app.stop({ signal: shutdownController.signal }).then(
            () => {
                clearTimers();
                if (graceExpired) {
                    logger.error(
                        { module: 'application', data: { shutdownGraceMs, errorTag: 'ShutdownDeadlineExceeded' } },
                        'shutdown completed after the cooperative deadline',
                    );
                    process.exit(1);
                    return;
                }
                process.exit(0);
            },
            (error: unknown) => {
                clearTimers();
                logger.error({ module: 'application', err: error }, 'error during shutdown');
                process.exit(1);
            },
        );
    };

    process.on('SIGTERM', onSignal);
    process.on('SIGINT', onSignal);
}
