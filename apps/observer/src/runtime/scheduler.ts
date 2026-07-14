import type { Component, ShutdownContext } from './lifecycle.ts';
import type { Logger } from './logger.ts';
import { awaitOwnedWorkWithinShutdown, PRODUCER_SHUTDOWN_SETTLE_CAP_MS } from './shutdown.ts';

export interface TaskContext {
    readonly task: string;
    readonly signal: AbortSignal;
    readonly logger: Logger;
}

export interface ScheduledTask {
    readonly name: string;
    readonly intervalMs: number;
    readonly run: (ctx: TaskContext) => void | Promise<void>;
    readonly runOnStart?: boolean;
}

interface RegisteredTask {
    readonly name: string;
    readonly intervalMs: number;
    readonly run: ScheduledTask['run'];
    readonly runOnStart: boolean | undefined;
}

interface TaskState {
    readonly task: RegisteredTask;
    timer?: NodeJS.Timeout | undefined;
    abortController?: AbortController | undefined;
    inFlight?: Promise<void> | undefined;
}

export class Scheduler implements Component {
    readonly name = 'scheduler';
    private readonly logger: Logger;
    private readonly tasks: TaskState[] = [];
    private running = false;

    constructor(deps: { readonly logger: Logger }) {
        this.logger = deps.logger;
    }

    register(task: ScheduledTask): void {
        // Registration is a wiring-time act. Timers are only created in start(), so a task
        // registered afterward would never tick. Fail fast rather than run silently dead.
        if (this.running) {
            throw new Error(`scheduler task '${task.name}' registered after start`);
        }
        this.tasks.push({
            task: {
                name: task.name,
                intervalMs: task.intervalMs,
                run: task.run,
                runOnStart: task.runOnStart,
            },
        });
    }

    async start(): Promise<void> {
        // Symmetric twin of the register() guard: a second start() would overwrite each state.timer
        // without clearing the first interval, leaving orphan timers ticking forever. Fail fast.
        if (this.running) {
            throw new Error('scheduler started twice');
        }
        this.running = true;
        for (const state of this.tasks) {
            if (state.task.runOnStart) {
                this.trigger(state);
            }
            state.timer = setInterval(() => this.trigger(state), state.task.intervalMs);
        }
    }

    async stop(ctx?: ShutdownContext): Promise<void> {
        if (!this.running) {
            return;
        }
        this.running = false;
        for (const state of this.tasks) {
            if (state.timer) {
                clearInterval(state.timer);
                state.timer = undefined;
            }
            state.abortController?.abort();
        }
        // A task that ignores its abort signal must not block reverse-order teardown or the writer
        // drain that follows this component. Await the in-flight runs only up to a short local settling
        // cap so the shared grace period stays available for the writer drain and datastore close; a run
        // that settles afterward keeps its rejection observer so it cannot crash late.
        const inFlight = this.tasks
            .map((state) => state.inFlight)
            .filter((run): run is Promise<void> => run !== undefined);
        await awaitOwnedWorkWithinShutdown({
            tasks: inFlight,
            signal: ctx?.signal,
            settleCapMs: PRODUCER_SHUTDOWN_SETTLE_CAP_MS,
            logger: this.logger,
            module: 'scheduler',
            message: 'scheduled task rejected after shutdown deadline',
        });
    }

    private trigger(state: TaskState): void {
        if (state.inFlight) {
            this.logger.debug(
                { module: 'scheduler', data: { task: state.task.name } },
                'skipping tick, previous run still in flight',
            );
            return;
        }
        const abortController = new AbortController();
        state.abortController = abortController;
        const run = Promise.resolve()
            .then(() =>
                state.task.run({
                    task: state.task.name,
                    signal: abortController.signal,
                    logger: this.logger,
                }),
            )
            .catch((error: unknown) => {
                if (abortController.signal.aborted) {
                    this.logger.debug(
                        { module: 'scheduler', data: { task: state.task.name, errorTag: 'TaskCancelled' } },
                        'scheduled task cancelled',
                    );
                    return;
                }
                this.logger.error(
                    { module: 'scheduler', err: error, data: { task: state.task.name } },
                    'scheduled task failed',
                );
            })
            .finally(() => {
                if (state.abortController === abortController) {
                    state.abortController = undefined;
                }
                if (state.inFlight === run) {
                    state.inFlight = undefined;
                }
            });
        state.inFlight = run;
    }
}
