import type { Component } from './lifecycle.ts';
import type { Logger } from './logger.ts';

export interface TaskContext {
    readonly task: string;
    readonly signal: AbortSignal;
    readonly logger: Logger;
}

export interface ScheduledTask {
    name: string;
    intervalMs: number;
    run: (ctx: TaskContext) => void | Promise<void>;
    runOnStart?: boolean;
}

interface TaskState {
    task: ScheduledTask;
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
        this.tasks.push({ task });
    }

    async start(): Promise<void> {
        this.running = true;
        for (const state of this.tasks) {
            if (state.task.runOnStart) {
                this.trigger(state);
            }
            state.timer = setInterval(() => this.trigger(state), state.task.intervalMs);
        }
    }

    async stop(): Promise<void> {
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
        await Promise.all(this.tasks.map((state) => state.inFlight ?? Promise.resolve()));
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
        const run = (async () => {
            try {
                await state.task.run({
                    task: state.task.name,
                    signal: abortController.signal,
                    logger: this.logger,
                });
            } catch (error) {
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
            } finally {
                if (state.abortController === abortController) {
                    state.abortController = undefined;
                }
                state.inFlight = undefined;
            }
        })();
        state.inFlight = run;
    }
}
