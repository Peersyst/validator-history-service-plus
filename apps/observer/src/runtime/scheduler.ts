import type { Component } from './lifecycle.ts';
import type { Logger } from './logger.ts';

export interface ScheduledTask {
    name: string;
    intervalMs: number;
    run: () => void | Promise<void>;
    runOnStart?: boolean;
}

interface TaskState {
    task: ScheduledTask;
    timer?: NodeJS.Timeout;
    inFlight?: Promise<void>;
}

export class Scheduler implements Component {
    readonly name = 'scheduler';
    private readonly logger: Logger;
    private readonly tasks: TaskState[] = [];
    private running = false;

    constructor(deps: { logger: Logger }) {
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
        }
        await Promise.all(this.tasks.map((state) => state.inFlight ?? Promise.resolve()));
    }

    private trigger(state: TaskState): void {
        if (state.inFlight) {
            this.logger.debug({ task: state.task.name }, 'skipping tick, previous run still in flight');
            return;
        }
        const run = (async () => {
            try {
                await state.task.run();
            } catch (error) {
                this.logger.error({ task: state.task.name, err: error }, 'scheduled task failed');
            } finally {
                state.inFlight = undefined;
            }
        })();
        state.inFlight = run;
    }
}
