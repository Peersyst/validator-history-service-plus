import { describe, it, expect, jest, afterEach } from '@jest/globals';
import {
    Application,
    ApplicationStopError,
    installSignalHandlers,
    type Component,
    type ShutdownContext,
} from '../../src/runtime/lifecycle.ts';
import type { ErrorLogFields, Logger } from '../../src/runtime/logger.ts';
import { silentLogger } from '../support/logger.ts';

function recordingComponent(name: string, log: string[]): Component {
    return {
        name,
        start: async () => {
            log.push(`start:${name}`);
        },
        stop: async () => {
            log.push(`stop:${name}`);
        },
    };
}

function recordingLogger(): { readonly logger: Logger; readonly errors: readonly ErrorLogFields[] } {
    const errors: ErrorLogFields[] = [];
    return {
        errors,
        logger: {
            debug() {},
            info() {},
            warn(fields) {
                errors.push(fields);
            },
            error(fields) {
                errors.push(fields);
            },
        },
    };
}

describe('lifecycle', () => {
    it('starts in order and stops in reverse', async () => {
        const log: string[] = [];
        const app = new Application({
            logger: silentLogger,
            components: [recordingComponent('a', log), recordingComponent('b', log)],
        });
        await app.start();
        await app.stop();
        expect(log).toEqual(['start:a', 'start:b', 'stop:b', 'stop:a']);
    });

    it('owns a snapshot of the component sequence', async () => {
        const log: string[] = [];
        const components = [recordingComponent('a', log)];
        const app = new Application({ logger: silentLogger, components });

        components.push(recordingComponent('b', log));
        await app.start();
        await app.stop();

        expect(log).toEqual(['start:a', 'stop:a']);
    });

    it('start failure stops already-started components and rethrows the original error', async () => {
        const log: string[] = [];
        const startupError = new Error('b start failed');
        const failingStart: Component = {
            name: 'b',
            start: async () => {
                throw startupError;
            },
            stop: async () => {},
        };
        const app = new Application({
            logger: silentLogger,
            components: [recordingComponent('a', log), failingStart],
        });
        await expect(app.start()).rejects.toBe(startupError);
        expect(log).toEqual(['start:a', 'stop:a']);
    });

    it('tries every cleanup after a stop failure and still rethrows the original startup error', async () => {
        const log: string[] = [];
        const startupError = new Error('startup failed');
        const failingStop: Component = {
            name: 'b',
            start: async () => {
                log.push('start:b');
            },
            stop: async () => {
                log.push('stop:b');
                throw { _tag: 'WriterDrainFailed', unsafe: 'must not be logged' };
            },
        };
        const failingStart: Component = {
            name: 'c',
            start: async () => {
                throw startupError;
            },
            stop: async () => {},
        };
        const logs = recordingLogger();
        const app = new Application({
            logger: logs.logger,
            components: [recordingComponent('a', log), failingStop, failingStart],
        });

        await expect(app.start()).rejects.toBe(startupError);

        expect(log).toEqual(['start:a', 'start:b', 'stop:b', 'stop:a']);
        expect(logs.errors.every((fields) => fields.err === undefined)).toBe(true);
        expect(logs.errors).toContainEqual(
            expect.objectContaining({ data: expect.objectContaining({ errorTag: 'WriterDrainFailed' }) }),
        );
    });

    it('stop isolates a throwing component, stops the rest, and rejects with safe failure context', async () => {
        // The central shutdown ordering rule: the store, registered first, must close last even when
        // another component throws in stop. The application records that failure after stopping the rest.
        const log: string[] = [];
        const throwingStop = (name: string): Component => ({
            name,
            start: async () => {
                log.push(`start:${name}`);
            },
            stop: async () => {
                throw new Error(`${name} stop failed`);
            },
        });
        const app = new Application({
            logger: silentLogger,
            components: [recordingComponent('a', log), throwingStop('b'), recordingComponent('c', log)],
        });
        await app.start();
        await expect(app.stop()).rejects.toEqual(
            expect.objectContaining({
                _tag: 'ApplicationStopFailed',
                failures: [{ component: 'b', errorTag: 'Error' }],
            }),
        );
        // Reverse-order stop: c stops, b throws (no log), a still stops. a and c both ran.
        expect(log).toEqual(['start:a', 'start:b', 'start:c', 'stop:c', 'stop:a']);
    });

    it('a component that returns only on the shutdown deadline still lets earlier-registered components stop', async () => {
        // The end-to-end guarantee behind bounded component stops: a component that parks until the
        // shared signal aborts must not strand the components that stop after it. 'a' stands in for the
        // writer, registered first so it drains last in reverse order.
        const log: string[] = [];
        const deadlineBound: Component = {
            name: 'b',
            start: async () => {
                log.push('start:b');
            },
            stop: async ({ signal }) => {
                log.push('stop:b:begin');
                if (!signal.aborted) {
                    await new Promise<void>((resolve) =>
                        signal.addEventListener('abort', () => resolve(), { once: true }),
                    );
                }
                log.push('stop:b:end');
            },
        };
        const app = new Application({
            logger: silentLogger,
            components: [recordingComponent('a', log), deadlineBound],
        });
        await app.start();

        const controller = new AbortController();
        const stopPromise = app.stop({ signal: controller.signal });
        await Promise.resolve();
        // 'b' is parked on the deadline. The earlier-registered writer-like 'a' has not stopped yet.
        expect(log).toEqual(['start:a', 'start:b', 'stop:b:begin']);

        controller.abort();
        await stopPromise;
        expect(log).toEqual(['start:a', 'start:b', 'stop:b:begin', 'stop:b:end', 'stop:a']);
    });

    it('uses the typed aggregate error for failed component shutdowns', () => {
        const error = new ApplicationStopError([{ component: 'writer', errorTag: 'WriterDrainFailed' }]);

        expect(error).toBeInstanceOf(Error);
        expect(error.message).toBe('Application shutdown failed for 1 component: writer');
    });

    it('stop is idempotent', async () => {
        const log: string[] = [];
        const app = new Application({
            logger: silentLogger,
            components: [recordingComponent('a', log)],
        });
        await app.start();
        await app.stop();
        await app.stop();
        expect(log).toEqual(['start:a', 'stop:a']);
    });

    it('shares one stop promise and one caller-owned signal between concurrent callers', async () => {
        const firstController = new AbortController();
        let seenSignal: AbortSignal | undefined;
        let release: () => void = () => undefined;
        const gate = new Promise<void>((resolve) => {
            release = resolve;
        });
        const component: Component = {
            name: 'gated',
            start: async () => {},
            stop: async ({ signal }) => {
                seenSignal = signal;
                await gate;
            },
        };
        const app = new Application({ logger: silentLogger, components: [component] });
        await app.start();

        const first = app.stop({ signal: firstController.signal });
        const second = app.stop({ signal: new AbortController().signal });

        expect(second).toBe(first);
        expect(seenSignal).toBe(firstController.signal);
        release();
        await first;
    });
});

describe('startup failure cleanup deadlines', () => {
    afterEach(() => {
        jest.useRealTimers();
    });

    function failingStart(error: unknown): Component {
        return {
            name: 'failing-start',
            start: async () => {
                throw error;
            },
            stop: async () => {},
        };
    }

    it('uses the default 43s grace to abort cleanup and preserves the startup error', async () => {
        jest.useFakeTimers();
        const startupError = new Error('startup failed');
        let cleanupSignal: AbortSignal | undefined;
        const waitsForAbort: Component = {
            name: 'waits-for-abort',
            start: async () => {},
            stop: ({ signal }) => {
                cleanupSignal = signal;
                return new Promise<void>((resolve) =>
                    signal.addEventListener('abort', () => resolve(), { once: true }),
                );
            },
        };
        const app = new Application({ logger: silentLogger, components: [waitsForAbort, failingStart(startupError)] });

        const started = expect(app.start()).rejects.toBe(startupError);
        await jest.advanceTimersByTimeAsync(42_999);
        expect(cleanupSignal?.aborted).toBe(false);
        await jest.advanceTimersByTimeAsync(1);

        expect(cleanupSignal?.aborted).toBe(true);
        expect(cleanupSignal?.reason).toEqual(expect.objectContaining({ _tag: 'StartupCleanupDeadlineExceeded' }));
        await started;
    });

    it('stops waiting at the watchdog when a component ignores cancellation', async () => {
        jest.useFakeTimers();
        const startupError = new Error('startup failed');
        let cleanupSignal: AbortSignal | undefined;
        const stuck: Component = {
            name: 'stuck',
            start: async () => {},
            stop: ({ signal }) => {
                cleanupSignal = signal;
                return new Promise<void>(() => undefined);
            },
        };
        const app = new Application({
            logger: silentLogger,
            components: [stuck, failingStart(startupError)],
            startupCleanup: { graceMs: 43, watchdogMs: 45 },
        });

        const started = expect(app.start()).rejects.toBe(startupError);
        await jest.advanceTimersByTimeAsync(43);
        expect(cleanupSignal?.aborted).toBe(true);
        await jest.advanceTimersByTimeAsync(1);
        await Promise.resolve();
        await jest.advanceTimersByTimeAsync(1);

        await started;
    });

    it('observes a cleanup rejection that arrives after the watchdog without logging the thrown value', async () => {
        jest.useFakeTimers();
        const startupError = new Error('startup failed');
        const logs = recordingLogger();
        const rejectsLate: Component = {
            name: 'rejects-late',
            start: async () => {},
            stop: () =>
                new Promise<void>((_resolve, reject) => {
                    setTimeout(() => reject({ _tag: 'LateStopFailed', unsafe: 'must not be logged' }), 46);
                }),
        };
        const app = new Application({
            logger: logs.logger,
            components: [rejectsLate, failingStart(startupError)],
            startupCleanup: { graceMs: 43, watchdogMs: 45 },
        });

        const started = expect(app.start()).rejects.toBe(startupError);
        await jest.advanceTimersByTimeAsync(45);
        await started;
        await jest.advanceTimersByTimeAsync(1);

        expect(logs.errors.every((fields) => fields.err === undefined)).toBe(true);
        expect(logs.errors).toContainEqual(
            expect.objectContaining({ data: expect.objectContaining({ errorTag: 'LateStopFailed' }) }),
        );
    });
});

describe('installSignalHandlers', () => {
    const flush = (): Promise<void> => new Promise<void>((resolve) => setImmediate(resolve));

    // Capture the registered signal handlers without attaching real process listeners, and stub
    // process.exit so the handler's exit paths are observable instead of tearing down the runner.
    function harness() {
        const handlers = new Map<string, (signal: NodeJS.Signals) => void>();
        const exitCodes: (number | undefined)[] = [];
        const onSpy = jest.spyOn(process, 'on').mockImplementation((event: string | symbol, handler: unknown) => {
            handlers.set(String(event), handler as (signal: NodeJS.Signals) => void);
            return process;
        });
        const exitSpy = jest.spyOn(process, 'exit').mockImplementation(((code?: number): never => {
            exitCodes.push(code);
            return undefined as never;
        }) as typeof process.exit);
        return {
            handlers,
            exitCodes,
            restore: () => {
                onSpy.mockRestore();
                exitSpy.mockRestore();
            },
        };
    }

    afterEach(() => {
        jest.useRealTimers();
    });

    function fakeApp(stop: (ctx?: ShutdownContext) => Promise<void>): Application {
        return { stop } as unknown as Application;
    }

    it('stops the application then exits zero on a single signal', async () => {
        const h = harness();
        try {
            let stopped = false;
            installSignalHandlers(
                fakeApp(async () => {
                    stopped = true;
                }),
                silentLogger,
            );
            h.handlers.get('SIGTERM')?.('SIGTERM');
            await flush();
            expect(stopped).toBe(true);
            expect(h.exitCodes).toEqual([0]);
        } finally {
            h.restore();
        }
    });

    it('forces exit 1 on a second signal while the first shutdown is still in flight', () => {
        const h = harness();
        try {
            // The shutdown never resolves, so shuttingDown stays true when the second signal arrives.
            installSignalHandlers(
                fakeApp(() => new Promise<void>(() => undefined)),
                silentLogger,
            );
            h.handlers.get('SIGTERM')?.('SIGTERM');
            expect(h.exitCodes).toEqual([]); // first shutdown pending, no exit yet
            h.handlers.get('SIGINT')?.('SIGINT');
            expect(h.exitCodes).toEqual([1]); // second signal forces exit
        } finally {
            h.restore();
        }
    });

    it('forces exit 1 when a stuck shutdown exceeds the timeout budget', () => {
        jest.useFakeTimers();
        const h = harness();
        try {
            installSignalHandlers(
                fakeApp(() => new Promise<void>(() => undefined)),
                silentLogger,
                { shutdownGraceMs: 9_000, shutdownWatchdogMs: 10_000 },
            );
            h.handlers.get('SIGTERM')?.('SIGTERM');
            expect(h.exitCodes).toEqual([]);
            jest.advanceTimersByTime(10_000);
            expect(h.exitCodes).toEqual([1]); // the watchdog timer fired and forced exit
        } finally {
            h.restore();
        }
    });

    it('aborts cooperatively at 43 seconds and keeps a 45 second watchdog for stuck components', () => {
        jest.useFakeTimers();
        const h = harness();
        let signal: AbortSignal | undefined;
        try {
            installSignalHandlers(
                fakeApp((ctx) => {
                    signal = ctx?.signal;
                    return new Promise<void>(() => undefined);
                }),
                silentLogger,
                { shutdownGraceMs: 43_000, shutdownWatchdogMs: 45_000 },
            );
            h.handlers.get('SIGTERM')?.('SIGTERM');

            jest.advanceTimersByTime(42_999);
            expect(signal?.aborted).toBe(false);
            expect(h.exitCodes).toEqual([]);
            jest.advanceTimersByTime(1);
            expect(signal?.aborted).toBe(true);
            expect(h.exitCodes).toEqual([]);
            jest.advanceTimersByTime(1_999);
            expect(h.exitCodes).toEqual([]);
            jest.advanceTimersByTime(1);
            expect(h.exitCodes).toEqual([1]);
        } finally {
            h.restore();
        }
    });

    it('exits 1 when cancellation lets shutdown finish after the cooperative deadline', async () => {
        jest.useFakeTimers();
        const h = harness();
        try {
            installSignalHandlers(
                fakeApp(
                    (ctx) =>
                        new Promise<void>((resolve) => {
                            ctx?.signal.addEventListener('abort', () => resolve(), { once: true });
                        }),
                ),
                silentLogger,
            );
            h.handlers.get('SIGTERM')?.('SIGTERM');

            jest.advanceTimersByTime(43_000);
            await Promise.resolve();

            expect(h.exitCodes).toEqual([1]);
        } finally {
            h.restore();
        }
    });

    it('exits 1 when the shutdown rejects', async () => {
        const h = harness();
        try {
            installSignalHandlers(
                fakeApp(async () => {
                    throw new Error('stop failed');
                }),
                silentLogger,
            );
            h.handlers.get('SIGTERM')?.('SIGTERM');
            await flush();
            expect(h.exitCodes).toEqual([1]);
        } finally {
            h.restore();
        }
    });
});
