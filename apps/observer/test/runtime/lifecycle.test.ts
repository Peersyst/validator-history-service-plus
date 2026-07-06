import { describe, it, expect, jest, afterEach } from '@jest/globals';
import pino from 'pino';
import { Application, installSignalHandlers, type Component } from '../../src/runtime/lifecycle.ts';

const silentLogger = (): pino.Logger => pino({ level: 'silent' });

function recordingComponent(name: string, log: string[], opts?: { failStart?: boolean }): Component {
    return {
        name,
        start: async () => {
            if (opts?.failStart) {
                throw new Error(`${name} start failed`);
            }
            log.push(`start:${name}`);
        },
        stop: async () => {
            log.push(`stop:${name}`);
        },
    };
}

describe('lifecycle', () => {
    it('starts in order and stops in reverse', async () => {
        const log: string[] = [];
        const app = new Application({
            logger: silentLogger(),
            components: [recordingComponent('a', log), recordingComponent('b', log)],
        });
        await app.start();
        await app.stop();
        expect(log).toEqual(['start:a', 'start:b', 'stop:b', 'stop:a']);
    });

    it('start failure stops already-started components and rethrows', async () => {
        const log: string[] = [];
        const app = new Application({
            logger: silentLogger(),
            components: [recordingComponent('a', log), recordingComponent('b', log, { failStart: true })],
        });
        await expect(app.start()).rejects.toThrow(/b start failed/);
        expect(log).toEqual(['start:a', 'stop:a']);
    });

    it('stop isolates a throwing component and still stops the rest, resolving', async () => {
        // The central shutdown invariant: the store, registered first, must close last even when
        // another component throws in stop. stop swallows the error per-component and resolves.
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
            logger: silentLogger(),
            components: [recordingComponent('a', log), throwingStop('b'), recordingComponent('c', log)],
        });
        await app.start();
        await expect(app.stop()).resolves.toBeUndefined();
        // Reverse-order stop: c stops, b throws (no log), a still stops. a and c both ran.
        expect(log).toEqual(['start:a', 'start:b', 'start:c', 'stop:c', 'stop:a']);
    });

    it('stop is idempotent', async () => {
        const log: string[] = [];
        const app = new Application({
            logger: silentLogger(),
            components: [recordingComponent('a', log)],
        });
        await app.start();
        await app.stop();
        await app.stop();
        expect(log).toEqual(['start:a', 'stop:a']);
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
        const exitSpy = jest
            .spyOn(process, 'exit')
            .mockImplementation(((code?: number): never => {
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

    function fakeApp(stop: () => Promise<void>): Application {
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
                silentLogger(),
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
                silentLogger(),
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
                silentLogger(),
                { shutdownTimeoutMs: 10_000 },
            );
            h.handlers.get('SIGTERM')?.('SIGTERM');
            expect(h.exitCodes).toEqual([]);
            jest.advanceTimersByTime(10_000);
            expect(h.exitCodes).toEqual([1]); // the watchdog timer fired and forced exit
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
                silentLogger(),
            );
            h.handlers.get('SIGTERM')?.('SIGTERM');
            await flush();
            expect(h.exitCodes).toEqual([1]);
        } finally {
            h.restore();
        }
    });
});
