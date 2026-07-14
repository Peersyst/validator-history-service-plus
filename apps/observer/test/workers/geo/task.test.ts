import { describe, expect, it } from '@jest/globals';
import { Result, nodePublicKeyToString, parseNodePublicKey, type NodePublicKey } from '@vhs-plus/domain';
import type { Fact } from '@vhs-plus/facts';
import type { FactWriter } from '../../../src/writer/writer.ts';
import type { GeoLookup, GeoLookupResult } from '../../../src/workers/geo/lookup.ts';
import { createGeoTask, type GeoTaskDeps } from '../../../src/workers/geo/task.ts';
import type { GeoStore, GeoStoreError } from '../../../src/workers/geo/store.ts';
import { silentLogger } from '../../support/logger.ts';

const now = (): Date => new Date('2026-07-09T12:00:00.000Z');

function nodeKey(fill: number): NodePublicKey {
    const bytes = new Uint8Array(33).fill(fill);
    bytes[0] = 0x02;
    const parsed = parseNodePublicKey(Buffer.from(bytes).toString('base64'));
    if (Result.isError(parsed)) {
        throw parsed.error;
    }
    return parsed.value;
}

function storeError(): GeoStoreError {
    return Object.assign(new Error('store fail'), { _tag: 'PostgresOperationFailed' as const });
}

interface StoreCalls {
    readonly loadArgs: { stalenessCutoff: Date; recencyCutoff: Date }[];
    readonly applied: Parameters<GeoStore['applyGeoLookupResult']>[0][];
}

function makeStore(opts: {
    targets?: readonly { nodePublicKey: NodePublicKey; ip: string }[];
    loadFails?: boolean;
    applyFails?: boolean;
    staleTarget?: boolean;
}): { store: GeoStore; calls: StoreCalls } {
    const calls: StoreCalls = { loadArgs: [], applied: [] };
    const store: GeoStore = {
        async loadGeoTargets(args) {
            calls.loadArgs.push(args);
            return opts.loadFails ? Result.err(storeError()) : Result.ok(opts.targets ?? []);
        },
        async applyGeoLookupResult(args) {
            calls.applied.push(args);
            if (opts.applyFails) return Result.err(storeError());
            return Result.ok({ kind: opts.staleTarget ? 'stale-target' : 'applied' });
        },
    };
    return { store, calls };
}

function makeWriter(): { writer: FactWriter; events: Fact[] } {
    const events: Fact[] = [];
    return { writer: { enqueue: (fact) => events.push(fact) }, events };
}

function scriptedLookup(script: (ip: string) => GeoLookupResult): { lookup: GeoLookup; ips: string[] } {
    const ips: string[] = [];
    return {
        lookup: {
            async lookup(ip) {
                ips.push(ip);
                return script(ip);
            },
        },
        ips,
    };
}

function baseDeps(over: Partial<GeoTaskDeps>): GeoTaskDeps {
    return {
        intervalMs: 60_000,
        stalenessDays: 7,
        recencyMs: 3_600_000,
        concurrency: 4,
        geoLookup: {
            async lookup() {
                return { kind: 'not-found' };
            },
        },
        store: makeStore({}).store,
        writer: makeWriter().writer,
        logger: silentLogger,
        now,
        ...over,
    };
}

function ctx(signal = new AbortController().signal) {
    return { task: 'geo-refresh', signal, logger: silentLogger };
}

const reasonsOf = (events: readonly Fact[]): string[] =>
    events
        .filter((e): e is Extract<Fact, { factType: 'collector_event' }> => e.factType === 'collector_event')
        .map((e) => String(e.payload.reason));

describe('createGeoTask', () => {
    it('computes stalenessCutoff and recencyCutoff from injected now', async () => {
        const { store, calls } = makeStore({ targets: [] });
        const { lookup } = scriptedLookup(() => ({ kind: 'not-found' }));
        const task = createGeoTask(baseDeps({ geoLookup: lookup, store, stalenessDays: 7, recencyMs: 3_600_000 }));

        expect(task.runOnStart).toBe(true);
        await task.run(ctx());
        expect(calls.loadArgs).toHaveLength(1);
        expect(calls.loadArgs[0]).toEqual({
            stalenessCutoff: new Date('2026-07-02T12:00:00.000Z'), // now - 7 days
            recencyCutoff: new Date('2026-07-09T11:00:00.000Z'), // now - 1 hour
        });
    });

    it('retries an empty startup after ten minutes, then gates successful refreshes to the configured interval', async () => {
        const key = nodeKey(9);
        const clock = { ms: Date.parse('2026-07-09T12:00:00.000Z') };
        const targets: { nodePublicKey: NodePublicKey; ip: string }[] = [];
        const { store, calls } = makeStore({ targets });
        const { lookup, ips } = scriptedLookup(() => ({ kind: 'not-found' }));
        const task = createGeoTask(
            baseDeps({
                intervalMs: 3_600_000,
                now: () => new Date(clock.ms),
                store,
                geoLookup: lookup,
            }),
        );

        expect(task.intervalMs).toBe(600_000);
        await task.run(ctx());
        expect(calls.loadArgs).toHaveLength(1);

        targets.push({ nodePublicKey: key, ip: '9.9.9.9' });
        clock.ms += 9 * 60_000;
        await task.run(ctx());
        expect(calls.loadArgs).toHaveLength(1);

        clock.ms += 60_000;
        await task.run(ctx());
        expect(calls.loadArgs).toHaveLength(2);
        expect(ips).toEqual(['9.9.9.9']);

        clock.ms += 59 * 60_000;
        await task.run(ctx());
        expect(calls.loadArgs).toHaveLength(2);

        clock.ms += 60_000;
        await task.run(ctx());
        expect(calls.loadArgs).toHaveLength(3);
    });

    it('runs the startup retry on the nominal scheduler tick when runOnStart began a few milliseconds later', async () => {
        const key = nodeKey(9);
        const schedulerPhaseMs = Date.parse('2026-07-09T12:00:00.000Z');
        const clock = { ms: schedulerPhaseMs + 5 };
        const targets: { nodePublicKey: NodePublicKey; ip: string }[] = [];
        const { store, calls } = makeStore({ targets });
        const { lookup, ips } = scriptedLookup(() => ({ kind: 'not-found' }));
        const task = createGeoTask(
            baseDeps({
                intervalMs: 3_600_000,
                now: () => new Date(clock.ms),
                store,
                geoLookup: lookup,
            }),
        );

        await task.run(ctx()); // runOnStart executes just after the scheduler establishes its timer phase
        targets.push({ nodePublicKey: key, ip: '9.9.9.9' });

        clock.ms = schedulerPhaseMs + 10 * 60_000;
        await task.run(ctx());

        expect(calls.loadArgs).toHaveLength(2);
        expect(ips).toEqual(['9.9.9.9']);
    });

    it('emits load_failed and starts no lookups when target load fails', async () => {
        const { store } = makeStore({ loadFails: true });
        const { lookup, ips } = scriptedLookup(() => ({ kind: 'not-found' }));
        const { writer, events } = makeWriter();
        const task = createGeoTask(baseDeps({ geoLookup: lookup, store, writer }));

        await task.run(ctx());
        expect(ips).toHaveLength(0);
        expect(reasonsOf(events)).toEqual(['load_failed']);
        const [event] = events;
        if (event === undefined || event.factType !== 'collector_event') {
            throw new Error('expected a collector_event');
        }
        expect(event.payload.subject).toBeNull();
    });

    it('emits no load diagnostic when cancellation wins the target-load race', async () => {
        const controller = new AbortController();
        const { writer, events } = makeWriter();
        let resolveLoad: (result: Awaited<ReturnType<GeoStore['loadGeoTargets']>>) => void = () => undefined;
        let errors = 0;
        const store: GeoStore = {
            loadGeoTargets: async () =>
                new Promise((resolve) => {
                    resolveLoad = resolve;
                }),
            applyGeoLookupResult: async () => Result.ok({ kind: 'applied' }),
        };
        const task = createGeoTask(
            baseDeps({
                store,
                writer,
                logger: { ...silentLogger, error: () => void errors++ },
            }),
        );

        const run = task.run(ctx(controller.signal));
        controller.abort();
        resolveLoad(Result.err(storeError()));
        await run;

        expect(events).toHaveLength(0);
        expect(errors).toBe(0);
    });

    it('atomically applies a found reading to the IP that was looked up', async () => {
        const key = nodeKey(2);
        const { store, calls } = makeStore({ targets: [{ nodePublicKey: key, ip: '9.9.9.9' }] });
        const { lookup } = scriptedLookup(() => ({
            kind: 'found',
            reading: { lat: 1, lon: 2, country: 'US', countryCode: 'US', region: 'OR', regionCode: 'OR' },
        }));
        const { writer, events } = makeWriter();
        const task = createGeoTask(baseDeps({ geoLookup: lookup, store, writer }));

        await task.run(ctx());
        expect(calls.applied).toEqual([
            {
                nodePublicKey: key,
                expectedIp: '9.9.9.9',
                checkedAt: now(),
                reading: { lat: 1, lon: 2, country: 'US', countryCode: 'US', region: 'OR', regionCode: 'OR' },
            },
        ]);
        expect(events).toHaveLength(0);
    });

    it('treats a stale endpoint target as an expected no-op', async () => {
        const key = nodeKey(2);
        const { store, calls } = makeStore({
            targets: [{ nodePublicKey: key, ip: '9.9.9.9' }],
            staleTarget: true,
        });
        const { lookup } = scriptedLookup(() => ({
            kind: 'found',
            reading: { lat: 1, lon: 2, country: 'US', countryCode: 'US', region: 'OR', regionCode: 'OR' },
        }));
        const { writer, events } = makeWriter();
        const task = createGeoTask(baseDeps({ geoLookup: lookup, store, writer }));

        await task.run(ctx());

        expect(calls.applied).toHaveLength(1);
        expect(events).toHaveLength(0);
    });

    it('deduplicates duplicate IP lookups within one refresh run', async () => {
        const first = nodeKey(7);
        const second = nodeKey(8);
        const { store, calls } = makeStore({
            targets: [
                { nodePublicKey: first, ip: '9.9.9.9' },
                { nodePublicKey: second, ip: '9.9.9.9' },
            ],
        });
        const { lookup, ips } = scriptedLookup(() => ({
            kind: 'found',
            reading: { lat: 1, lon: 2, country: 'US', countryCode: 'US', region: 'OR', regionCode: 'OR' },
        }));
        const task = createGeoTask(baseDeps({ geoLookup: lookup, store, concurrency: 2 }));

        await task.run(ctx());
        expect(ips).toEqual(['9.9.9.9']);
        expect(calls.applied.map((call) => call.nodePublicKey)).toEqual([first, second]);
    });

    it('emits store_failed when applying a found result fails', async () => {
        const key = nodeKey(3);
        const { store, calls } = makeStore({ targets: [{ nodePublicKey: key, ip: '9.9.9.9' }], applyFails: true });
        const { lookup } = scriptedLookup(() => ({
            kind: 'found',
            reading: { lat: 1, lon: 2, country: null, countryCode: null, region: null, regionCode: null },
        }));
        const { writer, events } = makeWriter();
        const task = createGeoTask(baseDeps({ geoLookup: lookup, store, writer }));

        await task.run(ctx());
        expect(calls.applied).toHaveLength(1);
        expect(reasonsOf(events)).toEqual(['store_failed']);
    });

    it('emits no store diagnostic when cancellation wins an apply race', async () => {
        const controller = new AbortController();
        const key = nodeKey(3);
        const calls: StoreCalls = { loadArgs: [], applied: [] };
        let resolveApply: (result: Awaited<ReturnType<GeoStore['applyGeoLookupResult']>>) => void = () => undefined;
        let applyStarted: () => void = () => undefined;
        const started = new Promise<void>((resolve) => {
            applyStarted = resolve;
        });
        const store: GeoStore = {
            loadGeoTargets: async () => Result.ok([{ nodePublicKey: key, ip: '9.9.9.9' }]),
            applyGeoLookupResult: async (args) => {
                calls.applied.push(args);
                applyStarted();
                return new Promise((resolve) => {
                    resolveApply = resolve;
                });
            },
        };
        const { writer, events } = makeWriter();
        let errors = 0;
        const lookup: GeoLookup = {
            lookup: async () => ({
                kind: 'found',
                reading: { lat: 1, lon: 2, country: null, countryCode: null, region: null, regionCode: null },
            }),
        };
        const task = createGeoTask(
            baseDeps({ store, writer, geoLookup: lookup, logger: { ...silentLogger, error: () => void errors++ } }),
        );

        const run = task.run(ctx(controller.signal));
        await started;
        controller.abort();
        resolveApply(Result.err(storeError()));
        await run;

        expect(calls.applied).toHaveLength(1);
        expect(events).toHaveLength(0);
        expect(errors).toBe(0);
    });

    it('emits store_failed when applying a not-found result fails', async () => {
        const key = nodeKey(4);
        const { store } = makeStore({ targets: [{ nodePublicKey: key, ip: '9.9.9.9' }], applyFails: true });
        const { lookup } = scriptedLookup(() => ({ kind: 'not-found' }));
        const { writer, events } = makeWriter();
        const task = createGeoTask(baseDeps({ geoLookup: lookup, store, writer }));

        await task.run(ctx());
        expect(reasonsOf(events)).toEqual(['store_failed']);
    });

    it('applies a check without a reading and emits no diagnostic on not-found', async () => {
        const key = nodeKey(5);
        const { store, calls } = makeStore({ targets: [{ nodePublicKey: key, ip: '9.9.9.9' }] });
        const { lookup } = scriptedLookup(() => ({ kind: 'not-found' }));
        const { writer, events } = makeWriter();
        const task = createGeoTask(baseDeps({ geoLookup: lookup, store, writer }));

        await task.run(ctx());
        expect(calls.applied).toEqual([{ nodePublicKey: key, expectedIp: '9.9.9.9', checkedAt: now(), reading: null }]);
        expect(events).toHaveLength(0);
    });

    it('applies a check and emits lookup_failed on a lookup error', async () => {
        const key = nodeKey(6);
        const { store, calls } = makeStore({ targets: [{ nodePublicKey: key, ip: '9.9.9.9' }] });
        const { lookup } = scriptedLookup(() => ({ kind: 'error', message: 'geo down' }));
        const { writer, events } = makeWriter();
        const task = createGeoTask(baseDeps({ geoLookup: lookup, store, writer }));

        await task.run(ctx());
        expect(calls.applied).toEqual([{ nodePublicKey: key, expectedIp: '9.9.9.9', checkedAt: now(), reading: null }]);
        expect(reasonsOf(events)).toEqual(['lookup_failed']);
        const [event] = events;
        if (event === undefined || event.factType !== 'collector_event') {
            throw new Error('expected a collector_event');
        }
        expect(event.payload.subject).toBe(nodePublicKeyToString(key));
    });

    it('preserves both diagnostics when applying a lookup error result also fails', async () => {
        const key = nodeKey(6);
        const { store } = makeStore({
            targets: [{ nodePublicKey: key, ip: '9.9.9.9' }],
            applyFails: true,
        });
        const { lookup } = scriptedLookup(() => ({ kind: 'error', message: 'geo down' }));
        const { writer, events } = makeWriter();
        const task = createGeoTask(baseDeps({ geoLookup: lookup, store, writer }));

        await task.run(ctx());

        expect(reasonsOf(events)).toEqual(['store_failed', 'lookup_failed']);
    });

    it('propagates abort into a lookup and performs no writes after observing cancellation', async () => {
        const controller = new AbortController();
        const targets = [1, 2, 3].map((n) => ({ nodePublicKey: nodeKey(n), ip: `10.0.0.${n}` }));
        const { store, calls } = makeStore({ targets });
        // The first lookup cancels the run. Concurrency 1 means the remaining targets are processed
        // sequentially after it, so they must see the abort and skip their lookups.
        const ips: string[] = [];
        let seenSignal: AbortSignal | undefined;
        const lookup: GeoLookup = {
            async lookup(ip, opts) {
                ips.push(ip);
                seenSignal = opts?.signal;
                controller.abort();
                return { kind: 'not-found' };
            },
        };
        const task = createGeoTask(baseDeps({ geoLookup: lookup, store, concurrency: 1 }));

        await task.run(ctx(controller.signal));
        expect(ips).toHaveLength(1);
        expect(seenSignal).toBe(controller.signal);
        expect(calls.applied).toHaveLength(0);
    });

    it('waits for every launched target when one branch throws unexpectedly', async () => {
        const targets = [
            { nodePublicKey: nodeKey(1), ip: '10.0.0.1' },
            { nodePublicKey: nodeKey(2), ip: '10.0.0.2' },
        ];
        const { store } = makeStore({ targets });
        let releaseSibling: () => void = () => undefined;
        const siblingGate = new Promise<void>((resolve) => {
            releaseSibling = resolve;
        });
        let siblingStarted: () => void = () => undefined;
        const siblingStart = new Promise<void>((resolve) => {
            siblingStarted = resolve;
        });
        const lookup: GeoLookup = {
            async lookup(ip) {
                if (ip === '10.0.0.1') {
                    throw new Error('unexpected lookup failure');
                }
                siblingStarted();
                await siblingGate;
                return { kind: 'not-found' };
            },
        };
        const task = createGeoTask(baseDeps({ geoLookup: lookup, store, concurrency: 2 }));

        let settled = false;
        const run = Promise.resolve(task.run(ctx()))
            .then(
                () => undefined,
                (error: unknown) => error,
            )
            .finally(() => {
                settled = true;
            });
        await siblingStart;
        await new Promise<void>((resolve) => setImmediate(resolve));
        expect(settled).toBe(false);

        releaseSibling();
        const error = await run;
        expect(error).toBeInstanceOf(AggregateError);
        expect((error as AggregateError).errors).toEqual([
            expect.objectContaining({ message: 'unexpected lookup failure' }),
        ]);
    });

    it('bounds concurrency with the configured limit', async () => {
        const targets = [1, 2, 3, 4, 5, 6].map((n) => ({ nodePublicKey: nodeKey(n), ip: `10.0.0.${n}` }));
        const { store, calls } = makeStore({ targets });
        let active = 0;
        let maxActive = 0;
        const lookup: GeoLookup = {
            async lookup() {
                active += 1;
                maxActive = Math.max(maxActive, active);
                await new Promise((resolve) => setTimeout(resolve, 5));
                active -= 1;
                return { kind: 'not-found' };
            },
        };
        const task = createGeoTask(baseDeps({ geoLookup: lookup, store, concurrency: 2 }));

        await task.run(ctx());
        expect(maxActive).toBeLessThanOrEqual(2);
        expect(calls.applied).toHaveLength(6); // every target still processed
    });
});
