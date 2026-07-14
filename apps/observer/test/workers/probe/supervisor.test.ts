import { afterEach, beforeEach, describe, expect, it, jest } from '@jest/globals';
import { Result, parseNodePublicKey, type NodePublicKey } from '@vhs-plus/domain';
import type { Fact } from '@vhs-plus/facts';
import {
    type ConnectedPeerProbe,
    type XrplPeerProbeClient,
    type XrplPeerProbeConnectArgs,
    type XrplPeerProbeConnectOutcome,
} from '@vhs-plus/xrpl';
import type { ErrorLogFields, Logger } from '../../../src/runtime/logger.ts';
import type { FactWriter } from '../../../src/writer/writer.ts';
import { ProbeSupervisor, type ProbeSupervisorDeps } from '../../../src/workers/probe/supervisor.ts';
import type { ProbeStore, ProbeStoreError } from '../../../src/workers/probe/store.ts';
import { silentLogger } from '../../support/logger.ts';

type ProbeTarget = { nodePublicKey: NodePublicKey; ip: string; peerPort: number };

function nodeKey(fill: number): NodePublicKey {
    const bytes = new Uint8Array(33).fill(fill);
    bytes[0] = 0x02;
    const parsed = parseNodePublicKey(Buffer.from(bytes).toString('base64'));
    if (Result.isError(parsed)) {
        throw parsed.error;
    }
    return parsed.value;
}

function storeError(): ProbeStoreError {
    return Object.assign(new Error('load fail'), { _tag: 'PostgresOperationFailed' as const });
}

// A fake upgraded connection: records pings, captures the supervisor's callbacks so a test can drive
// pong/close/error, and tracks close().
class FakeProbe implements ConnectedPeerProbe {
    private nextSeq = 0;
    readonly pings: number[] = [];
    closed = false;
    private pongCb: (seq: number) => void = () => {};
    private closeCb: (info: { code: number | null }) => void = () => {};
    private errorCb: (err: Error) => void = () => {};

    ping(): number | null {
        if (this.closed) {
            return null;
        }
        const seq = this.nextSeq++;
        this.pings.push(seq);
        return seq;
    }
    onPong(cb: (seq: number) => void): void {
        this.pongCb = cb;
    }
    onClose(cb: (info: { code: number | null }) => void): void {
        this.closeCb = cb;
    }
    onError(cb: (err: Error) => void): void {
        this.errorCb = cb;
    }
    close(): void {
        this.closed = true;
    }

    emitPong(seq: number): void {
        this.pongCb(seq);
    }
    emitClose(): void {
        this.closeCb({ code: null });
    }
    emitError(err: Error): void {
        this.errorCb(err);
    }
}

function makeStore(): {
    store: ProbeStore;
    setTargets: (targets: readonly ProbeTarget[]) => void;
    setFail: (fail: boolean) => void;
} {
    let current: readonly ProbeTarget[] = [];
    let fail = false;
    return {
        store: {
            async loadProbeTargets() {
                return fail ? Result.err(storeError()) : Result.ok(current);
            },
        },
        setTargets: (targets) => {
            current = targets;
        },
        setFail: (value) => {
            fail = value;
        },
    };
}

function makeWriter(): { writer: FactWriter; facts: Fact[] } {
    const facts: Fact[] = [];
    return { writer: { enqueue: (fact) => facts.push(fact) }, facts };
}

function connected(probe: ConnectedPeerProbe = new FakeProbe()): XrplPeerProbeConnectOutcome {
    return { kind: 'connected', probe };
}

function makeClient(connectImpl: (args: XrplPeerProbeConnectArgs) => Promise<XrplPeerProbeConnectOutcome>): {
    client: XrplPeerProbeClient;
    calls: XrplPeerProbeConnectArgs[];
} {
    const calls: XrplPeerProbeConnectArgs[] = [];
    return {
        client: {
            connect(args) {
                calls.push(args);
                return connectImpl(args);
            },
        },
        calls,
    };
}

let clockMs = 0;
const now = (): Date => new Date(clockMs);

function baseDeps(over: Partial<ProbeSupervisorDeps>): ProbeSupervisorDeps {
    return {
        client: makeClient(async () => connected()).client,
        store: makeStore().store,
        writer: makeWriter().writer,
        logger: silentLogger,
        now,
        random: () => 0.5, // midpoint jitter -> delay === pingIntervalMs unless overridden
        pingIntervalMs: 15_000,
        pongTimeoutMs: 1_000,
        maxConnections: 100,
        connectCooldownMs: 900_000,
        targetRecencyMs: 3_600_000,
        reconcileIntervalMs: 10_000_000, // effectively never during a test unless overridden
        ...over,
    };
}

// Flush pending microtasks so async connect attempts settle under fake timers.
async function flush(): Promise<void> {
    for (let i = 0; i < 10; i += 1) {
        await Promise.resolve();
    }
}

const probeFacts = (facts: readonly Fact[]) =>
    facts.filter((f): f is Extract<Fact, { table: 'node_probe' }> => f.table === 'node_probe');
const eventReasons = (facts: readonly Fact[]) =>
    facts
        .filter((f): f is Extract<Fact, { table: 'collector_event' }> => f.table === 'collector_event')
        .map((f) => String(f.payload.reason));

describe('ProbeSupervisor', () => {
    beforeEach(() => {
        jest.useFakeTimers();
        clockMs = 1_000_000;
    });

    afterEach(() => {
        jest.useRealTimers();
    });

    it('reconcile dials a probe target', async () => {
        const store = makeStore();
        store.setTargets([{ nodePublicKey: nodeKey(1), ip: '1.1.1.1', peerPort: 51235 }]);
        const { client, calls } = makeClient(async () => connected());
        const supervisor = new ProbeSupervisor(baseDeps({ store: store.store, client }));

        await supervisor.start();
        await flush();
        expect(calls).toHaveLength(1);
        expect(calls[0]).toMatchObject({ ip: '1.1.1.1', port: 51235, expectedNodeKey: nodeKey(1) });
        await supervisor.stop();
    });

    it('reconcile drops a removed target and closes its active connection', async () => {
        const store = makeStore();
        const keyA = nodeKey(1);
        const keyB = nodeKey(2);
        store.setTargets([
            { nodePublicKey: keyA, ip: '1.1.1.1', peerPort: 51235 },
            { nodePublicKey: keyB, ip: '2.2.2.2', peerPort: 51235 },
        ]);
        const probes = new Map<string, FakeProbe>();
        const { client } = makeClient(async (args) => {
            const probe = new FakeProbe();
            probes.set(args.ip, probe);
            return connected(probe);
        });
        const supervisor = new ProbeSupervisor(baseDeps({ store: store.store, client, reconcileIntervalMs: 1_000 }));

        await supervisor.start();
        await flush();
        expect(probes.size).toBe(2);

        store.setTargets([{ nodePublicKey: keyA, ip: '1.1.1.1', peerPort: 51235 }]);
        jest.advanceTimersByTime(1_000); // fire one reconcile
        await flush();

        expect(probes.get('2.2.2.2')?.closed).toBe(true);
        expect(probes.get('1.1.1.1')?.closed).toBe(false);
        await supervisor.stop();
    });

    it('reconnects when a target ip changes, closing the stale connection', async () => {
        const store = makeStore();
        const key = nodeKey(1);
        store.setTargets([{ nodePublicKey: key, ip: '1.1.1.1', peerPort: 51235 }]);
        const probes: FakeProbe[] = [];
        const { client, calls } = makeClient(async () => {
            const probe = new FakeProbe();
            probes.push(probe);
            return connected(probe);
        });
        const supervisor = new ProbeSupervisor(baseDeps({ store: store.store, client, reconcileIntervalMs: 1_000 }));

        await supervisor.start();
        await flush();
        expect(calls).toHaveLength(1);

        store.setTargets([{ nodePublicKey: key, ip: '9.9.9.9', peerPort: 51235 }]);
        jest.advanceTimersByTime(1_000);
        await flush();

        expect(probes[0]?.closed).toBe(true); // stale connection closed
        expect(calls).toHaveLength(2);
        expect(calls[1]).toMatchObject({ ip: '9.9.9.9' }); // redialed the new endpoint
        await supervisor.stop();
    });

    it('caps active plus connecting at maxConnections', async () => {
        const store = makeStore();
        store.setTargets(
            [1, 2, 3, 4, 5].map((n) => ({ nodePublicKey: nodeKey(n), ip: `10.0.0.${n}`, peerPort: 51235 })),
        );
        const { client, calls } = makeClient(async () => connected());
        const supervisor = new ProbeSupervisor(baseDeps({ store: store.store, client, maxConnections: 2 }));

        await supervisor.start();
        await flush();
        expect(calls).toHaveLength(2);
        await supervisor.stop();
    });

    it('retries after an attempt escapes its error handling while still connecting', async () => {
        const store = makeStore();
        store.setTargets([{ nodePublicKey: nodeKey(1), ip: '1.1.1.1', peerPort: 51235 }]);
        let connectCount = 0;
        const { client, calls } = makeClient(async () => {
            connectCount++;
            return connectCount === 1 ? { kind: 'connect-failed', error: new Error('tcp refused') } : connected();
        });
        let throwNextEnqueue = true;
        const writer: FactWriter = {
            enqueue() {
                if (throwNextEnqueue) {
                    throwNextEnqueue = false;
                    throw new Error('writer rejected probe fact');
                }
            },
        };
        const errors: ErrorLogFields[] = [];
        const logger: Logger = { ...silentLogger, error: (fields) => errors.push(fields) };
        const supervisor = new ProbeSupervisor(
            baseDeps({
                store: store.store,
                client,
                writer,
                logger,
                maxConnections: 1,
                connectCooldownMs: 1_000,
                reconcileIntervalMs: 100,
            }),
        );

        await supervisor.start();
        await flush();
        expect(calls).toHaveLength(1);
        expect(errors).toEqual([expect.objectContaining({ module: 'probe', data: { node: nodeKey(1) } })]);

        clockMs += 1_000;
        jest.advanceTimersByTime(100);
        await flush();
        expect(calls).toHaveLength(2);

        await supervisor.stop();
    });

    it('emits load_failed and starts no attempts when the target load fails', async () => {
        const store = makeStore();
        store.setFail(true);
        const { client, calls } = makeClient(async () => connected());
        const { writer, facts } = makeWriter();
        const supervisor = new ProbeSupervisor(baseDeps({ store: store.store, client, writer }));

        await supervisor.start();
        await flush();
        expect(calls).toHaveLength(0);
        expect(eventReasons(facts)).toEqual(['load_failed']);
        await supervisor.stop();
    });

    it('maps a typed connect failure to a connect_failed probe row', async () => {
        const store = makeStore();
        store.setTargets([{ nodePublicKey: nodeKey(1), ip: '1.1.1.1', peerPort: 51235 }]);
        const { client } = makeClient(async () => ({ kind: 'connect-failed', error: new Error('tcp refused') }));
        const { writer, facts } = makeWriter();
        const supervisor = new ProbeSupervisor(baseDeps({ store: store.store, client, writer }));

        await supervisor.start();
        await flush();
        const rows = probeFacts(facts);
        expect(rows).toHaveLength(1);
        expect(rows[0]?.payload).toMatchObject({ result: 'connect_failed', rttMs: null });
        await supervisor.stop();
    });

    it('logs an unexpected connect rejection with a safe error tag', async () => {
        const store = makeStore();
        store.setTargets([{ nodePublicKey: nodeKey(1), ip: '1.1.1.1', peerPort: 51235 }]);
        const { client } = makeClient(async () => {
            const error = new Error('credential=secret');
            error.name = 'UnexpectedProbeFailure';
            throw error;
        });
        const { writer, facts } = makeWriter();
        const warns: ErrorLogFields[] = [];
        const logger: Logger = { ...silentLogger, warn: (fields) => warns.push(fields) };
        const supervisor = new ProbeSupervisor(baseDeps({ store: store.store, client, writer, logger }));

        await supervisor.start();
        await flush();

        expect(probeFacts(facts)[0]?.payload).toMatchObject({ result: 'connect_failed', rttMs: null });
        expect(warns).toHaveLength(1);
        expect(warns[0]?.data).toMatchObject({ errorTag: 'UnexpectedProbeFailure' });
        expect(warns[0]?.data).not.toHaveProperty('error');
        expect(JSON.stringify(warns)).not.toContain('credential=secret');
        await supervisor.stop();
    });

    it('maps a typed handshake failure to a handshake_failed probe row', async () => {
        const store = makeStore();
        store.setTargets([{ nodePublicKey: nodeKey(1), ip: '1.1.1.1', peerPort: 51235 }]);
        const { client } = makeClient(async () => ({
            kind: 'handshake-failed',
            reason: 'malformed_response',
            error: new Error('bad'),
        }));
        const { writer, facts } = makeWriter();
        const supervisor = new ProbeSupervisor(baseDeps({ store: store.store, client, writer }));

        await supervisor.start();
        await flush();
        expect(probeFacts(facts)[0]?.payload).toMatchObject({ result: 'handshake_failed', rttMs: null });
        await supervisor.stop();
    });

    it('maps a typed identity mismatch to an identity_mismatch probe row', async () => {
        const store = makeStore();
        store.setTargets([{ nodePublicKey: nodeKey(1), ip: '1.1.1.1', peerPort: 51235 }]);
        const { client } = makeClient(async () => ({ kind: 'identity-mismatch', error: new Error('wrong key') }));
        const { writer, facts } = makeWriter();
        const supervisor = new ProbeSupervisor(baseDeps({ store: store.store, client, writer }));

        await supervisor.start();
        await flush();
        expect(probeFacts(facts)[0]?.payload).toMatchObject({ result: 'identity_mismatch', rttMs: null });
        await supervisor.stop();
    });

    it('emits a peer_full diagnostic only, with no probe row', async () => {
        const store = makeStore();
        store.setTargets([{ nodePublicKey: nodeKey(1), ip: '1.1.1.1', peerPort: 51235 }]);
        const { client } = makeClient(async () => ({ kind: 'peer-full', error: new Error('full') }));
        const { writer, facts } = makeWriter();
        const supervisor = new ProbeSupervisor(baseDeps({ store: store.store, client, writer }));

        await supervisor.start();
        await flush();
        expect(probeFacts(facts)).toHaveLength(0);
        expect(eventReasons(facts)).toEqual(['peer_full']);
        await supervisor.stop();
    });

    it('enqueues a success row with rttMs = now - sendTime on a matching pong', async () => {
        const store = makeStore();
        const key = nodeKey(1);
        store.setTargets([{ nodePublicKey: key, ip: '1.1.1.1', peerPort: 51235 }]);
        const probe = new FakeProbe();
        const { client } = makeClient(async () => connected(probe));
        const { writer, facts } = makeWriter();
        const supervisor = new ProbeSupervisor(baseDeps({ store: store.store, client, writer }));

        await supervisor.start();
        await flush();
        jest.advanceTimersByTime(15_000); // fire the first ping (jitter 0.5 -> exactly pingIntervalMs)
        expect(probe.pings).toEqual([0]);

        clockMs += 37; // 37ms elapse before the pong
        probe.emitPong(0);
        const rows = probeFacts(facts);
        expect(rows).toHaveLength(1);
        expect(rows[0]?.payload).toMatchObject({ result: 'success', rttMs: 37, nodePublicKey: key });
        await supervisor.stop();
    });

    it('enqueues timeout, deletes the sequence, and keeps the connection open on a pong timeout', async () => {
        const store = makeStore();
        store.setTargets([{ nodePublicKey: nodeKey(1), ip: '1.1.1.1', peerPort: 51235 }]);
        const probe = new FakeProbe();
        const { client } = makeClient(async () => connected(probe));
        const { writer, facts } = makeWriter();
        const supervisor = new ProbeSupervisor(baseDeps({ store: store.store, client, writer }));

        await supervisor.start();
        await flush();
        jest.advanceTimersByTime(15_000); // ping seq 0
        jest.advanceTimersByTime(1_000); // pong timeout fires

        const rows = probeFacts(facts);
        expect(rows).toHaveLength(1);
        expect(rows[0]?.payload).toMatchObject({ result: 'timeout', rttMs: null });
        expect(probe.closed).toBe(false); // connection stays open and keeps pinging

        // A late pong for the timed-out seq is ignored (no second row).
        probe.emitPong(0);
        expect(probeFacts(facts)).toHaveLength(1);
        await supervisor.stop();
    });

    it('handles onClose and onError for the same connection only once', async () => {
        const store = makeStore();
        store.setTargets([{ nodePublicKey: nodeKey(1), ip: '1.1.1.1', peerPort: 51235 }]);
        const probe = new FakeProbe();
        const { client } = makeClient(async () => connected(probe));
        const { writer, facts } = makeWriter();
        const supervisor = new ProbeSupervisor(baseDeps({ store: store.store, client, writer }));

        await supervisor.start();
        await flush();
        probe.emitError(new Error('socket reset')); // first: protocol_error diagnostic
        probe.emitClose(); // second: deduped, no additional diagnostic

        expect(eventReasons(facts)).toEqual(['protocol_error']);
        expect(probeFacts(facts)).toHaveLength(0); // active error is a diagnostic, never a probe row
        await supervisor.stop();
    });

    it('does not call the store from pong, close, or error callbacks', async () => {
        const store = makeStore();
        store.setTargets([{ nodePublicKey: nodeKey(1), ip: '1.1.1.1', peerPort: 51235 }]);
        const probe = new FakeProbe();
        const { client } = makeClient(async () => connected(probe));
        const loadSpy = jest.spyOn(store.store, 'loadProbeTargets');
        const supervisor = new ProbeSupervisor(baseDeps({ store: store.store, client }));

        await supervisor.start();
        await flush();
        const loadsAfterStart = loadSpy.mock.calls.length;

        jest.advanceTimersByTime(15_000);
        probe.emitPong(0);
        probe.emitError(new Error('x'));
        probe.emitClose();
        // The only store surface is loadProbeTargets. Callbacks must not trigger any further load.
        expect(loadSpy.mock.calls.length).toBe(loadsAfterStart);
        await supervisor.stop();
    });

    it('uses the deterministic random seam for ping jitter (0.8x at random 0)', async () => {
        const store = makeStore();
        store.setTargets([{ nodePublicKey: nodeKey(1), ip: '1.1.1.1', peerPort: 51235 }]);
        const probe = new FakeProbe();
        const { client } = makeClient(async () => connected(probe));
        const supervisor = new ProbeSupervisor(
            baseDeps({ store: store.store, client, random: () => 0, pingIntervalMs: 1_000 }),
        );

        await supervisor.start();
        await flush();
        jest.advanceTimersByTime(799); // just before the 0.8 * 1000 = 800ms jittered delay
        expect(probe.pings).toHaveLength(0);
        jest.advanceTimersByTime(1); // reaches 800ms
        expect(probe.pings).toEqual([0]);
        await supervisor.stop();
    });

    it('keeps maximum positive ping jitter within the Node timer ceiling', async () => {
        const store = makeStore();
        store.setTargets([{ nodePublicKey: nodeKey(1), ip: '1.1.1.1', peerPort: 51235 }]);
        const probe = new FakeProbe();
        const { client } = makeClient(async () => connected(probe));
        const supervisor = new ProbeSupervisor(
            baseDeps({
                store: store.store,
                client,
                random: () => 1 - Number.EPSILON,
                pingIntervalMs: 1_789_569_706,
                reconcileIntervalMs: 2_147_483_647,
            }),
        );

        await supervisor.start();
        await flush();
        jest.advanceTimersByTime(2_147_483_646);
        expect(probe.pings).toHaveLength(0);
        jest.advanceTimersByTime(1);
        expect(probe.pings).toEqual([0]);
        await supervisor.stop();
    });

    it('does not let a stale connecting attempt clobber a replaced entry', async () => {
        const store = makeStore();
        const key = nodeKey(1);
        store.setTargets([{ nodePublicKey: key, ip: '1.1.1.1', peerPort: 51235 }]);
        let release!: (probe: ConnectedPeerProbe) => void;
        const staleProbe = new FakeProbe();
        const { client, calls } = makeClient((args) => {
            if (args.ip === '1.1.1.1') {
                return new Promise<XrplPeerProbeConnectOutcome>((resolve) => {
                    release = (probe) => resolve(connected(probe));
                });
            }
            return Promise.resolve(connected());
        });
        const supervisor = new ProbeSupervisor(baseDeps({ store: store.store, client, reconcileIntervalMs: 1_000 }));

        await supervisor.start();
        await flush(); // first attempt to 1.1.1.1 is now pending (never resolved)
        expect(calls).toHaveLength(1);

        // Endpoint changes before the first connect resolves: reconcile aborts it and redials 9.9.9.9.
        store.setTargets([{ nodePublicKey: key, ip: '9.9.9.9', peerPort: 51235 }]);
        jest.advanceTimersByTime(1_000);
        await flush();
        expect(calls).toHaveLength(2);
        expect(calls[1]).toMatchObject({ ip: '9.9.9.9' });

        // The stale attempt finally resolves. It must close the orphan socket and not touch the entry.
        release(staleProbe);
        await flush();
        expect(staleProbe.closed).toBe(true);
        await supervisor.stop();
    });

    it('stop returns on the shutdown deadline when a connect attempt ignores its abort', async () => {
        const store = makeStore();
        store.setTargets([{ nodePublicKey: nodeKey(1), ip: '1.1.1.1', peerPort: 51235 }]);
        // A client that never settles and never honors abort: the attempt promise hangs forever.
        const { client } = makeClient(() => new Promise<XrplPeerProbeConnectOutcome>(() => {}));
        const supervisor = new ProbeSupervisor(baseDeps({ store: store.store, client }));

        await supervisor.start();
        await flush();

        const controller = new AbortController();
        let stopped = false;
        const stopPromise = supervisor.stop({ signal: controller.signal }).then(() => {
            stopped = true;
        });
        await flush();
        expect(stopped).toBe(false); // the hung attempt still blocks the drain

        // Deadline fires: stop returns despite the never-settling attempt.
        controller.abort();
        await stopPromise;
        expect(stopped).toBe(true);
    });

    it('stop returns on the shutdown deadline when a periodic reconcile load never settles, and observes its late rejection', async () => {
        let loadCalls = 0;
        let rejectSecondLoad!: (error: unknown) => void;
        const store: ProbeStore = {
            loadProbeTargets() {
                loadCalls += 1;
                if (loadCalls === 1) {
                    return Promise.resolve(Result.ok([]));
                }
                // The periodic reconcile parks here forever: the DB read never settles and ignores the
                // shutdown deadline, standing in for a hung loadProbeTargets query at SIGTERM.
                return new Promise((_resolve, reject) => {
                    rejectSecondLoad = reject;
                });
            },
        };
        const errors: ErrorLogFields[] = [];
        const logger: Logger = { ...silentLogger, error: (fields) => errors.push(fields) };
        const { client } = makeClient(async () => connected());
        const supervisor = new ProbeSupervisor(baseDeps({ store, client, logger, reconcileIntervalMs: 1_000 }));

        // The first reconcile resolves so start completes and arms the interval.
        await supervisor.start();
        await flush();

        jest.advanceTimersByTime(1_000); // fire the periodic reconcile: it parks inside loadProbeTargets
        await flush();
        expect(loadCalls).toBe(2);

        const controller = new AbortController();
        let stopped = false;
        const stopPromise = supervisor.stop({ signal: controller.signal }).then(() => {
            stopped = true;
        });
        await flush();
        expect(stopped).toBe(false); // the never-settling reconcile read still blocks the drain

        controller.abort(); // deadline fires
        await stopPromise;
        expect(stopped).toBe(true);

        // The read rejecting after the deadline is observed by the tracked rejection observer, not left
        // to surface as an unhandled rejection mid-shutdown.
        const errorsBeforeReject = errors.length;
        rejectSecondLoad(new Error('load blew up after the deadline'));
        await flush();
        expect(errors.length).toBeGreaterThan(errorsBeforeReject);
        expect(errors[errors.length - 1]).toMatchObject({ module: 'probe' });
    });

    it('stop clears timers, closes connections, and is safe to call twice', async () => {
        const store = makeStore();
        store.setTargets([{ nodePublicKey: nodeKey(1), ip: '1.1.1.1', peerPort: 51235 }]);
        const probe = new FakeProbe();
        const { client } = makeClient(async () => connected(probe));
        const supervisor = new ProbeSupervisor(baseDeps({ store: store.store, client }));

        await supervisor.start();
        await flush();
        await supervisor.stop();
        expect(probe.closed).toBe(true);

        // No pending ping timer should fire after stop.
        const pingsAfterStop = probe.pings.length;
        jest.advanceTimersByTime(60_000);
        expect(probe.pings).toHaveLength(pingsAfterStop);

        await expect(supervisor.stop()).resolves.toBeUndefined(); // idempotent
    });
});
