import { describe, expect, it, jest } from '@jest/globals';
import { parseNodeConnectionSessionId, Result, type ManifestObservation, type NodePublicKey } from '@vhs-plus/domain';
import type { Fact } from '@vhs-plus/facts';
import {
    StreamSubscribeError,
    type ConnectedXrplStream,
    type StreamEndpointCandidate,
    type XrplStreamClient,
} from '@vhs-plus/xrpl';
import type { ErrorLogFields, LogFields, Logger } from '../../../src/runtime/logger.ts';
import { createStreamCandidateRegistry } from '../../../src/workers/streams/registry.ts';
import { createStreamHealth } from '../../../src/workers/streams/health.ts';
import { WriterQueueFullError } from '../../../src/writer/writer.ts';
import { StreamSupervisor } from '../../../src/workers/streams/supervisor.ts';
import { createValidationDeduper } from '../../../src/workers/streams/deduper.ts';
import type { ManifestBackfill, SigningKeyResolver } from '../../../src/workers/streams/facts.ts';
import type { StreamStore } from '../../../src/workers/streams/store.ts';

// Captured from a real public XRPL node (wss://xrplcluster.com, 2026-07-01).
const capturedLedgerClosed = {
    fee_base: 10,
    ledger_hash: 'D382A045346FC1BA91E0D7DECFA5B0FA5D6B7B024BEAC2F64931C57014E4F01E',
    ledger_index: 105308231,
    ledger_time: 836253971,
    network_id: 0,
    reserve_base: 1000000,
    reserve_inc: 200000,
    txn_count: 31,
    type: 'ledgerClosed',
    validated_ledgers: '32570-105308231',
} as const;

const capturedValidation = {
    cookie: '0',
    flags: 2147483648,
    full: false,
    ledger_hash: 'D382A045346FC1BA91E0D7DECFA5B0FA5D6B7B024BEAC2F64931C57014E4F01E',
    ledger_index: '105308231',
    master_key: 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf',
    network_id: 0,
    signing_time: 836253972,
    type: 'validationReceived',
    validation_public_key: 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc',
} as const;

const bloblessManifest = {
    domain: 'example.com',
    master_key: 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf',
    seq: 2,
    signing_key: 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc',
    type: 'manifestReceived',
} as const;

const signedManifestFixture = {
    masterKey: 'nHBWa56Vr7csoFcCnEPzCCKVvnDQw3L28mATgHYQMGtbEfUjuYyB',
    signingKey: 'n94a894ARPe5RdcaRgdMBB9gG9ukS5mqsd7q2oNmC1NKqtZqEJnb',
    manifest:
        'JAAAAAFxIe0Tqvy2qHvLXQk8LvN/BEMcKREm1nQpMwUVLZd2xquk1nMhA9RioHJW8Kz6IjnHOOktbvbaHsZqwJb8otgoIu+4' +
        '6QbWdkYwRAIgE0pz8HpSKrUsJ8E390K8KCwmvExB00jLvqPv9LZr6roCIAl9zLWeIRSsBRIaOl5alblYMYMXrpbxJZ7t+jtb' +
        'iT9Ldwd4cnAudmV0cBJADEZOQPQJcWj0zPjulcvH1o8WhQ9jrKzWV/mkXSHGjmzIiekkOzUcEnzmJXwJYWZZnA0jTLE30OYm' +
        'xCRXfCm9Bg==',
} as const;

const signedManifest = {
    manifest: signedManifestFixture.manifest,
    master_key: signedManifestFixture.masterKey,
    network_id: 0,
    seq: 1,
    type: 'manifestReceived',
} as const;

function candidate(
    node: string,
    ip: string,
    source: StreamEndpointCandidate['source'] = 'listed',
): StreamEndpointCandidate {
    return { nodePublicKey: node as NodePublicKey, ip, source };
}

function sid(value: number) {
    const result = parseNodeConnectionSessionId(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

type Behavior = 'ok' | 'connect-failed' | 'subscribe-failed' | 'hang';

interface FakeConnection {
    readonly url: string;
    closeCount: number;
    readonly callbacks: Parameters<XrplStreamClient['connect']>[0];
}

class FakeStreamClient implements XrplStreamClient {
    readonly connectCalls: string[] = [];
    readonly connections: FakeConnection[] = [];
    private readonly scripts = new Map<string, Behavior[]>();

    script(url: string, ...behaviors: Behavior[]): void {
        this.scripts.set(url, [...behaviors]);
    }

    connect(args: Parameters<XrplStreamClient['connect']>[0]): Promise<ConnectedXrplStream> {
        this.connectCalls.push(args.url);
        const script = this.scripts.get(args.url);
        let behavior: Behavior = 'connect-failed';
        if (script !== undefined && script.length > 0) {
            behavior = (script.length > 1 ? script.shift() : script[0]) ?? 'connect-failed';
        }
        if (behavior === 'connect-failed') {
            return Promise.reject(new Error('connect refused'));
        }
        if (behavior === 'subscribe-failed') {
            return Promise.reject(new StreamSubscribeError('rejected'));
        }
        if (behavior === 'hang') {
            return new Promise((_resolve, reject) => {
                args.signal.addEventListener('abort', () => reject(new Error('stream connect aborted')), {
                    once: true,
                });
            });
        }
        args.onSubscribed();
        const connection: FakeConnection = { url: args.url, closeCount: 0, callbacks: args };
        this.connections.push(connection);
        return Promise.resolve({
            url: args.url,
            close: () => {
                connection.closeCount++;
            },
        });
    }
}

class FakeStoreError extends Error {
    readonly _tag = 'FakeStoreFailure' as const;
}

function makeFakeStore() {
    let nextId = 1;
    let failOpens = 0;
    let failCloses = 0;
    let failBulkCloses = 0;
    let supersedeNext = false;
    let holdOpens = false;
    const pendingOpens: Array<() => void> = [];
    const opens: Array<{ endpointUrl: string }> = [];
    const closes: Array<{ sessionId: number; reason: string; closeCode: number | null | undefined }> = [];
    const bulkCloses: Array<{ closedAt: Date; reason: string }> = [];

    const store: StreamStore = {
        async closeOpenConnectionSessions(args) {
            if (failBulkCloses > 0) {
                failBulkCloses--;
                return Result.err(new FakeStoreError('bulk close failed'));
            }
            bulkCloses.push(args);
            return Result.ok();
        },
        async openConnectionSession(start) {
            opens.push({ endpointUrl: start.endpointUrl });
            if (holdOpens) {
                await new Promise<void>((resolve) => pendingOpens.push(resolve));
            }
            if (failOpens > 0) {
                failOpens--;
                return Result.err(new FakeStoreError('open failed'));
            }
            const superseded = supersedeNext ? sid(999) : null;
            supersedeNext = false;
            return Result.ok({ sessionId: sid(nextId++), supersededSessionId: superseded });
        },
        async closeConnectionSession(close) {
            if (failCloses > 0) {
                failCloses--;
                return Result.err(new FakeStoreError('close failed'));
            }
            closes.push({ sessionId: close.sessionId, reason: close.reason, closeCode: close.closeCode });
            return Result.ok();
        },
    };

    return {
        store,
        opens,
        closes,
        bulkCloses,
        failNextOpen: () => {
            failOpens++;
        },
        failCloses: (count: number) => {
            failCloses = count;
        },
        failNextBulkClose: () => {
            failBulkCloses++;
        },
        supersedeOnNextOpen: () => {
            supersedeNext = true;
        },
        holdOpens: () => {
            holdOpens = true;
        },
        releaseOpens: () => {
            holdOpens = false;
            for (const release of pendingOpens.splice(0)) {
                release();
            }
        },
    };
}

function harness(
    options: {
        readonly ports?: readonly number[];
        readonly backoffBaseMs?: number;
        readonly reconcileIntervalMs?: number;
        readonly expectedNetworkId?: number | null;
        readonly validationMaxLedgerLag?: number;
        readonly signingKeys?: SigningKeyResolver;
        readonly manifestBackfill?: ManifestBackfill;
        readonly onAcceptedFact?: (fact: Fact) => void;
        readonly onRejectedFact?: (fact: Fact) => void;
    } = {},
) {
    const clock = { ms: Date.parse('2026-07-01T00:00:00.000Z') };
    const client = new FakeStreamClient();
    const storeFake = makeFakeStore();
    const registry = createStreamCandidateRegistry();
    const health = createStreamHealth();
    const facts: Fact[] = [];
    const warns: LogFields[] = [];
    const errors: ErrorLogFields[] = [];
    let enqueueError: Error | null = null;
    let enqueueErrorForTable: { readonly table: Fact['table']; readonly error: Error } | null = null;
    const logger: Logger = {
        debug() {},
        info() {},
        warn(fields) {
            warns.push(fields);
        },
        error(fields) {
            errors.push(fields);
        },
    };
    const reconcileIntervalMs = options.reconcileIntervalMs ?? 100;
    const supervisor = new StreamSupervisor({
        writer: {
            enqueue: (fact) => {
                if (enqueueErrorForTable !== null && enqueueErrorForTable.table === fact.table) {
                    const error = enqueueErrorForTable.error;
                    enqueueErrorForTable = null;
                    options.onRejectedFact?.(fact);
                    throw error;
                }
                if (enqueueError !== null) {
                    const error = enqueueError;
                    enqueueError = null;
                    throw error;
                }
                facts.push(fact);
                options.onAcceptedFact?.(fact);
            },
        },
        store: storeFake.store,
        candidates: registry,
        client,
        health,
        deduper: createValidationDeduper(),
        logger,
        now: () => new Date(clock.ms),
        endpointDefaults: { protocols: ['wss'], ports: options.ports ?? [443] },
        attemptBackoffBaseMs: options.backoffBaseMs ?? 1000,
        attemptBackoffMaxMs: 4000,
        reconcileIntervalMs,
        connectConcurrency: 25,
        expectedNetworkId: options.expectedNetworkId ?? 0,
        validationMaxLedgerLag: options.validationMaxLedgerLag ?? 256,
        signingKeys: options.signingKeys ?? { resolve: () => null, applyManifest: () => {} },
        manifestBackfill: options.manifestBackfill ?? { enqueue: () => false },
    });

    const settle = async (): Promise<void> => {
        for (let i = 0; i < 10; i++) {
            await new Promise<void>((resolve) => setImmediate(resolve));
        }
    };

    // Advance the injected clock and the fake timers in lockstep, in reconcile-sized steps.
    const tick = async (ms: number): Promise<void> => {
        let remaining = ms;
        while (remaining > 0) {
            const step = Math.min(remaining, reconcileIntervalMs);
            clock.ms += step;
            jest.advanceTimersByTime(step);
            await settle();
            remaining -= step;
        }
    };

    const eventsOf = (kind: string) => facts.filter((f) => f.table === 'collector_event' && f.payload.kind === kind);

    return {
        supervisor,
        client,
        store: storeFake,
        registry,
        health,
        facts,
        warns,
        errors,
        settle,
        tick,
        eventsOf,
        throwOnNextEnqueue: (error: Error) => {
            enqueueError = error;
        },
        throwOnTableEnqueue: (table: Fact['table'], error: Error) => {
            enqueueErrorForTable = { table, error };
        },
    };
}

function manifestQueueFullError(): WriterQueueFullError {
    return new WriterQueueFullError({ table: 'manifest', shape: 'changelog', queuedFacts: 1, maxBufferedFacts: 1 });
}

describe('stream supervisor', () => {
    it('closes orphan sessions with observer_restart on start and bulk-closes with observer_shutdown on stop', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            await h.supervisor.start();
            await h.settle();
            expect(h.store.bulkCloses).toEqual([
                { closedAt: new Date('2026-07-01T00:00:00.000Z'), reason: 'observer_restart' },
            ]);

            await h.supervisor.stop();
            expect(h.store.bulkCloses).toHaveLength(2);
            expect(h.store.bulkCloses[1]).toMatchObject({ reason: 'observer_shutdown' });
        } finally {
            jest.useRealTimers();
        }
    });

    it('start rejects when the reap-on-start bulk close fails', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.store.failNextBulkClose();

            await expect(h.supervisor.start()).rejects.toMatchObject({ _tag: 'FakeStoreFailure' });
            expect(h.store.bulkCloses).toEqual([]);
        } finally {
            jest.useRealTimers();
        }
    });

    it('stop completes and logs when the shutdown bulk close fails, leaving rows to the next reap-on-start', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            await h.supervisor.start();
            await h.settle();

            h.store.failNextBulkClose();
            await expect(h.supervisor.stop()).resolves.toBeUndefined();

            // Only the restart reap landed. The failed shutdown write was logged, not thrown.
            expect(h.store.bulkCloses).toHaveLength(1);
            expect(h.errors).toHaveLength(1);
            expect(h.errors[0]).toMatchObject({ module: 'streams' });
        } finally {
            jest.useRealTimers();
        }
    });

    it('opens one session after subscribe succeeds and counts it connected from the active map', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://203.0.113.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '203.0.113.1')]);

            await h.supervisor.start();
            await h.settle();

            expect(h.store.opens).toEqual([{ endpointUrl: 'wss://203.0.113.1:443' }]);
            expect(h.health.connectedNodes()).toBe(1);
            expect(h.eventsOf('stream_subscribed')).toHaveLength(1);
            // The attempt succeeded, so no failure diagnostics were written.
            expect(h.eventsOf('stream_connect_failed')).toHaveLength(0);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('a DB session open failure closes the subscribed socket, counts nothing connected, and cools down', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://203.0.113.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '203.0.113.1')]);
            h.store.failNextOpen();

            await h.supervisor.start();
            await h.settle();

            expect(h.client.connections[0]?.closeCount).toBe(1);
            expect(h.health.connectedNodes()).toBe(0);
            expect(h.eventsOf('stream_connect_failed')[0]).toMatchObject({
                payload: { reason: 'session_open_failed', count: 1 },
            });

            // The failed attempt backs off, then reconnects and succeeds.
            await h.tick(1100);
            expect(h.store.opens).toHaveLength(2);
            expect(h.health.connectedNodes()).toBe(1);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('logs a warning and emits stream_session_superseded when the open supersedes a stale row', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://203.0.113.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '203.0.113.1')]);
            h.store.supersedeOnNextOpen();

            await h.supervisor.start();
            await h.settle();

            expect(h.eventsOf('stream_session_superseded')).toHaveLength(1);
            expect(h.warns.some((w) => w.data?.supersededSessionId === 999)).toBe(true);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('ignores messages between subscribe success and DB session insert, then dispatches facts', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://203.0.113.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '203.0.113.1')]);
            h.store.holdOpens();

            await h.supervisor.start();
            await h.settle();
            const connection = h.client.connections[0];
            if (connection === undefined) {
                throw new Error('expected a connection');
            }

            // Subscribe succeeded but the session row is not inserted yet: the message is dropped
            // with a debug log only, no collector event.
            connection.callbacks.onMessage(capturedLedgerClosed);
            expect(h.facts).toHaveLength(0);

            h.store.releaseOpens();
            await h.settle();
            connection.callbacks.onMessage(capturedLedgerClosed);

            expect(h.facts.filter((f) => f.table === 'ledger')).toHaveLength(1);
            expect(h.eventsOf('stream_message_rejected')).toHaveLength(0);
            // The health tracker saw the dispatched ledger message.
            expect(h.health.snapshot({ observedAt: new Date(), version: 'v' }).ledgerStreamLastMsg).not.toBeNull();

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('uses accepted ledger stream messages as the stale-validation watermark', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness({ validationMaxLedgerLag: 256 });
            h.client.script('wss://203.0.113.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '203.0.113.1')]);

            await h.supervisor.start();
            await h.settle();
            const connection = h.client.connections[0];
            if (connection === undefined) {
                throw new Error('expected a connection');
            }

            connection.callbacks.onMessage(capturedLedgerClosed);
            connection.callbacks.onMessage({ ...capturedValidation, ledger_index: '105307000' });
            connection.callbacks.onMessage(capturedValidation);

            expect(h.facts.filter((f) => f.table === 'ledger')).toHaveLength(1);
            expect(h.facts.filter((f) => f.table === 'validation')).toHaveLength(1);
            expect(h.eventsOf('stream_message_rejected')).toHaveLength(0);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('a throwing dispatch is caught and logged; the socket and later messages survive', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://203.0.113.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '203.0.113.1')]);

            await h.supervisor.start();
            await h.settle();
            const connection = h.client.connections[0];
            if (connection === undefined) {
                throw new Error('expected a connection');
            }

            h.throwOnNextEnqueue(new Error('writer queue is full'));
            expect(() => connection.callbacks.onMessage(capturedLedgerClosed)).not.toThrow();
            expect(h.errors.length).toBeGreaterThan(0);
            expect(h.health.connectedNodes()).toBe(1);

            connection.callbacks.onMessage(capturedLedgerClosed);
            // The first ledger fact was dropped with its message. The ledger dedup lives in
            // Postgres, so the retry enqueues normally.
            expect(h.facts.filter((f) => f.table === 'ledger')).toHaveLength(1);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('does not apply a verified manifest after writer backpressure rejects its fact', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            let rejectedManifestEnqueue = false;
            const appliedAfterRejected: ManifestObservation[] = [];
            const signingKeys: SigningKeyResolver = {
                resolve: () => null,
                applyManifest: (manifest) => {
                    if (rejectedManifestEnqueue) {
                        appliedAfterRejected.push(manifest);
                    }
                },
            };
            const h = harness({
                signingKeys,
                onRejectedFact: (fact) => {
                    if (fact.table === 'manifest') {
                        rejectedManifestEnqueue = true;
                    }
                },
            });
            h.client.script('wss://203.0.113.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '203.0.113.1')]);

            await h.supervisor.start();
            await h.settle();
            const connection = h.client.connections[0];
            if (connection === undefined) {
                throw new Error('expected a connection');
            }

            h.throwOnTableEnqueue('manifest', manifestQueueFullError());
            expect(() => connection.callbacks.onMessage(signedManifest)).not.toThrow();
            expect(rejectedManifestEnqueue).toBe(true);
            expect(appliedAfterRejected).toEqual([]);
            expect(h.errors.length).toBeGreaterThan(0);
            expect(h.health.connectedNodes()).toBe(1);

            connection.callbacks.onMessage(capturedLedgerClosed);
            expect(h.facts.filter((f) => f.table === 'ledger')).toHaveLength(1);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('applies a verified manifest only after its fact is accepted by the writer', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            let acceptedManifestPayload: ManifestObservation | null = null;
            const appliedAfterAccepted: ManifestObservation[] = [];
            const signingKeys: SigningKeyResolver = {
                resolve: () => null,
                applyManifest: (manifest) => {
                    if (acceptedManifestPayload !== null) {
                        appliedAfterAccepted.push(manifest);
                    }
                },
            };
            const h = harness({
                signingKeys,
                onAcceptedFact: (fact) => {
                    if (fact.table === 'manifest') {
                        acceptedManifestPayload = fact.payload;
                    }
                },
            });
            h.client.script('wss://203.0.113.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '203.0.113.1')]);

            await h.supervisor.start();
            await h.settle();
            const connection = h.client.connections[0];
            if (connection === undefined) {
                throw new Error('expected a connection');
            }

            connection.callbacks.onMessage(signedManifest);

            expect(acceptedManifestPayload).not.toBeNull();
            expect(appliedAfterAccepted).toContain(acceptedManifestPayload);
            expect(h.facts.filter((f) => f.table === 'manifest')).toHaveLength(1);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('applies an accepted verified manifest even when a later fact in the message hits backpressure', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const applied: ManifestObservation[] = [];
            const signingKeys: SigningKeyResolver = {
                resolve: () => null,
                applyManifest: (manifest) => {
                    applied.push(manifest);
                },
            };
            const h = harness({ signingKeys });
            h.client.script('wss://203.0.113.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '203.0.113.1')]);

            await h.supervisor.start();
            await h.settle();
            const connection = h.client.connections[0];
            if (connection === undefined) {
                throw new Error('expected a connection');
            }

            // A full pre-flag validation carrying the verified manifest blob plus a server_version
            // yields [validation, manifest, validator_status]. The last fact hits a full queue.
            const preFlagValidationWithManifest = {
                ...capturedValidation,
                full: true,
                ledger_index: '255',
                master_key: signedManifestFixture.masterKey,
                validation_public_key: signedManifestFixture.signingKey,
                manifest: signedManifestFixture.manifest,
                server_version: '1745990418282389504',
            };
            h.throwOnTableEnqueue(
                'validator_status',
                new WriterQueueFullError({
                    table: 'validator_status',
                    shape: 'changelog',
                    queuedFacts: 1,
                    maxBufferedFacts: 1,
                }),
            );
            expect(() => connection.callbacks.onMessage(preFlagValidationWithManifest)).not.toThrow();

            // The writer accepted the manifest fact before the later throw, so the cache is warmed.
            expect(h.facts.filter((f) => f.table === 'validation')).toHaveLength(1);
            expect(h.facts.filter((f) => f.table === 'manifest')).toHaveLength(1);
            expect(h.facts.filter((f) => f.table === 'validator_status')).toHaveLength(0);
            expect(applied).toHaveLength(1);
            expect(applied[0]).toMatchObject({
                masterKey: signedManifestFixture.masterKey,
                signingKey: signedManifestFixture.signingKey,
            });
            expect(h.errors.length).toBeGreaterThan(0);
            expect(h.health.connectedNodes()).toBe(1);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('applies a duplicate-carried verified manifest only after its fact is accepted by the writer', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            let acceptedManifestPayload: ManifestObservation | null = null;
            const appliedAfterAccepted: ManifestObservation[] = [];
            const signingKeys: SigningKeyResolver = {
                resolve: () => null,
                applyManifest: (manifest) => {
                    if (acceptedManifestPayload !== null) {
                        appliedAfterAccepted.push(manifest);
                    }
                },
            };
            const h = harness({
                signingKeys,
                onAcceptedFact: (fact) => {
                    if (fact.table === 'manifest') {
                        acceptedManifestPayload = fact.payload;
                    }
                },
            });
            h.client.script('wss://203.0.113.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '203.0.113.1')]);

            await h.supervisor.start();
            await h.settle();
            const connection = h.client.connections[0];
            if (connection === undefined) {
                throw new Error('expected a connection');
            }

            const validationWithoutManifest = {
                ...capturedValidation,
                master_key: signedManifestFixture.masterKey,
                validation_public_key: signedManifestFixture.signingKey,
            };
            const validationWithManifest = { ...validationWithoutManifest, manifest: signedManifestFixture.manifest };
            connection.callbacks.onMessage(validationWithoutManifest);
            expect(h.facts.filter((f) => f.table === 'validation')).toHaveLength(1);
            expect(h.facts.filter((f) => f.table === 'manifest')).toHaveLength(0);
            expect(acceptedManifestPayload).toBeNull();

            connection.callbacks.onMessage(validationWithManifest);

            expect(acceptedManifestPayload).not.toBeNull();
            expect(appliedAfterAccepted).toContain(acceptedManifestPayload);
            expect(h.facts.filter((f) => f.table === 'validation')).toHaveLength(1);
            expect(h.facts.filter((f) => f.table === 'manifest')).toHaveLength(1);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('does not apply a blobless manifest claim after enqueue', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const applied: ManifestObservation[] = [];
            const signingKeys: SigningKeyResolver = {
                resolve: () => null,
                applyManifest: (manifest) => {
                    applied.push(manifest);
                },
            };
            const h = harness({ signingKeys });
            h.client.script('wss://203.0.113.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '203.0.113.1')]);

            await h.supervisor.start();
            await h.settle();
            const connection = h.client.connections[0];
            if (connection === undefined) {
                throw new Error('expected a connection');
            }

            connection.callbacks.onMessage(bloblessManifest);

            const manifestFacts = h.facts.filter(
                (fact): fact is Extract<Fact, { readonly table: 'manifest' }> => fact.table === 'manifest',
            );
            expect(manifestFacts).toHaveLength(1);
            expect(manifestFacts[0]?.payload.manifestHex).toBeNull();
            expect(applied).toEqual([]);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('rejected stream messages become collector events with stable reasons', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://203.0.113.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '203.0.113.1')]);

            await h.supervisor.start();
            await h.settle();
            h.client.connections[0]?.callbacks.onMessage('not json {');

            expect(h.eventsOf('stream_message_rejected')[0]).toMatchObject({
                payload: { subject: 'unknown', reason: 'not_an_object' },
            });

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('never starts a second attempt for a node that is connecting, and backs off exponentially to the cap', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://203.0.113.9:443', 'hang');
            h.registry.applyCrawlSnapshot([candidate('NHANG', '203.0.113.9')]);
            await h.supervisor.start();
            await h.settle();
            expect(h.client.connectCalls).toHaveLength(1);
            await h.tick(500);
            expect(h.client.connectCalls).toHaveLength(1); // still connecting: reconcile never touches it
            await h.supervisor.stop();

            // Fresh harness for the backoff schedule: failures at 1s, then 2s, then 4s (the cap).
            const h2 = harness();
            h2.registry.applyCrawlSnapshot([candidate('NDOWN', '203.0.113.1')]);
            await h2.supervisor.start();
            await h2.settle();
            expect(h2.client.connectCalls).toHaveLength(1);

            await h2.tick(500);
            expect(h2.client.connectCalls).toHaveLength(1); // cooldown 1000ms not due yet
            await h2.tick(600);
            expect(h2.client.connectCalls).toHaveLength(2); // attempt 2 fires at t=1000
            await h2.tick(1800);
            expect(h2.client.connectCalls).toHaveLength(2); // second cooldown is 2000ms (due t=3000)
            await h2.tick(200);
            expect(h2.client.connectCalls).toHaveLength(3); // attempt 3 fires at t=3000
            await h2.tick(3800);
            expect(h2.client.connectCalls).toHaveLength(3); // third cooldown hits the 4000ms cap (due t=7000)
            await h2.tick(200);
            expect(h2.client.connectCalls).toHaveLength(4);

            // One aggregate failure event per completed attempt, decaying with the backoff.
            expect(h2.eventsOf('stream_connect_failed')).toHaveLength(4);
            expect(h2.eventsOf('stream_connect_failed')[0]).toMatchObject({
                payload: { subject: 'NDOWN', reason: 'all_endpoints_failed', count: 1 },
            });

            await h2.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('writes one aggregate subscribe-failure event when any endpoint reached the subscribe stage', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness({ ports: [443, 80] });
            h.client.script('wss://203.0.113.1:443', 'subscribe-failed');
            // Port 80 stays unscripted: it fails at connect.
            h.registry.applyCrawlSnapshot([candidate('N1', '203.0.113.1')]);

            await h.supervisor.start();
            await h.settle();

            expect(h.client.connectCalls).toEqual(['wss://203.0.113.1:443', 'wss://203.0.113.1:80']);
            const events = h.eventsOf('stream_subscribe_failed');
            expect(events).toHaveLength(1);
            expect(events[0]).toMatchObject({ payload: { reason: 'all_endpoints_failed', count: 2 } });

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('close enters cooldown from base backoff, retries the last successful endpoint first, and retries the close write', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness({ ports: [443, 80] });
            h.client.script('wss://203.0.113.1:80', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '203.0.113.1')]);

            await h.supervisor.start();
            await h.settle();
            expect(h.client.connectCalls).toEqual(['wss://203.0.113.1:443', 'wss://203.0.113.1:80']);
            expect(h.health.connectedNodes()).toBe(1);

            // Two close writes fail, the bounded third succeeds after spaced retries.
            h.store.failCloses(2);
            h.client.connections[0]?.callbacks.onClose({ code: 1006, reason: 'abnormal' });
            await h.settle();

            expect(h.health.connectedNodes()).toBe(0);
            expect(h.store.closes).toEqual([]); // first write failed, retry waits out its delay
            expect(h.errors).toHaveLength(1);
            expect(h.eventsOf('stream_disconnected')[0]).toMatchObject({
                payload: { subject: 'N1', reason: 'close_code_1006' },
            });
            expect(h.eventsOf('stream_reconnect_scheduled')[0]).toMatchObject({ payload: { count: 1 } });

            // Reconnect from base backoff, trying the last successful endpoint before the fanout.
            await h.tick(1100);
            expect(h.client.connectCalls[2]).toBe('wss://203.0.113.1:80');
            expect(h.health.connectedNodes()).toBe(1);

            // The retries are spaced 1s apart: the second fails, the third lands the close.
            expect(h.errors).toHaveLength(2);
            await h.tick(1000);
            expect(h.store.closes).toEqual([{ sessionId: 1, reason: 'close', closeCode: 1006 }]);
            expect(h.errors).toHaveLength(2);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('a pending close retry stops at shutdown and leaves the row to the bulk write', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://203.0.113.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '203.0.113.1')]);

            await h.supervisor.start();
            await h.settle();

            // The first close write fails; the retry is waiting out its delay when stop() runs.
            h.store.failCloses(1);
            h.client.connections[0]?.callbacks.onClose({ code: 1006, reason: 'abnormal' });
            await h.settle();
            expect(h.errors).toHaveLength(1);

            await h.supervisor.stop();
            await h.tick(2100);

            // The retry bailed instead of dialing a closing pool: the bulk shutdown write owns the row.
            expect(h.store.closes).toEqual([]);
            expect(h.errors).toHaveLength(1);
            expect(h.store.bulkCloses[1]).toMatchObject({ reason: 'observer_shutdown' });
        } finally {
            jest.useRealTimers();
        }
    });

    it('a flapping node escalates its backoff; a stable session resets it to base', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://203.0.113.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '203.0.113.1')]);

            await h.supervisor.start();
            await h.settle();
            expect(h.client.connectCalls).toHaveLength(1);

            // First immediate drop: cooldown from base (1000ms).
            h.client.connections[0]?.callbacks.onClose({ code: 1006, reason: 'abnormal' });
            await h.tick(1100);
            expect(h.client.connectCalls).toHaveLength(2);

            // Second immediate drop: the short-lived session escalates the cooldown to 2000ms.
            h.client.connections[1]?.callbacks.onClose({ code: 1006, reason: 'abnormal' });
            await h.tick(1100);
            expect(h.client.connectCalls).toHaveLength(2);
            await h.tick(1000);
            expect(h.client.connectCalls).toHaveLength(3);
            expect(h.eventsOf('stream_reconnect_scheduled')[1]).toMatchObject({ payload: { count: 2 } });

            // A session that outlives the stable threshold resets the schedule to base.
            await h.tick(61000);
            h.client.connections[2]?.callbacks.onClose({ code: 1006, reason: 'abnormal' });
            await h.tick(1100);
            expect(h.client.connectCalls).toHaveLength(4);
            expect(h.eventsOf('stream_reconnect_scheduled')[2]).toMatchObject({ payload: { count: 1 } });

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('a candidate dropped from the registry cancels pending attempts but keeps its open session', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://203.0.113.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('NACTIVE', '203.0.113.1'), candidate('NCOOL', '203.0.113.2')]);

            await h.supervisor.start();
            await h.settle();
            expect(h.health.connectedNodes()).toBe(1); // NCOOL failed, NACTIVE subscribed
            const callsBeforeDrop = h.client.connectCalls.length;

            for (let i = 0; i < 3; i++) {
                h.registry.applyCrawlSnapshot([]);
            }
            await h.tick(10000);

            // NCOOL never redials after leaving the registry. NACTIVE's session stays open.
            expect(h.client.connectCalls.length).toBe(callsBeforeDrop);
            expect(h.client.connections[0]?.closeCount).toBe(0);
            expect(h.health.connectedNodes()).toBe(1);

            await h.supervisor.stop();
            expect(h.client.connections[0]?.closeCount).toBe(1);
        } finally {
            jest.useRealTimers();
        }
    });

    it('a socket that dies while the session open is in flight is disconnected, not left a zombie', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://203.0.113.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '203.0.113.1')]);
            h.store.holdOpens();

            await h.supervisor.start();
            await h.settle();
            const connection = h.client.connections[0];
            if (connection === undefined) {
                throw new Error('expected a connection');
            }

            // The node drops the socket while openConnectionSession is still awaiting.
            connection.callbacks.onClose({ code: 1006, reason: 'abnormal' });
            h.store.releaseOpens();
            await h.settle();

            // The interval was closed, nothing stays counted connected, and the node cools down.
            expect(h.health.connectedNodes()).toBe(0);
            expect(h.store.closes).toEqual([{ sessionId: 1, reason: 'close', closeCode: 1006 }]);
            expect(h.eventsOf('stream_disconnected')).toHaveLength(1);

            // The candidate reconnects after the base backoff instead of going dark.
            await h.tick(1100);
            expect(h.store.opens).toHaveLength(2);
            expect(h.health.connectedNodes()).toBe(1);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('a registry drop that races the session open closes the just-inserted row', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://203.0.113.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '203.0.113.1')]);
            h.store.holdOpens();

            await h.supervisor.start();
            await h.settle();
            expect(h.store.opens).toHaveLength(1);

            // The candidate leaves the registry while the open is in flight: the reconcile scan
            // aborts the connecting attempt.
            for (let i = 0; i < 3; i++) {
                h.registry.applyCrawlSnapshot([]);
            }
            await h.tick(100);
            h.store.releaseOpens();
            await h.settle();

            // The socket closed and the freshly inserted session row was closed too, not leaked.
            expect(h.client.connections[0]?.closeCount).toBe(1);
            expect(h.store.closes).toEqual([{ sessionId: 1, reason: 'close', closeCode: null }]);
            expect(h.health.connectedNodes()).toBe(0);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('a preferred-IP change while connecting aborts the stale attempt and redials immediately', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://203.0.113.1:443', 'hang');
            h.client.script('wss://203.0.113.2:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '203.0.113.1')]);

            await h.supervisor.start();
            await h.settle();
            expect(h.client.connectCalls).toEqual(['wss://203.0.113.1:443']);

            h.registry.applyCrawlSnapshot([candidate('N1', '203.0.113.2')]);
            await h.tick(100);

            expect(h.client.connectCalls).toEqual(['wss://203.0.113.1:443', 'wss://203.0.113.2:443']);
            expect(h.health.connectedNodes()).toBe(1);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('a preferred-IP change resets the cooldown and clears the last-good endpoint hint', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness({ ports: [443, 80], backoffBaseMs: 600000 });
            h.client.script('wss://203.0.113.1:80', 'ok');
            h.client.script('wss://203.0.113.2:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '203.0.113.1')]);

            await h.supervisor.start();
            await h.settle();
            expect(h.client.connections[0]?.url).toBe('wss://203.0.113.1:80');

            // Drop the session: with a huge base backoff the node would stay dark for minutes.
            h.client.connections[0]?.callbacks.onClose({ code: 1000, reason: 'bye' });
            await h.settle();
            expect(h.health.connectedNodes()).toBe(0);

            // The next successful crawl reports a new preferred IP: due immediately, and the
            // stale last-good URL for the old IP is not dialed.
            h.registry.applyCrawlSnapshot([candidate('N1', '203.0.113.2')]);
            await h.tick(200);

            const redial = h.client.connectCalls.slice(2);
            expect(redial[0]).toBe('wss://203.0.113.2:443');
            expect(redial).not.toContain('wss://203.0.113.1:80');
            expect(h.health.connectedNodes()).toBe(1);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });
});
