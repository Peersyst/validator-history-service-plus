import { describe, expect, it, jest } from '@jest/globals';
import {
    parseNodeConnectionSessionId,
    parseNodePublicKey,
    Result,
    type ManifestObservation,
    type NodePublicKey,
} from '@vhs-plus/domain';
import { FactType, type Fact } from '@vhs-plus/facts';
import {
    StreamNetworkMismatchError,
    type StreamEndpointAdvertisement,
    type StreamEndpointCandidate,
    type StreamIdentityFailureReason,
    type XrplStreamClient,
    type XrplStreamConnectOutcome,
} from '@vhs-plus/xrpl';
import type { AgreedLedgerSnapshot } from '../../../src/runtime/agreed-ledger.ts';
import type { ErrorLogFields, LogFields, Logger } from '../../../src/runtime/logger.ts';
import { createStreamCandidateRegistry } from '../../../src/workers/streams/registry.ts';
import { createStreamHealth } from '../../../src/workers/streams/health.ts';
import { connectedNodesOf } from '../../support/stream-health.ts';
import { WriterQueueFullError } from '../../../src/writer/writer.ts';
import { createMessageDispatch } from '../../../src/workers/streams/dispatch.ts';
import { StreamSupervisor } from '../../../src/workers/streams/supervisor/supervisor.ts';
import { createValidationDeduper } from '../../../src/workers/streams/deduper.ts';
import { createLedgerQuorum } from '../../../src/workers/streams/ledger-quorum.ts';
import type { ValidationVerifier } from '../../../src/workers/streams/facts.ts';
import type { ManifestBackfill, SigningKeyResolver } from '../../../src/workers/streams/identity.ts';
import type { ManifestCacheSink } from '../../../src/workers/identity/accepted-manifest.ts';
import { SigningKeyResolverCache } from '../../../src/workers/identity/signing-key.ts';
import type { StreamStore } from '../../../src/workers/streams/store.ts';

// These supervisor tests craft synthetic validations with edited keys and ledger indices, which have
// no matching signed blob, so they stub verification. A real verifier decodes signingTime, amendments,
// and serverVersion from the signed blob. The raw envelope no longer carries those echoes, so the stub
// synthesizes the decoded values directly. signingTime is the captured fixture's signing time. The flag
// signals default to an omitted (null) signed set and are overridden per test. Real crypto is exercised
// in packages/xrpl.
const CAPTURED_SIGNING_TIME = 836253972;

function acceptingVerifierWith(
    signed: { readonly amendments?: readonly string[] | null; readonly serverVersion?: string | null } = {},
): ValidationVerifier {
    return (raw) =>
        Result.ok({
            signingPublicKey: raw.validationPublicKey,
            ledgerIndex: raw.ledgerIndex,
            ledgerHash: raw.ledgerHash.toUpperCase(),
            full: raw.full,
            signingTime: CAPTURED_SIGNING_TIME,
            amendments: signed.amendments ?? null,
            serverVersion: signed.serverVersion ?? null,
        });
}

const acceptingVerifier: ValidationVerifier = acceptingVerifierWith();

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

function capturedSigningKeys(): SigningKeyResolverCache {
    const cache = new SigningKeyResolverCache();
    cache.seed([
        {
            signingKey: capturedValidation.validation_public_key,
            masterKey: capturedValidation.master_key,
            seq: 2,
            domain: null,
            revoked: false,
            manifestHex: 'AA',
        },
    ]);
    return cache;
}

function candidate(
    node: string,
    ip: string,
    source: StreamEndpointCandidate['source'] = 'listed',
    advertisedEndpoints?: readonly StreamEndpointAdvertisement[],
): StreamEndpointCandidate {
    return { nodePublicKey: node as NodePublicKey, ip, source, advertisedEndpoints };
}

function canonicalNodeKey(fill: number): NodePublicKey {
    const result = parseNodePublicKey(Buffer.from(new Uint8Array(33).fill(fill)).toString('base64'));
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function fleetCandidates(count: number): StreamEndpointCandidate[] {
    const candidates: StreamEndpointCandidate[] = [];
    for (let i = 1; i <= count; i++) {
        candidates.push(candidate(`N${i}`, `45.55.10.${i}`));
    }
    return candidates;
}

function retryHistoryCandidates(count: number): StreamEndpointCandidate[] {
    return Array.from({ length: count }, (_, index) => {
        const thirdOctet = Math.floor(index / 250);
        const fourthOctet = (index % 250) + 1;
        return candidate(`NRETRY${index}`, `45.55.${thirdOctet}.${fourthOctet}`);
    });
}

function sid(value: number) {
    const result = parseNodeConnectionSessionId(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

type Behavior =
    | 'ok'
    | 'connect-failed'
    | 'subscribe-failed'
    | 'hang'
    | StreamIdentityFailureReason
    | { readonly kind: 'delayed-connect-failed'; readonly delayMs: number }
    | { readonly kind: 'network-mismatch'; readonly actualNetworkId: number };

interface FakeConnection {
    readonly url: string;
    closeCount: number;
    readonly callbacks: Parameters<XrplStreamClient['connect']>[0];
}

class FakeStreamClient implements XrplStreamClient {
    readonly connectCalls: string[] = [];
    readonly connections: FakeConnection[] = [];
    private readonly scripts = new Map<string, Behavior[]>();
    private readonly actualNodeKeys = new Map<string, NodePublicKey>();

    script(url: string, ...behaviors: Behavior[]): void {
        this.scripts.set(url, [...behaviors]);
    }

    identify(url: string, actualNodeKey: NodePublicKey): void {
        this.actualNodeKeys.set(url, actualNodeKey);
    }

    connect(args: Parameters<XrplStreamClient['connect']>[0]): Promise<XrplStreamConnectOutcome> {
        this.connectCalls.push(args.url);
        const script = this.scripts.get(args.url);
        let behavior: Behavior = 'connect-failed';
        if (script !== undefined && script.length > 0) {
            behavior = (script.length > 1 ? script.shift() : script[0]) ?? 'connect-failed';
        }
        if (behavior === 'connect-failed') {
            return Promise.resolve({ kind: 'connect-failed', error: new Error('connect refused') });
        }
        if (behavior === 'subscribe-failed') {
            return Promise.resolve({
                kind: 'subscribe-failed',
                reason: 'rejected',
                error: new Error('subscribe rejected'),
            });
        }
        if (behavior === 'hang') {
            return new Promise((resolve) => {
                args.signal.addEventListener(
                    'abort',
                    () => resolve({ kind: 'connect-failed', error: new Error('stream connect aborted') }),
                    { once: true },
                );
            });
        }
        if (typeof behavior === 'object' && behavior.kind === 'delayed-connect-failed') {
            return new Promise((resolve) => {
                const onAbort = () => {
                    clearTimeout(timer);
                    resolve({ kind: 'connect-failed', error: new Error('stream connect aborted') });
                };
                const timer = setTimeout(() => {
                    args.signal.removeEventListener('abort', onAbort);
                    resolve({ kind: 'connect-failed', error: new Error('connect refused') });
                }, behavior.delayMs);
                args.signal.addEventListener('abort', onAbort, { once: true });
            });
        }
        if (typeof behavior === 'object') {
            const expectedNetworkId = args.expectedNetworkId;
            if (expectedNetworkId === null) {
                throw new Error('network mismatch test behavior requires an expected network id');
            }
            return Promise.resolve({
                kind: 'network-mismatch',
                expectedNetworkId,
                actualNetworkId: behavior.actualNetworkId,
                error: new StreamNetworkMismatchError(expectedNetworkId, behavior.actualNetworkId),
            });
        }
        if (behavior !== 'ok') {
            return Promise.resolve({ kind: 'identity-failed', reason: behavior, error: new Error(behavior) });
        }
        const actualNodeKey = this.actualNodeKeys.get(args.url);
        if (actualNodeKey !== undefined && actualNodeKey !== args.expectedNodeKey) {
            return Promise.resolve({
                kind: 'identity-failed',
                reason: 'node_identity_mismatch',
                error: new Error('node identity mismatch'),
            });
        }
        const connection: FakeConnection = { url: args.url, closeCount: 0, callbacks: args };
        this.connections.push(connection);
        return Promise.resolve({
            kind: 'connected',
            stream: {
                url: args.url,
                close: () => {
                    connection.closeCount++;
                },
            },
        });
    }
}

function connectionFor(client: FakeStreamClient, ip: string): FakeConnection {
    const conn = client.connections.find((c) => c.url === `wss://${ip}:443`);
    if (conn === undefined) {
        throw new Error(`expected a connection for ${ip}`);
    }
    return conn;
}

class FakeStoreError extends Error {
    readonly _tag = 'FakeStoreFailure' as const;
}

function makeFakeStore() {
    let nextId = 1;
    let failOpens = 0;
    let throwOpens = 0;
    let failCloses = 0;
    let failBulkCloses = 0;
    let failAbortCloses = 0;
    let supersedeNext = false;
    let holdOpens = false;
    let holdCloses = false;
    let rejectClosesAfterHold = false;
    const pendingOpens: Array<() => void> = [];
    const pendingCloses: Array<() => void> = [];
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
        async openConnectionSession(start, opts) {
            opens.push({ endpointUrl: start.endpointUrl });
            if (throwOpens > 0) {
                throwOpens--;
                throw new FakeStoreError('open threw');
            }
            if (holdOpens) {
                await new Promise<void>((resolve) => pendingOpens.push(resolve));
            }
            if (failOpens > 0) {
                failOpens--;
                return Result.err(new FakeStoreError('open failed'));
            }
            const sessionId = sid(nextId++);
            const superseded = supersedeNext ? sid(999) : null;
            supersedeNext = false;
            // Model the store's close-on-abort workflow: an attempt aborted by the time the row is
            // inserted has that row closed here, as one operation, so a late abort never leaks an open
            // row for the supervisor to chase down with a detached close.
            if (opts?.signal?.aborted) {
                if (failAbortCloses > 0) {
                    failAbortCloses--;
                    return Result.err(new FakeStoreError('abort-compensating close failed'));
                }
                closes.push({ sessionId, reason: 'close', closeCode: null });
                return Result.ok({ sessionId, supersededSessionId: superseded, closedOnAbort: true });
            }
            return Result.ok({ sessionId, supersededSessionId: superseded, closedOnAbort: false });
        },
        async closeConnectionSession(close) {
            if (holdCloses) {
                await new Promise<void>((resolve) => pendingCloses.push(resolve));
                if (rejectClosesAfterHold) {
                    throw new FakeStoreError('close threw after release');
                }
            }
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
        throwNextOpen: () => {
            throwOpens++;
        },
        failCloses: (count: number) => {
            failCloses = count;
        },
        failNextBulkClose: () => {
            failBulkCloses++;
        },
        failNextAbortClose: () => {
            failAbortCloses++;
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
        holdCloses: (opts: { readonly thenReject?: boolean } = {}) => {
            holdCloses = true;
            rejectClosesAfterHold = opts.thenReject ?? false;
        },
        releaseCloses: () => {
            holdCloses = false;
            for (const release of pendingCloses.splice(0)) {
                release();
            }
        },
    };
}

function harness(
    options: {
        readonly ports?: readonly number[];
        readonly protocols?: readonly ('wss' | 'ws')[];
        readonly backoffBaseMs?: number;
        readonly reconcileIntervalMs?: number;
        readonly connectConcurrency?: number;
        readonly expectedNetworkId?: number | null;
        readonly validationMaxLedgerLag?: number;
        readonly validationHotWindowLedgers?: number;
        readonly signingKeys?: SigningKeyResolver & ManifestCacheSink;
        readonly manifestBackfill?: ManifestBackfill;
        readonly verifyValidation?: ValidationVerifier;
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
    const agreedLedgerReports: AgreedLedgerSnapshot[] = [];
    let agreedLedgerClears = 0;
    const warns: LogFields[] = [];
    const errors: ErrorLogFields[] = [];
    let enqueueError: Error | null = null;
    let enqueueErrorForTable: { readonly factType: Fact['factType']; readonly error: Error } | null = null;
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
    const writer = {
        enqueue: (fact: Fact) => {
            if (enqueueErrorForTable !== null && enqueueErrorForTable.factType === fact.factType) {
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
    };
    const ledgerQuorum = createLedgerQuorum({ hotWindowLedgers: options.validationHotWindowLedgers ?? 1024 });
    const agreedLedger = {
        reportAgreedLedger: (snapshot: AgreedLedgerSnapshot) => {
            agreedLedgerReports.push(snapshot);
        },
        clearAgreedLedger: () => {
            agreedLedgerClears++;
        },
    };
    const { expectedNetworkId = 0 } = options;
    const messageDispatch = createMessageDispatch({
        writer,
        health,
        deduper: createValidationDeduper(),
        ledgerQuorum,
        agreedLedger,
        logger,
        expectedNetworkId,
        validationMaxLedgerLag: options.validationMaxLedgerLag ?? 256,
        signingKeys: options.signingKeys ?? capturedSigningKeys(),
        manifestBackfill: options.manifestBackfill ?? { enqueue: () => false },
        verifyValidation: options.verifyValidation ?? acceptingVerifier,
    });
    const reconcileIntervalMs = options.reconcileIntervalMs ?? 100;
    const supervisor = new StreamSupervisor({
        writer,
        store: storeFake.store,
        candidates: registry,
        client,
        health,
        messageDispatch,
        ledgerQuorum,
        agreedLedger,
        logger,
        now: () => new Date(clock.ms),
        endpointDefaults: { protocols: options.protocols ?? ['wss'], ports: options.ports ?? [443] },
        expectedNetworkId,
        attemptBackoffBaseMs: options.backoffBaseMs ?? 1000,
        attemptBackoffMaxMs: 4000,
        reconcileIntervalMs,
        connectConcurrency: options.connectConcurrency ?? 25,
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

    // Advance time while pumping a periodic stream message into the given connection, so a
    // session the test needs to stay healthy is not torn down by the stale-liveness sweep.
    const tickAlive = async (ms: number, connection: FakeConnection | undefined): Promise<void> => {
        let remaining = ms;
        while (remaining > 0) {
            const step = Math.min(remaining, 20_000);
            await tick(step);
            connection?.callbacks.onMessage(capturedLedgerClosed);
            await settle();
            remaining -= step;
        }
    };

    const eventsOf = (kind: string) => facts.filter((f) => f.factType === 'collector_event' && f.payload.kind === kind);

    return {
        supervisor,
        client,
        store: storeFake,
        registry,
        health,
        facts,
        agreedLedgerReports,
        agreedLedgerClears: () => agreedLedgerClears,
        warns,
        errors,
        settle,
        tick,
        tickAlive,
        eventsOf,
        throwOnNextEnqueue: (error: Error) => {
            enqueueError = error;
        },
        throwOnTableEnqueue: (factType: Fact['factType'], error: Error) => {
            enqueueErrorForTable = { factType, error };
        },
    };
}

function networkMismatchQueueFullError(): WriterQueueFullError {
    return new WriterQueueFullError({
        factType: FactType.streamNetworkMismatch,
        shape: 'changelog',
        queuedFacts: 1,
        maxBufferedFacts: 1,
    });
}

function manifestQueueFullError(): WriterQueueFullError {
    return new WriterQueueFullError({
        factType: FactType.manifest,
        shape: 'changelog',
        queuedFacts: 1,
        maxBufferedFacts: 1,
    });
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
            expect(h.agreedLedgerClears()).toBe(1);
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
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

            await h.supervisor.start();
            await h.settle();

            expect(h.store.opens).toEqual([{ endpointUrl: 'wss://45.55.10.1:443' }]);
            expect(h.client.connections[0]?.callbacks.expectedNodeKey).toBe('N1');
            expect(connectedNodesOf(h.health)).toBe(1);
            expect(h.eventsOf('stream_subscribed')).toHaveLength(1);
            // The attempt succeeded, so no failure diagnostics were written.
            expect(h.eventsOf('stream_connect_failed')).toHaveLength(0);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('rejects a server_info network mismatch before opening a session and enqueues one changelog fact', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness({ expectedNetworkId: 0 });
            const url = 'wss://45.55.10.1:443';
            h.client.script(url, { kind: 'network-mismatch', actualNetworkId: 1 });
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

            await h.supervisor.start();
            await h.settle();

            expect(h.store.opens).toHaveLength(0);
            expect(connectedNodesOf(h.health)).toBe(0);
            expect(h.facts.filter((fact) => fact.factType === FactType.streamNetworkMismatch)).toEqual([
                {
                    factType: FactType.streamNetworkMismatch,
                    payload: {
                        nodePublicKey: 'N1',
                        endpointUrl: url,
                        expectedNetworkId: 0,
                        actualNetworkId: 1,
                        observedAt: new Date('2026-07-01T00:00:00.000Z'),
                        recentUntil: new Date('2026-07-01T00:00:08.100Z'),
                    },
                },
            ]);
            expect(h.eventsOf('stream_message_rejected')).toHaveLength(0);
            expect(h.eventsOf('stream_connect_failed')).toHaveLength(0);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('preserves mismatch detection time while another endpoint attempt is still pending', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness({ expectedNetworkId: 0, ports: [6006, 51233] });
            const mismatchedUrl = 'wss://45.55.10.1:6006';
            const delayedUrl = 'wss://45.55.10.1:51233';
            h.client.script(mismatchedUrl, { kind: 'network-mismatch', actualNetworkId: 1 });
            h.client.script(delayedUrl, { kind: 'delayed-connect-failed', delayMs: 1000 });
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

            await h.supervisor.start();
            await h.settle();

            expect(h.facts.filter((fact) => fact.factType === FactType.streamNetworkMismatch)).toHaveLength(0);

            await h.tick(1000);

            expect(h.facts.filter((fact) => fact.factType === FactType.streamNetworkMismatch)).toEqual([
                {
                    factType: FactType.streamNetworkMismatch,
                    payload: {
                        nodePublicKey: 'N1',
                        endpointUrl: mismatchedUrl,
                        expectedNetworkId: 0,
                        actualNetworkId: 1,
                        observedAt: new Date('2026-07-01T00:00:00.000Z'),
                        recentUntil: new Date('2026-07-01T00:00:08.100Z'),
                    },
                },
            ]);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('does not activate a raced valid endpoint when durable mismatch enqueue is rejected', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness({ expectedNetworkId: 0, ports: [6006, 51233] });
            const mismatchedUrl = 'wss://45.55.10.1:6006';
            const matchingUrl = 'wss://45.55.10.1:51233';
            h.client.script(mismatchedUrl, { kind: 'network-mismatch', actualNetworkId: 1 });
            h.client.script(matchingUrl, 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);
            h.throwOnTableEnqueue(FactType.streamNetworkMismatch, networkMismatchQueueFullError());

            await h.supervisor.start();
            await h.settle();

            expect(h.store.opens).toHaveLength(0);
            expect(connectedNodesOf(h.health)).toBe(0);
            expect(h.client.connections.find((connection) => connection.url === matchingUrl)?.closeCount).toBe(1);
            expect(h.facts.filter((fact) => fact.factType === FactType.streamNetworkMismatch)).toHaveLength(0);
            expect(h.errors).toEqual([expect.objectContaining({ module: 'streams', data: { node: 'N1' } })]);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('tears down after the first wrong-network frame when server_info omitted network id', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness({ expectedNetworkId: 0 });
            const url = 'wss://45.55.10.1:443';
            h.client.script(url, 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);
            h.store.holdOpens();

            await h.supervisor.start();
            await h.settle();
            const connection = h.client.connections[0];
            if (connection === undefined) throw new Error('expected subscribed connection');

            connection.callbacks.onMessage({ ...capturedLedgerClosed, network_id: 1 });
            expect(h.facts.filter((fact) => fact.factType === FactType.streamNetworkMismatch)).toHaveLength(0);
            h.store.releaseOpens();
            await h.settle();

            expect(connection.closeCount).toBe(1);
            expect(connectedNodesOf(h.health)).toBe(0);
            expect(h.store.closes).toEqual([expect.objectContaining({ reason: 'network_mismatch', closeCode: null })]);
            expect(h.facts.filter((fact) => fact.factType === FactType.streamNetworkMismatch)).toHaveLength(1);
            expect(h.errors).toHaveLength(0);
            expect(h.eventsOf('stream_message_rejected')).toHaveLength(0);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('rejects a wrong-network frame that arrives behind a buffered frame before activation', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness({ expectedNetworkId: 0 });
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);
            h.store.holdOpens();

            await h.supervisor.start();
            await h.settle();
            const connection = h.client.connections[0];
            if (connection === undefined) throw new Error('expected subscribed connection');

            // The ordinary frame fills the single-frame buffer, then the wrong-network frame arrives
            // behind it and must still reject the endpoint before it ever goes active.
            connection.callbacks.onMessage(signedManifest);
            connection.callbacks.onMessage({ ...capturedLedgerClosed, network_id: 1 });
            connection.callbacks.onMessage({ ...capturedLedgerClosed, network_id: 1 });
            expect(h.facts).toHaveLength(0);

            h.store.releaseOpens();
            await h.settle();

            expect(connectedNodesOf(h.health)).toBe(0);
            expect(connection.closeCount).toBe(1);
            expect(h.facts.filter((fact) => fact.factType === FactType.streamNetworkMismatch)).toHaveLength(1);
            expect(h.store.closes).toEqual([expect.objectContaining({ reason: 'network_mismatch', closeCode: null })]);
            // The buffered ordinary frame is never dispatched on the rejected path.
            expect(h.facts.filter((fact) => fact.factType === FactType.manifest)).toHaveLength(0);
            expect(h.eventsOf('stream_subscribed')).toHaveLength(0);
            expect(h.eventsOf('stream_connect_failed')).toHaveLength(0);
            expect(h.errors).toHaveLength(0);

            // The candidate cools down and retries rather than staying stuck in connecting.
            await h.tick(1100);
            expect(h.store.opens).toHaveLength(2);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('keeps a foreign-network session active when network filtering is disabled', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness({ expectedNetworkId: null });
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

            await h.supervisor.start();
            await h.settle();
            const connection = h.client.connections[0];
            if (connection === undefined) throw new Error('expected subscribed connection');

            connection.callbacks.onMessage({ ...capturedLedgerClosed, network_id: 1 });
            connection.callbacks.onMessage({ ...capturedValidation, network_id: 1 });
            await h.settle();

            expect(connectedNodesOf(h.health)).toBe(1);
            expect(connection.closeCount).toBe(0);
            expect(h.facts.filter((fact) => fact.factType === FactType.streamNetworkMismatch)).toHaveLength(0);
            expect(h.store.closes).toHaveLength(0);
            expect(h.eventsOf('stream_disconnected')).toHaveLength(0);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('still tears down and logs when fallback mismatch enqueue is rejected', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness({ expectedNetworkId: 0 });
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

            await h.supervisor.start();
            await h.settle();
            const connection = h.client.connections[0];
            if (connection === undefined) throw new Error('expected active connection');
            h.throwOnTableEnqueue(FactType.streamNetworkMismatch, networkMismatchQueueFullError());

            connection.callbacks.onMessage({ ...capturedLedgerClosed, network_id: 1 });
            await h.settle();

            expect(connection.closeCount).toBe(1);
            expect(connectedNodesOf(h.health)).toBe(0);
            expect(h.facts.filter((fact) => fact.factType === FactType.streamNetworkMismatch)).toHaveLength(0);
            expect(h.errors).toEqual([expect.objectContaining({ module: 'streams', data: { node: 'N1' } })]);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('allows only the crawl claim matching one actual server identity to become active', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            const actualNodeKey = canonicalNodeKey(2);
            const falseClaim = canonicalNodeKey(3);
            const url = 'wss://45.55.10.1:443';
            h.client.script(url, 'ok');
            h.client.identify(url, actualNodeKey);
            h.registry.applyCrawlSnapshot([
                { nodePublicKey: actualNodeKey, ip: '45.55.10.1', source: 'direct' },
                { nodePublicKey: falseClaim, ip: '45.55.10.1', source: 'listed' },
            ]);

            await h.supervisor.start();
            await h.settle();

            expect(h.client.connectCalls).toEqual([url, url]);
            expect(h.store.opens).toEqual([{ endpointUrl: url }]);
            expect(connectedNodesOf(h.health)).toBe(1);
            expect(h.eventsOf('stream_subscribed')).toHaveLength(1);
            expect(h.eventsOf('stream_connect_failed')).toEqual([
                expect.objectContaining({
                    payload: expect.objectContaining({
                        subject: falseClaim,
                        reason: 'node_identity_mismatch',
                        count: 1,
                    }),
                }),
            ]);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('a DB session open failure closes the subscribed socket, counts nothing connected, and cools down', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);
            h.store.failNextOpen();

            await h.supervisor.start();
            await h.settle();

            expect(h.client.connections[0]?.closeCount).toBe(1);
            expect(connectedNodesOf(h.health)).toBe(0);
            expect(h.eventsOf('stream_connect_failed')[0]).toMatchObject({
                payload: { reason: 'session_open_failed', count: 1 },
            });

            // The failed attempt backs off, then reconnects and succeeds.
            await h.tick(1100);
            expect(h.store.opens).toHaveLength(2);
            expect(connectedNodesOf(h.health)).toBe(1);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('retries after an attempt escapes its error handling while still connecting', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);
            h.store.throwNextOpen();

            await h.supervisor.start();
            await h.settle();

            expect(h.store.opens).toHaveLength(1);
            expect(h.errors).toEqual([expect.objectContaining({ module: 'streams', data: { node: 'N1' } })]);

            await h.tick(1100);
            expect(h.store.opens).toHaveLength(2);
            expect(connectedNodesOf(h.health)).toBe(1);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('logs a warning and emits stream_session_superseded when the open supersedes a stale row', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);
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

    it('buffers the first message between subscribe success and DB session insert', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);
            h.store.holdOpens();

            await h.supervisor.start();
            await h.settle();
            const connection = h.client.connections[0];
            if (connection === undefined) {
                throw new Error('expected a connection');
            }

            // Subscribe succeeded but the session row is not inserted yet: preserve the first frame
            // without dispatching it before the durable session exists.
            connection.callbacks.onMessage(signedManifest);
            expect(h.facts).toHaveLength(0);

            h.store.releaseOpens();
            await h.settle();

            expect(h.facts.filter((f) => f.factType === 'manifest')).toHaveLength(1);
            expect(h.eventsOf('stream_message_rejected')).toHaveLength(0);
            // The health tracker saw the dispatched manifest message.
            expect(h.health.snapshot({ observedAt: new Date(), version: 'v' }).manifestsStreamLastMsg).not.toBeNull();

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('forwards active stream ledger quorum updates to the agreed ledger state', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.client.script('wss://45.55.10.2:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1'), candidate('N2', '45.55.10.2')]);

            await h.supervisor.start();
            await h.settle();
            const first = connectionFor(h.client, '45.55.10.1');
            const second = connectionFor(h.client, '45.55.10.2');

            first.callbacks.onMessage(capturedLedgerClosed);
            expect(h.agreedLedgerReports).toEqual([]);

            second.callbacks.onMessage(capturedLedgerClosed);

            expect(h.agreedLedgerReports).toEqual([
                { ledgerIndex: capturedLedgerClosed.ledger_index, observedAt: new Date('2026-07-01T00:00:00.000Z') },
            ]);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('does not advance the agreed ledger state from a disconnected lower reporter eviction', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness({ validationMaxLedgerLag: 256 });
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.client.script('wss://45.55.10.2:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1'), candidate('N2', '45.55.10.2')]);

            await h.supervisor.start();
            await h.settle();
            const lower = connectionFor(h.client, '45.55.10.1');
            const higher = connectionFor(h.client, '45.55.10.2');

            const base = capturedLedgerClosed.ledger_index;
            const farFuture = base + 5_000;
            lower.callbacks.onMessage({ ...capturedLedgerClosed, ledger_index: base });
            higher.callbacks.onMessage({ ...capturedLedgerClosed, ledger_index: farFuture });
            expect(h.agreedLedgerReports.map((report) => report.ledgerIndex)).toEqual([base]);
            h.agreedLedgerReports.length = 0;

            lower.callbacks.onClose({ code: 1006, reason: 'abnormal' });
            await h.settle();

            expect(h.agreedLedgerReports).toEqual([]);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('a lone liar among honest reporters writes no ledger fact and does not move the watermark', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness({ validationMaxLedgerLag: 256 });
            const candidates = fleetCandidates(11); // eleven reporters => k = max(2, ceil(11 * 0.1)) = 2
            for (const c of candidates) {
                h.client.script(`wss://${c.ip}:443`, 'ok');
            }
            h.registry.applyCrawlSnapshot(candidates);

            await h.supervisor.start();
            await h.settle();
            expect(h.client.connections).toHaveLength(11);

            // All eleven honest nodes report the real index: the k-th highest is the agreed index.
            for (const c of candidates) {
                connectionFor(h.client, c.ip).callbacks.onMessage(capturedLedgerClosed);
            }
            const honestLedgerFacts = h.facts.filter((f) => f.factType === 'ledger_branch').length;
            expect(honestLedgerFacts).toBe(1);

            // One node lies ten million ledgers ahead. A single far value is never the second highest, so
            // the watermark stays at the agreed index and no ledger fact carries the fake index.
            const fakeIndex = capturedLedgerClosed.ledger_index + 10_000_000;
            connectionFor(h.client, '45.55.10.1').callbacks.onMessage({
                ...capturedLedgerClosed,
                ledger_index: fakeIndex,
            });

            expect(h.facts.filter((f) => f.factType === 'ledger_branch')).toHaveLength(honestLedgerFacts);
            expect(
                h.facts.filter((f) => f.factType === 'ledger_branch' && f.payload.ledgerIndex === fakeIndex),
            ).toHaveLength(0);

            // The watermark was never poisoned, so a validation at the real index still clears the cutoff.
            connectionFor(h.client, '45.55.10.2').callbacks.onMessage(capturedValidation);
            expect(h.facts.filter((f) => f.factType === 'validation')).toHaveLength(1);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('advances the watermark on a large gap only once a second node corroborates the far index', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness({ validationMaxLedgerLag: 256 });
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.client.script('wss://45.55.10.2:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1'), candidate('N2', '45.55.10.2')]);

            await h.supervisor.start();
            await h.settle();
            const first = connectionFor(h.client, '45.55.10.1');
            const second = connectionFor(h.client, '45.55.10.2');

            // Both nodes report the index: with two reporters k = 2 and the watermark settles at the agreed index.
            first.callbacks.onMessage(capturedLedgerClosed);
            second.callbacks.onMessage(capturedLedgerClosed);
            expect(h.facts.filter((f) => f.factType === 'ledger_branch')).toHaveLength(1);

            // A real stall then jump. The first far-future report is uncorroborated: no ledger fact, and
            // the watermark stays at the agreed index because the far value is only the single highest.
            const gap = capturedLedgerClosed.ledger_index + 5_000;
            first.callbacks.onMessage({ ...capturedLedgerClosed, ledger_index: gap });
            expect(h.facts.filter((f) => f.factType === 'ledger_branch' && f.payload.ledgerIndex === gap)).toHaveLength(
                0,
            );

            // The second node corroborates the same far index: k = 2 is met, the far index becomes the
            // second highest, so the watermark advances and the ledger fact is written. No gap-specific
            // logic, just the order statistic moving.
            second.callbacks.onMessage({ ...capturedLedgerClosed, ledger_index: gap });
            expect(h.facts.filter((f) => f.factType === 'ledger_branch' && f.payload.ledgerIndex === gap)).toHaveLength(
                1,
            );

            // The watermark advanced past the old index, so a validation back at the old index is now stale.
            first.callbacks.onMessage(capturedValidation);
            expect(h.facts.filter((f) => f.factType === 'validation')).toHaveLength(0);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('with two reporters a new index needs a second copy before its fact is written and freshness marks', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness({ validationMaxLedgerLag: 256 });
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.client.script('wss://45.55.10.2:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1'), candidate('N2', '45.55.10.2')]);

            await h.supervisor.start();
            await h.settle();
            const first = connectionFor(h.client, '45.55.10.1');
            const second = connectionFor(h.client, '45.55.10.2');

            // Establish a two-reporter quorum at the base index.
            const base = capturedLedgerClosed.ledger_index;
            first.callbacks.onMessage({ ...capturedLedgerClosed, ledger_index: base });
            second.callbacks.onMessage({ ...capturedLedgerClosed, ledger_index: base });
            expect(h.facts.filter((f) => f.factType === 'ledger_branch')).toHaveLength(1);
            const freshAtBase = h.health.snapshot({ observedAt: new Date(), version: 'v' }).ledgerStreamLastMsg;
            expect(freshAtBase).not.toBeNull();

            // Advance the clock so a later freshness mark is distinguishable from the base mark.
            await h.tick(1000);

            const next = base + 1;
            // First copy of the new index: k = 2 not yet met, so no ledger fact and freshness does not move.
            first.callbacks.onMessage({ ...capturedLedgerClosed, ledger_index: next });
            expect(
                h.facts.filter((f) => f.factType === 'ledger_branch' && f.payload.ledgerIndex === next),
            ).toHaveLength(0);
            expect(h.health.snapshot({ observedAt: new Date(), version: 'v' }).ledgerStreamLastMsg?.getTime()).toBe(
                freshAtBase?.getTime(),
            );

            // Second copy corroborates: the ledger fact is written and freshness advances to now.
            second.callbacks.onMessage({ ...capturedLedgerClosed, ledger_index: next });
            expect(
                h.facts.filter((f) => f.factType === 'ledger_branch' && f.payload.ledgerIndex === next),
            ).toHaveLength(1);
            const freshAtNext = h.health.snapshot({ observedAt: new Date(), version: 'v' }).ledgerStreamLastMsg;
            expect(freshAtNext?.getTime() ?? 0).toBeGreaterThan(freshAtBase?.getTime() ?? 0);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('evicts a disconnected far-future liar so its report no longer corroborates', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness({ validationMaxLedgerLag: 256 });
            const candidates = fleetCandidates(3);
            for (const c of candidates) {
                h.client.script(`wss://${c.ip}:443`, 'ok');
            }
            h.registry.applyCrawlSnapshot(candidates);

            await h.supervisor.start();
            await h.settle();
            const honest = connectionFor(h.client, '45.55.10.1');
            const liar = connectionFor(h.client, '45.55.10.2');
            const fresh = connectionFor(h.client, '45.55.10.3');

            honest.callbacks.onMessage(capturedLedgerClosed); // initializes index progress without hash confirmation
            expect(h.facts.filter((f) => f.factType === 'ledger_branch')).toHaveLength(0);

            // The liar reports far future. With two reporters k = 2 keeps the watermark at the agreed index.
            const fakeIndex = capturedLedgerClosed.ledger_index + 10_000_000;
            liar.callbacks.onMessage({ ...capturedLedgerClosed, ledger_index: fakeIndex });
            expect(
                h.facts.filter((f) => f.factType === 'ledger_branch' && f.payload.ledgerIndex === fakeIndex),
            ).toHaveLength(0);

            // The liar disconnects: its far report is evicted from the quorum.
            liar.callbacks.onClose({ code: 1006, reason: 'abnormal' });
            await h.settle();

            // A fresh node now reports the same far index. Had the disconnected liar's report survived,
            // two far reports would corroborate and move the watermark. Because it was evicted, k = 2
            // still resolves to the honest agreed index and the far index is never written.
            fresh.callbacks.onMessage({ ...capturedLedgerClosed, ledger_index: fakeIndex });
            expect(
                h.facts.filter((f) => f.factType === 'ledger_branch' && f.payload.ledgerIndex === fakeIndex),
            ).toHaveLength(0);

            // The watermark is still the honest agreed index, so a validation at the agreed index ingests.
            honest.callbacks.onMessage(capturedValidation);
            expect(h.facts.filter((f) => f.factType === 'validation')).toHaveLength(1);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('a throwing dispatch is caught and logged; the socket and later messages survive', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

            await h.supervisor.start();
            await h.settle();
            const connection = h.client.connections[0];
            if (connection === undefined) {
                throw new Error('expected a connection');
            }

            h.throwOnNextEnqueue(new Error('writer queue is full'));
            expect(() => connection.callbacks.onMessage('not json {')).not.toThrow();
            expect(h.errors.length).toBeGreaterThan(0);
            expect(connectedNodesOf(h.health)).toBe(1);

            connection.callbacks.onMessage('not json {');
            expect(h.eventsOf('stream_message_rejected')).toHaveLength(1);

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
            const signingKeys: SigningKeyResolver & ManifestCacheSink = {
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
                    if (fact.factType === 'manifest') {
                        rejectedManifestEnqueue = true;
                    }
                },
            });
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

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
            expect(connectedNodesOf(h.health)).toBe(1);

            connection.callbacks.onMessage(capturedLedgerClosed);
            expect(h.facts.filter((f) => f.factType === 'ledger_branch')).toHaveLength(0);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('applies an accepted verified manifest even when a later fact in the message hits backpressure', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const applied: ManifestObservation[] = [];
            const signingKeys: SigningKeyResolver & ManifestCacheSink = {
                resolve: () => null,
                applyManifest: (manifest) => {
                    applied.push(manifest);
                },
            };
            // The signed blob decodes the server version the fixture declares, so the pre-flag full
            // validation yields a validator_status fact.
            const h = harness({
                signingKeys,
                verifyValidation: acceptingVerifierWith({ serverVersion: '1745990418282389504' }),
            });
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

            await h.supervisor.start();
            await h.settle();
            const connection = h.client.connections[0];
            if (connection === undefined) {
                throw new Error('expected a connection');
            }

            // Corroborate an agreed index at the pre-flag index so the hot-window guard admits the validation.
            connection.callbacks.onMessage({ ...capturedLedgerClosed, ledger_index: 255 });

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
                FactType.validatorStatus,
                new WriterQueueFullError({
                    factType: FactType.validatorStatus,
                    shape: 'changelog',
                    queuedFacts: 1,
                    maxBufferedFacts: 1,
                }),
            );
            expect(() => connection.callbacks.onMessage(preFlagValidationWithManifest)).not.toThrow();

            // The writer accepted the manifest fact before the later throw, so the cache is warmed.
            expect(h.facts.filter((f) => f.factType === 'validation')).toHaveLength(1);
            expect(h.facts.filter((f) => f.factType === 'manifest')).toHaveLength(1);
            expect(h.facts.filter((f) => f.factType === 'validator_status')).toHaveLength(0);
            expect(applied).toHaveLength(1);
            expect(applied[0]).toMatchObject({
                masterKey: signedManifestFixture.masterKey,
                signingKey: signedManifestFixture.signingKey,
            });
            expect(h.errors.length).toBeGreaterThan(0);
            expect(connectedNodesOf(h.health)).toBe(1);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('never starts a second attempt for a node that is connecting, and backs off exponentially to the cap', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://45.55.10.9:443', 'hang');
            h.registry.applyCrawlSnapshot([candidate('NHANG', '45.55.10.9')]);
            await h.supervisor.start();
            await h.settle();
            expect(h.client.connectCalls).toHaveLength(1);
            await h.tick(500);
            expect(h.client.connectCalls).toHaveLength(1); // still connecting: reconcile never touches it
            await h.supervisor.stop();

            // Fresh harness for the backoff schedule: failures at 1s, then 2s, then 4s (the cap).
            const h2 = harness();
            h2.registry.applyCrawlSnapshot([candidate('NDOWN', '45.55.10.1')]);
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

            // Failure events record only the backoff ramp (failures 1 and 2 here). Attempts 3 and 4
            // run at the 4000ms cap: they still dial (connectCalls reached 4) but write no event,
            // so a candidate with no public WebSocket cannot restate the same failure forever.
            expect(h2.eventsOf('stream_connect_failed')).toHaveLength(2);
            expect(h2.eventsOf('stream_connect_failed')[0]).toMatchObject({
                payload: { subject: 'NDOWN', reason: 'all_endpoints_failed', count: 1 },
            });

            await h2.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('races two prioritized endpoints, cancels the loser, and opens only one session per node', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness({ protocols: ['wss', 'ws'], ports: [443, 6006, 51233] });
            h.client.script('wss://45.55.10.9:51233', 'ok');
            h.client.script('wss://45.55.10.9:6006', 'ok');
            h.registry.applyCrawlSnapshot([candidate('NRACE', '45.55.10.9')]);

            await h.supervisor.start();
            await h.settle();

            expect(h.client.connectCalls).toEqual(['wss://45.55.10.9:51233', 'wss://45.55.10.9:6006']);
            expect(h.store.opens).toHaveLength(1);
            expect(h.store.opens[0]).toEqual({ endpointUrl: 'wss://45.55.10.9:51233' });
            expect(h.client.connections).toHaveLength(2);
            expect(h.client.connections.find((connection) => connection.url.endsWith(':6006'))?.closeCount).toBe(1);
            expect(connectedNodesOf(h.health)).toBe(1);
            expect(h.eventsOf('stream_subscribed')).toHaveLength(1);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('surveys secure fast endpoints before plaintext fallbacks', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness({ protocols: ['wss', 'ws'], ports: [443, 6005, 6006, 51233] });
            h.client.script('wss://45.55.10.9:51233', 'ok');
            h.registry.applyCrawlSnapshot([candidate('NFALLBACK', '45.55.10.9')]);

            await h.supervisor.start();
            await h.settle();

            expect(h.client.connectCalls).toEqual(['wss://45.55.10.9:51233', 'wss://45.55.10.9:6006']);
            expect(connectedNodesOf(h.health)).toBe(1);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('ignores a plaintext direct advertisement when only wss is enabled', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness({ protocols: ['wss'], ports: [443] });
            h.client.script('wss://45.55.10.9:443', 'ok');
            h.registry.applyCrawlSnapshot([
                candidate('NADVERTISED', '45.55.10.9', 'direct', [
                    { scheme: 'wss', port: 8443 },
                    { scheme: 'ws', port: 6006 },
                ]),
            ]);

            await h.supervisor.start();
            await h.settle();

            expect(h.client.connectCalls).toEqual(['wss://45.55.10.9:8443', 'wss://45.55.10.9:443']);
            expect(h.store.opens).toEqual([{ endpointUrl: 'wss://45.55.10.9:443' }]);
            expect(connectedNodesOf(h.health)).toBe(1);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('prioritizes a secure direct advertisement over an earlier plaintext advertisement', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness({ protocols: ['wss', 'ws'], ports: [443] });
            h.client.script('wss://45.55.10.9:8443', 'ok');
            h.registry.applyCrawlSnapshot([
                candidate('NADVERTISED', '45.55.10.9', 'direct', [
                    { scheme: 'ws', port: 6006 },
                    { scheme: 'wss', port: 8443 },
                ]),
            ]);

            await h.supervisor.start();
            await h.settle();

            expect(h.client.connectCalls).toEqual(['wss://45.55.10.9:8443']);
            expect(h.store.opens).toEqual([{ endpointUrl: 'wss://45.55.10.9:8443' }]);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('uses a successful direct advertisement before any configured fallback', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness({ protocols: ['wss', 'ws'], ports: [443, 51233] });
            h.client.script('wss://45.55.10.9:8443', 'ok');
            h.registry.applyCrawlSnapshot([
                candidate('NADVERTISED', '45.55.10.9', 'direct', [{ scheme: 'wss', port: 8443 }]),
            ]);

            await h.supervisor.start();
            await h.settle();

            expect(h.client.connectCalls).toEqual(['wss://45.55.10.9:8443']);
            expect(h.store.opens).toEqual([{ endpointUrl: 'wss://45.55.10.9:8443' }]);
            expect(connectedNodesOf(h.health)).toBe(1);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('ignores advertisements carried by a listed candidate', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness({ protocols: ['wss'], ports: [443] });
            h.client.script('wss://45.55.10.9:443', 'ok');
            h.registry.applyCrawlSnapshot([
                candidate('NLISTED', '45.55.10.9', 'listed', [{ scheme: 'wss', port: 8443 }]),
            ]);

            await h.supervisor.start();
            await h.settle();

            expect(h.client.connectCalls).toEqual(['wss://45.55.10.9:443']);
            expect(h.store.opens).toEqual([{ endpointUrl: 'wss://45.55.10.9:443' }]);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('caps concurrent connect attempts at connectConcurrency and defers the rest while they hang', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            // Five due candidates but a cap of two. Every dial hangs, so each started attempt stays in
            // the connecting state and keeps holding its slot: the throttle is the only thing that can
            // stop the reconcile scan from dialing all five at once.
            const h = harness({ connectConcurrency: 2 });
            const candidates = fleetCandidates(5);
            for (const c of candidates) {
                h.client.script(`wss://${c.ip}:443`, 'hang');
            }
            h.registry.applyCrawlSnapshot(candidates);

            await h.supervisor.start();
            await h.settle();

            // The first reconcile fired only two attempts even though five candidates were due.
            expect(h.client.connectCalls).toHaveLength(2);
            expect(connectedNodesOf(h.health)).toBe(0);

            // Both slots stay occupied by the hung attempts, so later reconcile ticks never exceed the cap.
            await h.tick(500);
            expect(h.client.connectCalls).toHaveLength(2);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('immediately refills freed connect slots and attempts each deferred candidate exactly once', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness({ connectConcurrency: 2 });
            const candidates = fleetCandidates(5);
            for (const c of candidates) {
                h.client.script(`wss://${c.ip}:443`, 'ok');
            }
            h.registry.applyCrawlSnapshot(candidates);

            await h.supervisor.start();
            await h.settle();

            // Successful attempts free their two bounded slots and immediately admit the deferred fleet,
            // without waiting for the next periodic reconcile tick.
            expect(h.client.connectCalls).toHaveLength(5);
            expect(connectedNodesOf(h.health)).toBe(5);
            expect(new Set(h.client.connectCalls).size).toBe(5);
            expect([...h.client.connectCalls].sort()).toEqual(candidates.map((c) => `wss://${c.ip}:443`).sort());

            await h.tick(300);
            expect(h.client.connectCalls).toHaveLength(5);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('reconnects a proven due endpoint before surveying an idle backlog', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness({ connectConcurrency: 1, reconcileIntervalMs: 2000 });
            const proven = candidate('NPROVEN', '45.55.10.1');
            const idle = candidate('NIDLE', '45.55.10.2');
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.client.script('wss://45.55.10.2:443', 'hang');
            h.registry.applyCrawlSnapshot([proven]);

            await h.supervisor.start();
            await h.settle();
            await h.tick(61000);

            h.client.connections[0]?.callbacks.onClose({ code: 1008, reason: 'policy' });
            h.registry.applyCrawlSnapshot([proven, idle]);
            await h.tick(1000);

            expect(h.client.connectCalls).toEqual([
                'wss://45.55.10.1:443',
                'wss://45.55.10.1:443',
                'wss://45.55.10.2:443',
            ]);
            expect(connectedNodesOf(h.health)).toBe(1);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('surveys an idle candidate before retrying an unproven due endpoint', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness({ connectConcurrency: 1, reconcileIntervalMs: 2000 });
            const unproven = candidate('NUNPROVEN', '45.55.10.1');
            const idle = candidate('NIDLE', '45.55.10.2');
            h.client.script('wss://45.55.10.2:443', 'hang');
            h.registry.applyCrawlSnapshot([unproven]);

            await h.supervisor.start();
            await h.settle();
            h.registry.applyCrawlSnapshot([unproven, idle]);
            await h.tick(2000);

            expect(h.client.connectCalls).toEqual(['wss://45.55.10.1:443', 'wss://45.55.10.2:443']);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('demotes stale same-IP endpoint proof without closing the active session', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness({ ports: [443], connectConcurrency: 1, reconcileIntervalMs: 2000 });
            const proven = candidate('NPROVEN', '45.55.10.1', 'direct', [{ scheme: 'wss', port: 8443 }]);
            const changed = candidate('NPROVEN', '45.55.10.1', 'direct', [{ scheme: 'wss', port: 9443 }]);
            const idle = candidate('NIDLE', '45.55.10.2');
            h.client.script('wss://45.55.10.1:8443', 'ok');
            h.client.script('wss://45.55.10.2:443', 'hang');
            h.registry.applyCrawlSnapshot([proven]);

            await h.supervisor.start();
            await h.settle();
            await h.tickAlive(60000, h.client.connections[0]);

            const active = h.client.connections[0];
            h.registry.applyCrawlSnapshot([changed]);
            await h.tick(2000);
            expect(active?.closeCount).toBe(0);
            expect(h.client.connectCalls).toEqual(['wss://45.55.10.1:8443']);

            active?.callbacks.onClose({ code: 1008, reason: 'policy' });
            h.registry.applyCrawlSnapshot([changed, idle]);
            await h.tick(2000);

            expect(h.client.connectCalls).toEqual(['wss://45.55.10.1:8443', 'wss://45.55.10.2:443']);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('admits a capped-out candidate once a hung attempt leaves the registry and frees its slot', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            // A cap of one: N1 hangs and holds the only slot, so N2 is deferred no matter how many rounds pass.
            const h = harness({ connectConcurrency: 1 });
            h.client.script('wss://45.55.10.1:443', 'hang');
            h.client.script('wss://45.55.10.2:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1'), candidate('N2', '45.55.10.2')]);

            await h.supervisor.start();
            await h.settle();
            expect(h.client.connectCalls).toEqual(['wss://45.55.10.1:443']);
            expect(connectedNodesOf(h.health)).toBe(0);

            // N1 falls out of the registry: the reconcile scan aborts its hung attempt and frees the slot,
            // so the deferred N2 is admitted in the same round instead of starving.
            for (let i = 0; i < 3; i++) {
                h.registry.applyCrawlSnapshot([candidate('N2', '45.55.10.2')]);
            }
            await h.tick(100);

            expect(h.client.connectCalls).toEqual(['wss://45.55.10.1:443', 'wss://45.55.10.2:443']);
            expect(connectedNodesOf(h.health)).toBe(1);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('writes one aggregate subscribe-failure event when any endpoint reached the subscribe stage', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness({ ports: [443, 80] });
            h.client.script('wss://45.55.10.1:443', 'subscribe-failed');
            // Port 80 stays unscripted: it fails at connect.
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

            await h.supervisor.start();
            await h.settle();

            expect(h.client.connectCalls).toEqual(['wss://45.55.10.1:443', 'wss://45.55.10.1:80']);
            const events = h.eventsOf('stream_subscribe_failed');
            expect(events).toHaveLength(1);
            expect(events[0]).toMatchObject({ payload: { reason: 'all_endpoints_failed', count: 2 } });

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('writes one aggregate connect diagnostic with the last identity-stage reason', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness({ ports: [443, 80, 81] });
            h.client.script('wss://45.55.10.1:443', 'node_identity_invalid');
            h.client.script('wss://45.55.10.1:80', 'subscribe-failed');
            h.client.script('wss://45.55.10.1:81', 'node_identity_mismatch');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

            await h.supervisor.start();
            await h.settle();

            expect(h.client.connectCalls).toEqual([
                'wss://45.55.10.1:443',
                'wss://45.55.10.1:80',
                'wss://45.55.10.1:81',
            ]);
            expect(h.eventsOf('stream_connect_failed')).toEqual([
                expect.objectContaining({
                    payload: expect.objectContaining({
                        subject: 'N1',
                        reason: 'node_identity_mismatch',
                        count: 3,
                    }),
                }),
            ]);
            expect(h.eventsOf('stream_subscribe_failed')).toHaveLength(0);
            expect(h.store.opens).toHaveLength(0);
            expect(connectedNodesOf(h.health)).toBe(0);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('close enters cooldown from base backoff, retries the last successful endpoint first, and retries the close write', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness({ ports: [443, 80] });
            h.client.script('wss://45.55.10.1:80', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

            await h.supervisor.start();
            await h.settle();
            expect(h.client.connectCalls).toEqual(['wss://45.55.10.1:443', 'wss://45.55.10.1:80']);
            expect(connectedNodesOf(h.health)).toBe(1);

            // Two close writes fail, the bounded third succeeds after spaced retries.
            h.store.failCloses(2);
            h.client.connections[0]?.callbacks.onClose({ code: 1006, reason: 'abnormal' });
            await h.settle();

            expect(connectedNodesOf(h.health)).toBe(0);
            expect(h.store.closes).toEqual([]); // first write failed, retry waits out its delay
            expect(h.errors).toHaveLength(1);
            expect(h.eventsOf('stream_disconnected')[0]).toMatchObject({
                payload: { subject: 'N1', reason: 'close_code_1006' },
            });
            expect(h.eventsOf('stream_reconnect_scheduled')[0]).toMatchObject({ payload: { count: 1 } });

            // Reconnect from base backoff, trying the last successful endpoint before the fanout.
            await h.tick(1100);
            expect(h.client.connectCalls[2]).toBe('wss://45.55.10.1:80');
            expect(connectedNodesOf(h.health)).toBe(1);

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

    it('exhausts all three close-write attempts, stays reconnectable, and leaves the row for reap', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

            await h.supervisor.start();
            await h.settle();
            expect(connectedNodesOf(h.health)).toBe(1);

            // Every bounded close write fails: the detached retry burns its whole budget of three.
            h.store.failCloses(3);
            h.client.connections[0]?.callbacks.onClose({ code: 1006, reason: 'abnormal' });
            await h.settle();
            // First attempt failed. The node already cooled down and counts disconnected.
            expect(h.errors).toHaveLength(1);
            expect(connectedNodesOf(h.health)).toBe(0);
            expect(h.eventsOf('stream_reconnect_scheduled')).toHaveLength(1);

            // At t=1000 the base-backoff reconnect fires (a fresh session, sessionId 2) while the second
            // close attempt for the old session also fails: the lost close leaves no zombie active entry.
            await h.tick(1100);
            expect(h.store.opens).toHaveLength(2);
            expect(connectedNodesOf(h.health)).toBe(1);
            expect(h.errors).toHaveLength(2);

            // At t=2000 the third and final attempt fails and the retry loop gives up. No close row was
            // ever persisted, and in-memory state stayed consistent throughout.
            await h.tick(1000);
            expect(h.errors).toHaveLength(3);
            expect(h.store.closes).toEqual([]);

            // The stale open row is reaped by the bulk observer_shutdown write at stop.
            await h.supervisor.stop();
            expect(h.store.bulkCloses[1]).toMatchObject({ reason: 'observer_shutdown' });
        } finally {
            jest.useRealTimers();
        }
    });

    it('a pending close retry stops at shutdown and leaves the row to the bulk write', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

            await h.supervisor.start();
            await h.settle();

            // The first close write fails. The retry is waiting out its delay when stop() runs.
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

    it('skips the shutdown bulk close when stop is invoked with an already-aborted signal', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

            await h.supervisor.start();
            await h.settle();
            expect(h.store.bulkCloses).toHaveLength(1); // only the restart reap so far
            expect(connectedNodesOf(h.health)).toBe(1);

            // The shared shutdown deadline had already elapsed before stop began. Starting a bulk close
            // now could outlive the budget and race pool.end(), so stop skips it and leaves the open row
            // to the next boot's reap-on-start.
            const controller = new AbortController();
            controller.abort();
            await expect(h.supervisor.stop({ signal: controller.signal })).resolves.toBeUndefined();

            expect(h.store.bulkCloses).toHaveLength(1);
            expect(h.warns.some((w) => w.module === 'streams')).toBe(true);
        } finally {
            jest.useRealTimers();
        }
    });

    it('stop returns on the shutdown deadline when a connect attempt hangs, and skips the bulk close it cannot afford', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://45.55.10.1:443', 'ok');
            // The subscribe succeeds, but the session-open DB write never resolves: the connect attempt
            // is parked inside openConnectionSession and never settles, ignoring the abort signal.
            h.store.holdOpens();
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

            await h.supervisor.start();
            await h.settle();
            expect(h.store.opens).toHaveLength(1);

            const controller = new AbortController();
            let stopped = false;
            const stopPromise = h.supervisor.stop({ signal: controller.signal }).then(() => {
                stopped = true;
            });
            await h.settle();
            expect(stopped).toBe(false); // the hung attempt still blocks the attempt drain

            // Deadline fires: stop returns despite the never-settling attempt.
            controller.abort();
            await stopPromise;
            expect(stopped).toBe(true);
            // The deadline already elapsed, so stop does not launch a bulk close that could outlive the
            // budget: only the restart reap ran, and the still-open row is left to the next reap-on-start.
            expect(h.store.bulkCloses).toHaveLength(1);
            expect(h.warns.some((w) => w.module === 'streams')).toBe(true);

            // Releasing the abandoned open afterward must not throw or leak.
            h.store.releaseOpens();
            await h.settle();
        } finally {
            jest.useRealTimers();
        }
    });

    it('stop awaits a session close already mid-write, then runs the bulk close in order', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

            await h.supervisor.start();
            await h.settle();

            // A disconnect issues the detached close. The store holds it mid-write.
            h.store.holdCloses();
            h.client.connections[0]?.callbacks.onClose({ code: 1006, reason: 'abnormal' });
            await h.settle();
            expect(h.store.closes).toEqual([]); // parked inside closeConnectionSession

            const controller = new AbortController();
            let stopped = false;
            const stopPromise = h.supervisor.stop({ signal: controller.signal }).then(() => {
                stopped = true;
            });
            await h.settle();
            // stop is blocked awaiting the owned in-flight close. The bulk write has not run yet.
            expect(stopped).toBe(false);
            expect(h.store.bulkCloses).toHaveLength(1);

            // Release the close: it lands first, then stop proceeds to the bulk write.
            h.store.releaseCloses();
            await stopPromise;
            expect(stopped).toBe(true);
            expect(h.store.closes).toEqual([{ sessionId: 1, reason: 'close', closeCode: 1006 }]);
            expect(h.store.bulkCloses[1]).toMatchObject({ reason: 'observer_shutdown' });
        } finally {
            jest.useRealTimers();
        }
    });

    it('stop returns on the deadline when a session close hangs mid-write and observes its late rejection', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

            await h.supervisor.start();
            await h.settle();

            // The detached close is held mid-write and configured to reject once released.
            h.store.holdCloses({ thenReject: true });
            h.client.connections[0]?.callbacks.onClose({ code: 1006, reason: 'abnormal' });
            await h.settle();
            const errorsBeforeStop = h.errors.length;

            const controller = new AbortController();
            let stopped = false;
            const stopPromise = h.supervisor.stop({ signal: controller.signal }).then(() => {
                stopped = true;
            });
            await h.settle();
            expect(stopped).toBe(false);

            // Deadline fires: stop returns despite the never-settling close. The deadline already
            // elapsed, so the bulk close is skipped rather than launched past the budget.
            controller.abort();
            await stopPromise;
            expect(stopped).toBe(true);
            expect(h.store.bulkCloses).toHaveLength(1);

            // Release the held close so it rejects after the deadline. The tracked rejection observer
            // logs it rather than letting it surface as an unhandled rejection.
            h.store.releaseCloses();
            await h.settle();
            expect(h.errors.length).toBeGreaterThan(errorsBeforeStop);
            expect(h.errors[h.errors.length - 1]).toMatchObject({ module: 'streams' });
        } finally {
            jest.useRealTimers();
        }
    });

    it('a flapping node escalates its backoff; a stable session resets it to base', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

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
            await h.tickAlive(61000, h.client.connections[2]);
            h.client.connections[2]?.callbacks.onClose({ code: 1006, reason: 'abnormal' });
            await h.tick(1100);
            expect(h.client.connectCalls).toHaveLength(4);
            expect(h.eventsOf('stream_reconnect_scheduled')[2]).toMatchObject({ payload: { count: 1 } });

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('silences repeat failure events at the backoff cap and re-arms them after a stable session', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            // Four dial failures walk the backoff to its 4000ms cap, then the fifth attempt connects.
            h.client.script(
                'wss://45.55.10.1:443',
                'connect-failed',
                'connect-failed',
                'connect-failed',
                'connect-failed',
                'ok',
                'connect-failed',
            );
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

            await h.supervisor.start();
            await h.settle();
            expect(h.client.connectCalls).toHaveLength(1); // failure 1: cooldown 1000ms, recorded
            await h.tick(1100);
            expect(h.client.connectCalls).toHaveLength(2); // failure 2: cooldown 2000ms, recorded
            await h.tick(2100);
            expect(h.client.connectCalls).toHaveLength(3); // failure 3: at the cap, silent
            await h.tick(4100);
            expect(h.client.connectCalls).toHaveLength(4); // failure 4: still dialing, still silent
            await h.tick(4100);
            expect(h.client.connectCalls).toHaveLength(5); // attempt 5 connects

            // The retries at the cap kept dialing but only the ramp was recorded.
            expect(h.eventsOf('stream_connect_failed')).toHaveLength(2);
            expect(h.eventsOf('stream_subscribed')).toHaveLength(1);

            // A stable session resets the failure streak, so the next failure starts a fresh ramp.
            await h.tickAlive(61000, h.client.connections[0]);
            h.client.connections[0]?.callbacks.onClose({ code: 1006, reason: 'abnormal' });
            await h.tick(1100);
            expect(h.client.connectCalls).toHaveLength(6);
            expect(h.eventsOf('stream_connect_failed')).toHaveLength(3);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('a candidate dropped from the registry cancels pending attempts but keeps its open session', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('NACTIVE', '45.55.10.1'), candidate('NCOOL', '45.55.10.2')]);

            await h.supervisor.start();
            await h.settle();
            expect(connectedNodesOf(h.health)).toBe(1); // NCOOL failed, NACTIVE subscribed
            const callsBeforeDrop = h.client.connectCalls.length;

            for (let i = 0; i < 3; i++) {
                h.registry.applyCrawlSnapshot([]);
            }
            await h.tick(10000);

            // NCOOL never redials after leaving the registry. NACTIVE's session stays open.
            expect(h.client.connectCalls.length).toBe(callsBeforeDrop);
            expect(h.client.connections[0]?.closeCount).toBe(0);
            expect(connectedNodesOf(h.health)).toBe(1);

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
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);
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
            expect(connectedNodesOf(h.health)).toBe(0);
            expect(h.store.closes).toEqual([{ sessionId: 1, reason: 'close', closeCode: 1006 }]);
            expect(h.eventsOf('stream_disconnected')).toHaveLength(1);

            // The candidate reconnects after the base backoff instead of going dark.
            await h.tick(1100);
            expect(h.store.opens).toHaveLength(2);
            expect(connectedNodesOf(h.health)).toBe(1);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('an onError on an active session disconnects with reason error, a null-close-code write, and cools down', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

            await h.supervisor.start();
            await h.settle();
            expect(connectedNodesOf(h.health)).toBe(1);

            // A socket error, not a clean close: the disconnect reason is 'error' and carries no close code.
            h.client.connections[0]?.callbacks.onError(new Error('socket blew up'));
            await h.settle();

            expect(connectedNodesOf(h.health)).toBe(0);
            const disconnected = h.eventsOf('stream_disconnected');
            expect(disconnected).toHaveLength(1);
            expect(disconnected[0]).toMatchObject({ payload: { subject: 'N1', reason: 'error' } });
            // Exactly one close write, with a null close code because an error carries none.
            expect(h.store.closes).toEqual([{ sessionId: 1, reason: 'error', closeCode: null }]);
            // Cooldown was entered: a reconnect is scheduled and the node redials after the base backoff.
            expect(h.eventsOf('stream_reconnect_scheduled')).toHaveLength(1);
            await h.tick(1100);
            expect(h.store.opens).toHaveLength(2);
            expect(connectedNodesOf(h.health)).toBe(1);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('tears down a silent active session as stale after the liveness window and reconnects', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

            await h.supervisor.start();
            await h.settle();
            expect(connectedNodesOf(h.health)).toBe(1);

            // No message ever arrives: the TCP flow died without a close frame, so no close or
            // error event will ever fire. The sweep must close the zombie socket itself.
            await h.tick(30_000);

            expect(connectedNodesOf(h.health)).toBe(0);
            expect(h.client.connections[0]?.closeCount).toBe(1);
            expect(h.store.closes).toEqual([{ sessionId: 1, reason: 'stale', closeCode: null }]);
            expect(h.eventsOf('stream_disconnected')[0]).toMatchObject({
                payload: { subject: 'N1', reason: 'stale' },
            });
            // The freed slot reconnects after cooldown instead of staying occupied forever.
            expect(h.eventsOf('stream_reconnect_scheduled')).toHaveLength(1);
            await h.tick(1100);
            expect(h.store.opens).toHaveLength(2);
            expect(connectedNodesOf(h.health)).toBe(1);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('keeps an active session open while messages keep arriving inside the liveness window', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

            await h.supervisor.start();
            await h.settle();

            // A message every 20s restarts the 30s window, so 80s of runtime never goes stale.
            for (let i = 0; i < 4; i++) {
                await h.tick(20_000);
                h.client.connections[0]?.callbacks.onMessage(capturedLedgerClosed);
                await h.settle();
            }
            expect(connectedNodesOf(h.health)).toBe(1);
            expect(h.client.connections[0]?.closeCount).toBe(0);
            expect(h.store.closes).toEqual([]);

            // Silence after the last message trips the teardown from that message's timestamp.
            await h.tick(30_000);
            expect(h.store.closes).toEqual([{ sessionId: 1, reason: 'stale', closeCode: null }]);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('handles only the first of a close and a following error on the same socket', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

            await h.supervisor.start();
            await h.settle();
            const connection = h.client.connections[0];
            if (connection === undefined) {
                throw new Error('expected a connection');
            }

            // Close then error fire for one dying socket. Only the first is handled: the error lands on a
            // no-longer-active entry and returns early, so nothing double-fires.
            connection.callbacks.onClose({ code: 1006, reason: 'abnormal' });
            connection.callbacks.onError(new Error('socket blew up'));
            await h.settle();

            expect(h.store.closes).toEqual([{ sessionId: 1, reason: 'close', closeCode: 1006 }]);
            expect(h.eventsOf('stream_disconnected')).toHaveLength(1);
            expect(h.eventsOf('stream_disconnected')[0]).toMatchObject({
                payload: { subject: 'N1', reason: 'close_code_1006' },
            });
            // One consecutive-failure increment: a single reconnect scheduled with retry count 1.
            expect(h.eventsOf('stream_reconnect_scheduled')).toHaveLength(1);
            expect(h.eventsOf('stream_reconnect_scheduled')[0]).toMatchObject({ payload: { count: 1 } });

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('replays a pre-activation onError as a disconnect once the session open resolves', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);
            h.store.holdOpens();

            await h.supervisor.start();
            await h.settle();
            const connection = h.client.connections[0];
            if (connection === undefined) {
                throw new Error('expected a connection');
            }

            // The socket errors while openConnectionSession is still awaiting: no session to close yet, so
            // the error is remembered and replayed as a disconnect after activation resolves.
            connection.callbacks.onError(new Error('socket blew up'));
            h.store.releaseOpens();
            await h.settle();

            expect(connectedNodesOf(h.health)).toBe(0);
            // The replayed disconnect carries the remembered 'error' reason and its null close code.
            expect(h.store.closes).toEqual([{ sessionId: 1, reason: 'error', closeCode: null }]);
            const disconnected = h.eventsOf('stream_disconnected');
            expect(disconnected).toHaveLength(1);
            expect(disconnected[0]).toMatchObject({ payload: { subject: 'N1', reason: 'error' } });

            // The candidate reconnects after the base backoff instead of going dark.
            await h.tick(1100);
            expect(h.store.opens).toHaveLength(2);
            expect(connectedNodesOf(h.health)).toBe(1);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('a registry drop that races the session open closes the just-inserted row', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);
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
            expect(connectedNodesOf(h.health)).toBe(0);
            expect(h.eventsOf('stream_connect_failed')).toHaveLength(0);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('the store closes the row of a late open resolving after stop skipped its deadline-exceeded bulk close', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.store.holdOpens();
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

            await h.supervisor.start();
            await h.settle();
            expect(h.store.opens).toHaveLength(1); // subscribe ok, but the session open is parked

            // Shutdown runs to its deadline while the open is still parked. Because the deadline elapsed,
            // stop skips the bulk observer_shutdown close, so the eventual row relies on the store's own
            // abort compensation and the next reap-on-start.
            const controller = new AbortController();
            let stopped = false;
            const stopPromise = h.supervisor.stop({ signal: controller.signal }).then(() => {
                stopped = true;
            });
            await h.settle();
            expect(stopped).toBe(false); // the parked open attempt still blocks the drain

            controller.abort();
            await stopPromise;
            expect(stopped).toBe(true);
            expect(h.store.bulkCloses).toHaveLength(1); // deadline elapsed, so no shutdown bulk close ran
            expect(h.store.closes).toEqual([]); // the open is still parked

            // The open finally resolves after shutdown. The supervisor passed the aborted attempt signal,
            // so the store closed the just-inserted row inside its own open workflow (a workflow pool
            // shutdown drains) rather than leaving it open. The supervisor issues no detached close.
            h.store.releaseOpens();
            await h.settle();
            expect(h.store.closes).toEqual([{ sessionId: 1, reason: 'close', closeCode: null }]);
            expect(h.errors).toHaveLength(0); // the store owned the close cleanly, no rejection observed
        } finally {
            jest.useRealTimers();
        }
    });

    it('does not issue a second close when the store already compensated a late aborted open', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.store.holdOpens();
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

            await h.supervisor.start();
            await h.settle();

            const controller = new AbortController();
            const stopPromise = h.supervisor.stop({ signal: controller.signal });
            await h.settle();
            controller.abort();
            await stopPromise;

            h.store.releaseOpens();
            await h.settle();

            // Exactly one close, the store's own abort compensation. The supervisor recognized the
            // closedOnAbort outcome and did not layer a second detached close on top of it.
            expect(h.store.closes).toEqual([{ sessionId: 1, reason: 'close', closeCode: null }]);
            expect(h.eventsOf('stream_connect_failed')).toHaveLength(0);
            expect(h.errors).toHaveLength(0);
        } finally {
            jest.useRealTimers();
        }
    });

    it('observes a failure when the store cannot compensate a late aborted open', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.store.holdOpens();
            h.store.failNextAbortClose(); // the store's own compensating close fails
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

            await h.supervisor.start();
            await h.settle();

            const controller = new AbortController();
            const stopPromise = h.supervisor.stop({ signal: controller.signal });
            await h.settle();
            controller.abort();
            await stopPromise;

            h.store.releaseOpens();
            await h.settle();

            // The store surfaced the compensation failure as an open error: the row is left for the next
            // reap-on-start, the socket is closed, and the failure is logged rather than swallowed.
            expect(h.store.closes).toEqual([]);
            expect(h.client.connections[0]?.closeCount).toBe(1);
            expect(h.errors.some((e) => e.data?.node === 'N1')).toBe(true);
        } finally {
            jest.useRealTimers();
        }
    });

    it('a preferred-IP change while connecting aborts the stale attempt and redials immediately', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://45.55.10.1:443', 'hang');
            h.client.script('wss://45.55.10.2:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

            await h.supervisor.start();
            await h.settle();
            expect(h.client.connectCalls).toEqual(['wss://45.55.10.1:443']);

            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.2')]);
            await h.tick(100);

            expect(h.client.connectCalls).toEqual(['wss://45.55.10.1:443', 'wss://45.55.10.2:443']);
            expect(connectedNodesOf(h.health)).toBe(1);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('keeps an active session through a preferred-IP change, then tries the new IP after disconnect', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.client.script('wss://45.55.10.1:443', 'ok');
            h.client.script('wss://45.55.10.2:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

            await h.supervisor.start();
            await h.settle();
            const active = h.client.connections[0];

            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.2')]);
            await h.tick(100);
            expect(h.client.connectCalls).toEqual(['wss://45.55.10.1:443']);
            expect(active?.closeCount).toBe(0);

            active?.callbacks.onClose({ code: 1006, reason: 'abnormal' });
            await h.tick(100);
            expect(h.client.connectCalls).toEqual(['wss://45.55.10.1:443', 'wss://45.55.10.2:443']);
            expect(connectedNodesOf(h.health)).toBe(1);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('tries a new preferred IP immediately from cooldown and clears the last-good endpoint hint', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness({ ports: [443, 80], backoffBaseMs: 600000 });
            h.client.script('wss://45.55.10.1:80', 'ok');
            h.client.script('wss://45.55.10.2:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

            await h.supervisor.start();
            await h.settle();
            expect(h.client.connections[0]?.url).toBe('wss://45.55.10.1:80');

            // Drop the session: with a huge base backoff the node would stay dark for minutes.
            h.client.connections[0]?.callbacks.onClose({ code: 1000, reason: 'bye' });
            await h.settle();
            expect(connectedNodesOf(h.health)).toBe(0);

            // The next successful crawl reports a new preferred IP: due immediately, and the
            // stale last-good URL for the old IP is not dialed.
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.2')]);
            await h.tick(200);

            const redial = h.client.connectCalls.slice(2);
            expect(redial[0]).toBe('wss://45.55.10.2:443');
            expect(redial).not.toContain('wss://45.55.10.1:80');
            expect(connectedNodesOf(h.health)).toBe(1);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('preserves node backoff escalation when crawl rotates through previously attempted IPs', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

            await h.supervisor.start();
            await h.settle();
            expect(h.client.connectCalls).toEqual(['wss://45.55.10.1:443']);

            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.2')]);
            await h.tick(100);
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.3')]);
            await h.tick(100);
            expect(h.client.connectCalls).toEqual([
                'wss://45.55.10.1:443',
                'wss://45.55.10.2:443',
                'wss://45.55.10.3:443',
            ]);

            // Returning to an IP already tried in this failure streak keeps the 4s node cooldown.
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);
            await h.tick(3900);
            expect(h.client.connectCalls).toHaveLength(3);
            await h.tick(100);
            expect(h.client.connectCalls).toHaveLength(4);
            expect(h.client.connectCalls[3]).toBe('wss://45.55.10.1:443');

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('exhausts the immediate-new-IP budget without aging earlier IPs back into eligibility', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

            await h.supervisor.start();
            await h.settle();
            for (let ip = 2; ip <= 8; ip++) {
                h.registry.applyCrawlSnapshot([candidate('N1', `45.55.10.${ip}`)]);
                await h.tick(100);
            }
            expect(h.client.connectCalls).toHaveLength(8);

            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.9')]);
            await h.tick(100);
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);
            await h.tick(100);
            expect(h.client.connectCalls).toHaveLength(8);

            for (let i = 0; i < 3; i++) {
                h.registry.applyCrawlSnapshot([]);
            }
            await h.tick(100);
            h.client.script('wss://45.55.10.10:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.10')]);
            await h.tick(100);
            expect(h.client.connectCalls).toHaveLength(8);

            await h.tick(3500);
            expect(h.client.connectCalls).toHaveLength(8);
            await h.tick(100);
            expect(h.client.connectCalls).toHaveLength(9);
            expect(h.client.connectCalls[8]).toBe('wss://45.55.10.10:443');

            await h.tickAlive(61000, connectionFor(h.client, '45.55.10.10'));
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.11')]);
            await h.tick(100);
            connectionFor(h.client, '45.55.10.10').callbacks.onClose({ code: 1006, reason: 'abnormal' });
            await h.tick(100);
            expect(h.client.connectCalls).toHaveLength(10);
            expect(h.client.connectCalls[9]).toBe('wss://45.55.10.11:443');

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('keeps exhausted cooldown after an unstable active session sees a preferred-IP change', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

            await h.supervisor.start();
            await h.settle();
            for (let ip = 2; ip < 8; ip++) {
                h.registry.applyCrawlSnapshot([candidate('N1', `45.55.10.${ip}`)]);
                await h.tick(100);
            }
            h.client.script('wss://45.55.10.8:443', 'ok');
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.8')]);
            await h.tick(100);
            expect(h.client.connectCalls).toHaveLength(8);

            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.9')]);
            await h.tick(100);
            connectionFor(h.client, '45.55.10.8').callbacks.onClose({ code: 1006, reason: 'abnormal' });
            await h.tick(3900);
            expect(h.client.connectCalls).toHaveLength(8);
            await h.tick(100);
            expect(h.client.connectCalls).toHaveLength(9);
            expect(h.client.connectCalls[8]).toBe('wss://45.55.10.9:443');

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('preserves node cooldown and escalation across removal and re-add', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

            await h.supervisor.start();
            await h.settle();
            expect(h.client.connectCalls).toHaveLength(1);

            for (let i = 0; i < 3; i++) {
                h.registry.applyCrawlSnapshot([]);
            }
            await h.tick(100);
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);
            await h.tick(800);
            expect(h.client.connectCalls).toHaveLength(1);
            await h.tick(100);
            expect(h.client.connectCalls).toHaveLength(2);

            // The failed re-added attempt is failure two, so its next retry waits 2s.
            await h.tick(1900);
            expect(h.client.connectCalls).toHaveLength(2);
            await h.tick(100);
            expect(h.client.connectCalls).toHaveLength(3);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('retains exhausted cooldown when removed at exactly eight attempted IPs and re-added on IP9', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.1')]);

            await h.supervisor.start();
            await h.settle();
            for (let ip = 2; ip <= 8; ip++) {
                h.registry.applyCrawlSnapshot([candidate('N1', `45.55.10.${ip}`)]);
                await h.tick(100);
            }
            expect(h.client.connectCalls).toHaveLength(8);

            for (let i = 0; i < 3; i++) {
                h.registry.applyCrawlSnapshot([]);
            }
            await h.tick(100);
            h.registry.applyCrawlSnapshot([candidate('N1', '45.55.10.9')]);
            await h.tick(100);
            expect(h.client.connectCalls).toHaveLength(8);

            await h.tick(3700);
            expect(h.client.connectCalls).toHaveLength(8);
            await h.tick(100);
            expect(h.client.connectCalls).toHaveLength(9);
            expect(h.client.connectCalls[8]).toBe('wss://45.55.10.9:443');

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('evicts the oldest removed-node retry history after the 1024-entry bound', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const candidates = retryHistoryCandidates(1025);
            const oldest = candidates[0];
            const retained = candidates[1];
            if (oldest === undefined || retained === undefined) {
                throw new Error('expected retry-history candidates');
            }
            const h = harness({ connectConcurrency: candidates.length });
            h.registry.applyCrawlSnapshot(candidates);

            await h.supervisor.start();
            await h.settle();
            expect(h.client.connectCalls).toHaveLength(1025);

            for (let i = 0; i < 3; i++) {
                h.registry.applyCrawlSnapshot([]);
            }
            await h.tick(100);
            h.registry.applyCrawlSnapshot([oldest, retained]);
            await h.tick(100);

            const oldestUrl = `wss://${oldest.ip}:443`;
            const retainedUrl = `wss://${retained.ip}:443`;
            expect(h.client.connectCalls.filter((url) => url === oldestUrl)).toHaveLength(2);
            expect(h.client.connectCalls.filter((url) => url === retainedUrl)).toHaveLength(1);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });

    it('clears removed-node retry history when the supervisor stops', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        try {
            const h = harness();
            const down = candidate('N1', '45.55.10.1');
            h.registry.applyCrawlSnapshot([down]);

            await h.supervisor.start();
            await h.settle();
            expect(h.client.connectCalls).toHaveLength(1);

            for (let i = 0; i < 3; i++) {
                h.registry.applyCrawlSnapshot([]);
            }
            await h.tick(100);
            await h.supervisor.stop();

            h.registry.applyCrawlSnapshot([down]);
            await h.supervisor.start();
            await h.settle();
            expect(h.client.connectCalls).toHaveLength(2);

            await h.supervisor.stop();
        } finally {
            jest.useRealTimers();
        }
    });
});
