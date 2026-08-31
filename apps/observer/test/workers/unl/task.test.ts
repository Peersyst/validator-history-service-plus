import { describe, expect, it, jest } from '@jest/globals';
import {
    classifyManifestSequence,
    Result,
    type ManifestSequence,
    type PublisherMasterPublicKey,
    type PublisherSigningPublicKey,
    type UnlListSequence,
    type UnlSnapshotObservation,
    type ValidatorMasterPublicKey,
    type ValidatorSigningPublicKey,
    type VerifiedManifestObservation,
} from '@vhs-plus/domain';
import { makeUnlProbeResultEvent, UnlProbeOutcome, type Fact, type PersistFactBatch } from '@vhs-plus/facts';
import type { ParsedUnlSnapshot, ValidatorListPublisherConfig } from '@vhs-plus/xrpl';
import type { ErrorLogFields, LogFields, Logger } from '../../../src/runtime/logger.ts';
import { Scheduler } from '../../../src/runtime/scheduler.ts';
import { PRODUCER_SHUTDOWN_SETTLE_CAP_MS } from '../../../src/runtime/shutdown.ts';
import { Writer } from '../../../src/writer/writer.ts';
import type { ManifestCacheSink } from '../../../src/workers/identity/accepted-manifest.ts';
import { createUnlTask, type FetchUnlSnapshots, type UnlFetchReason } from '../../../src/workers/unl/task.ts';
import type { UnlStore, UnlStoreError } from '../../../src/workers/unl/store.ts';
import { silentLogger } from '../../support/logger.ts';

const attemptStartedAt = new Date('2026-05-01T00:00:00.000Z');
const now = (): Date => new Date(attemptStartedAt);
const ctx = { task: 'unl-refresh', signal: new AbortController().signal, logger: silentLogger };

const publisher: ValidatorListPublisherConfig = {
    name: 'Publisher One',
    uri: 'https://vl.example/validator-list.json',
    publisherPublicKey: 'publisher-key' as PublisherMasterPublicKey,
};

const publisherSigningKey = 'publisher-signing-key' as PublisherSigningPublicKey;
const masterKey = 'master-key' as ValidatorMasterPublicKey;
const signingKey = 'signing-key' as ValidatorSigningPublicKey;
const classifiedManifestSeq = classifyManifestSequence(2 as ManifestSequence);
if (classifiedManifestSeq.revoked) {
    throw new Error('active manifest test sequence was classified as revoked');
}
const manifestSeq = classifiedManifestSeq.seq;

class FetchError extends Error {
    readonly reason: UnlFetchReason;

    constructor(reason: UnlFetchReason) {
        super(reason);
        this.name = 'FetchError';
        this.reason = reason;
    }
}

class StoreError extends Error {
    readonly _tag: UnlStoreError['_tag'];

    constructor(tag: UnlStoreError['_tag'], message = tag) {
        super(message);
        this.name = 'StoreError';
        this._tag = tag;
    }
}

function deferred<T>(): {
    readonly promise: Promise<T>;
    readonly resolve: (value: T) => void;
    readonly reject: (error: unknown) => void;
} {
    let resolve!: (value: T) => void;
    let reject!: (error: unknown) => void;
    const promise = new Promise<T>((done, fail) => {
        resolve = done;
        reject = fail;
    });
    return { promise, resolve, reject };
}

function recordingLogger(): {
    readonly logger: Logger;
    readonly infos: LogFields[];
    readonly warns: ErrorLogFields[];
    readonly errors: ErrorLogFields[];
} {
    const infos: LogFields[] = [];
    const warns: ErrorLogFields[] = [];
    const errors: ErrorLogFields[] = [];
    return {
        logger: {
            debug() {},
            info(fields) {
                infos.push(fields);
            },
            warn(fields) {
                warns.push(fields);
            },
            error(fields) {
                errors.push(fields);
            },
        },
        infos,
        warns,
        errors,
    };
}

function recorder() {
    const facts: Fact[] = [];
    const snapshots: UnlSnapshotObservation[] = [];
    const manifests: VerifiedManifestObservation[] = [];
    let storeError: UnlStoreError | null = null;
    let acceptedOverride: readonly VerifiedManifestObservation[] | null = null;
    let cacheError: Error | null = null;

    const store: UnlStore = {
        recordPublisherUnlSnapshot: async (snapshot) => {
            snapshots.push(snapshot);
            if (storeError !== null) return Result.err(storeError);
            const accepted = snapshot.entries.flatMap((entry) =>
                entry.manifest === null ? [] : [{ ...entry.manifest, observedAt: snapshot.acceptedAt }],
            );
            return Result.ok(acceptedOverride ?? accepted);
        },
    };
    const signingKeys: ManifestCacheSink = {
        applyManifest: (manifest) => {
            if (cacheError !== null) throw cacheError;
            manifests.push(manifest);
        },
    };

    return {
        facts,
        snapshots,
        manifests,
        store,
        signingKeys,
        writer: { enqueue: (fact: Fact) => facts.push(fact) },
        failStore: (error: UnlStoreError) => {
            storeError = error;
        },
        failCache: (error: Error) => {
            cacheError = error;
        },
        acceptOnly: (accepted: readonly VerifiedManifestObservation[]) => {
            acceptedOverride = accepted;
        },
    };
}

function baseDeps(r: ReturnType<typeof recorder>, fetchUnlSnapshots: FetchUnlSnapshots) {
    return {
        publishers: [publisher],
        intervalMs: 60_000,
        timeoutMs: 10_000,
        concurrency: 4,
        writer: r.writer,
        store: r.store,
        signingKeys: r.signingKeys,
        logger: silentLogger,
        now,
        fetchUnlSnapshots,
    };
}

function unlSnapshot(overrides: Partial<UnlSnapshotObservation> = {}): UnlSnapshotObservation {
    return {
        publisherPublicKey: publisher.publisherPublicKey,
        publisherName: publisher.name,
        sourceUri: publisher.uri,
        listSequence: 1 as UnlListSequence,
        version: 1,
        effectiveTime: null,
        expirationTime: new Date('2026-05-02T00:00:00.000Z'),
        acceptedAt: now(),
        blob: 'blob',
        blobSha256: 'sha256',
        signature: 'signature',
        publisherManifest: {
            publisherPublicKey: publisher.publisherPublicKey,
            seq: 1 as ManifestSequence,
            observedAt: now(),
            signingKey: publisherSigningKey,
            domain: null,
            revoked: false,
            manifestHex: 'publisher-manifest',
        },
        entries: [],
        ...overrides,
    };
}

function parsed(snapshot: UnlSnapshotObservation, expired = false): ParsedUnlSnapshot {
    return { snapshot, expired };
}

function snapshotWithManifest(overrides: Partial<UnlSnapshotObservation> = {}): UnlSnapshotObservation {
    return unlSnapshot({
        entries: [
            {
                validatorMasterKey: masterKey,
                manifest: {
                    evidence: 'verified',
                    masterKey,
                    seq: manifestSeq,
                    signingKey,
                    domain: 'example.com',
                    revoked: false,
                    manifestHex: 'validator-manifest',
                },
            },
        ],
        ...overrides,
    });
}

function result(outcome: Exclude<UnlProbeOutcome, 'success'>, subject?: string): Fact;
function result(outcome: 'success', subject?: string, count?: number): Fact;
function result(outcome: UnlProbeOutcome, subject = publisher.uri, count = 0): Fact {
    return outcome === UnlProbeOutcome.success
        ? makeUnlProbeResultEvent({ observedAt: attemptStartedAt, subject, outcome, count })
        : makeUnlProbeResultEvent({ observedAt: attemptStartedAt, subject, outcome });
}

async function runAndCapture(task: ReturnType<typeof createUnlTask>, signal = ctx.signal): Promise<unknown> {
    try {
        await task.run({ ...ctx, signal });
        return undefined;
    } catch (error: unknown) {
        return error;
    }
}

describe('createUnlTask', () => {
    it('does not run on start or fetch when no publishers are configured', async () => {
        const r = recorder();
        let fetches = 0;
        const task = createUnlTask({
            ...baseDeps(r, async () => {
                fetches++;
                return Result.ok([]);
            }),
            publishers: [],
        });

        await task.run(ctx);

        expect(task.runOnStart).toBe(false);
        expect(fetches).toBe(0);
        expect(r.facts).toEqual([]);
    });

    it.each<UnlFetchReason>(['http', 'tls', 'dns', 'timeout', 'transport', 'body', 'parse', 'crypto'])(
        'retains one canonical %s adapter failure',
        async (reason) => {
            const r = recorder();
            const logs = recordingLogger();
            const task = createUnlTask({
                ...baseDeps(r, async () => Result.err(new FetchError(reason))),
                logger: logs.logger,
            });

            await task.run(ctx);

            expect(r.snapshots).toEqual([]);
            expect(r.facts).toEqual([result(reason)]);
            expect(logs.warns).toEqual([
                expect.objectContaining({ module: 'unl', data: { publisher: publisher.name, reason } }),
            ]);
        },
    );

    it('captures branch start immediately before fetch and uses it for attribution and storage time', async () => {
        const r = recorder();
        let acceptedAt: Date | undefined;
        let uri: string | undefined;
        const task = createUnlTask(
            baseDeps(r, async (options) => {
                acceptedAt = options.acceptedAt;
                uri = options.uri;
                return Result.ok([]);
            }),
        );

        await task.run(ctx);

        expect(acceptedAt).toEqual(attemptStartedAt);
        expect(uri).toBe(publisher.uri);
        expect(r.facts).toEqual([result('success')]);
    });

    it('finalizes caller cancellation during fetch as one cancel result', async () => {
        const controller = new AbortController();
        const r = recorder();
        const fetchGate = deferred<Result<readonly ParsedUnlSnapshot[], FetchError>>();
        let started!: () => void;
        const fetchStarted = new Promise<void>((resolve) => {
            started = resolve;
        });
        const task = createUnlTask(
            baseDeps(r, async () => {
                started();
                return fetchGate.promise;
            }),
        );

        const run = task.run({ ...ctx, signal: controller.signal });
        await fetchStarted;
        controller.abort();
        await run;

        expect(r.facts).toEqual([result('cancel')]);
        fetchGate.reject(new Error('late fetch rejection'));
        await new Promise<void>((resolve) => setImmediate(resolve));
        expect(r.facts).toEqual([result('cancel')]);
    });

    it('stores no expired snapshot and finalizes once as expiry', async () => {
        const r = recorder();
        const task = createUnlTask(baseDeps(r, async () => Result.ok([parsed(snapshotWithManifest(), true)])));

        await task.run(ctx);

        expect(r.snapshots).toEqual([]);
        expect(r.manifests).toEqual([]);
        expect(r.facts).toEqual([result('expiry')]);
    });

    it('stores and warms fresh siblings but gives expiry precedence for a mixed response', async () => {
        const r = recorder();
        const fresh = snapshotWithManifest();
        const task = createUnlTask(baseDeps(r, async () => Result.ok([parsed(unlSnapshot(), true), parsed(fresh)])));

        await task.run(ctx);

        expect(r.snapshots).toEqual([fresh]);
        expect(r.manifests).toHaveLength(1);
        expect(r.facts).toEqual([result('expiry')]);
    });

    it('emits success count zero for an empty verified response', async () => {
        const r = recorder();
        const task = createUnlTask(baseDeps(r, async () => Result.ok([])));

        await task.run(ctx);

        expect(r.facts).toEqual([result('success')]);
    });

    it('stores every fresh snapshot and sums accepted entry counts once', async () => {
        const r = recorder();
        const first = snapshotWithManifest();
        const second = snapshotWithManifest({ listSequence: 2 as UnlListSequence });
        const task = createUnlTask(baseDeps(r, async () => Result.ok([parsed(first), parsed(second)])));

        await task.run(ctx);

        expect(r.snapshots).toEqual([first, second]);
        expect(r.manifests).toHaveLength(2);
        expect(r.facts).toEqual([result('success', publisher.uri, 2)]);
    });

    it('does not finalize while a publisher store write is still in flight', async () => {
        const r = recorder();
        const storeGate = deferred<Result<readonly VerifiedManifestObservation[], UnlStoreError>>();
        let started!: () => void;
        const storeStarted = new Promise<void>((resolve) => {
            started = resolve;
        });
        const store: UnlStore = {
            recordPublisherUnlSnapshot: async (snapshot) => {
                r.snapshots.push(snapshot);
                started();
                return storeGate.promise;
            },
        };
        const task = createUnlTask({
            ...baseDeps(r, async () => Result.ok([parsed(unlSnapshot())])),
            store,
        });

        const run = task.run(ctx);
        await storeStarted;
        expect(r.facts).toEqual([]);
        storeGate.resolve(Result.ok([]));
        await run;
        expect(r.facts).toEqual([result('success')]);
    });

    it.each<UnlStoreError['_tag']>(['PostgresOperationFailed', 'UnlSequenceConflict', 'PublisherManifestConflict'])(
        'maps %s to the sole store outcome without warming',
        async (tag) => {
            const r = recorder();
            r.failStore(new StoreError(tag));
            const task = createUnlTask(baseDeps(r, async () => Result.ok([parsed(snapshotWithManifest())])));

            await task.run(ctx);

            expect(r.snapshots).toHaveLength(1);
            expect(r.manifests).toEqual([]);
            expect(r.facts).toEqual([result('store')]);
        },
    );

    it('continues fresh sibling stores while store retains precedence', async () => {
        const r = recorder();
        const first = snapshotWithManifest();
        const second = unlSnapshot({ listSequence: 2 as UnlListSequence });
        let writes = 0;
        const store: UnlStore = {
            recordPublisherUnlSnapshot: async (snapshot) => {
                r.snapshots.push(snapshot);
                writes++;
                return writes === 1 ? Result.err(new StoreError('PostgresOperationFailed')) : Result.ok([]);
            },
        };
        const task = createUnlTask({
            ...baseDeps(r, async () => Result.ok([parsed(first), parsed(second)])),
            store,
        });

        await task.run(ctx);

        expect(r.snapshots).toEqual([first, second]);
        expect(r.facts).toEqual([result('store')]);
    });

    it('warms only manifests accepted by the store while counting response entries', async () => {
        const r = recorder();
        const snapshot = snapshotWithManifest();
        r.acceptOnly([]);
        const task = createUnlTask(baseDeps(r, async () => Result.ok([parsed(snapshot)])));

        await task.run(ctx);

        expect(r.snapshots).toEqual([snapshot]);
        expect(r.manifests).toEqual([]);
        expect(r.facts).toEqual([result('success', publisher.uri, 1)]);
    });

    it('records internal before surfacing a cache-warm exception', async () => {
        const r = recorder();
        r.failCache(new Error('cache failed'));
        const task = createUnlTask(baseDeps(r, async () => Result.ok([parsed(snapshotWithManifest())])));

        const error = await runAndCapture(task);

        expect(error).toBeInstanceOf(AggregateError);
        expect(r.snapshots).toHaveLength(1);
        expect(r.manifests).toEqual([]);
        expect(r.facts).toEqual([result('internal')]);
    });

    it('finalizes cancellation during a store before drain and ignores late settlement', async () => {
        const controller = new AbortController();
        const r = recorder();
        const storeGate = deferred<Result<readonly VerifiedManifestObservation[], UnlStoreError>>();
        let started!: () => void;
        const storeStarted = new Promise<void>((resolve) => {
            started = resolve;
        });
        const store: UnlStore = {
            recordPublisherUnlSnapshot: async (snapshot) => {
                r.snapshots.push(snapshot);
                started();
                return storeGate.promise;
            },
        };
        const task = createUnlTask({
            ...baseDeps(r, async () => Result.ok([parsed(snapshotWithManifest())])),
            store,
        });

        const run = task.run({ ...ctx, signal: controller.signal });
        await storeStarted;
        controller.abort();
        await run;

        expect(r.facts).toEqual([result('cancel')]);
        expect(r.manifests).toEqual([]);
        storeGate.resolve(Result.ok([]));
        await new Promise<void>((resolve) => setImmediate(resolve));
        expect(r.facts).toEqual([result('cancel')]);
        expect(r.manifests).toEqual([]);
    });

    it('waits for launched siblings, retains internal, then surfaces unexpected failure', async () => {
        const r = recorder();
        const secondPublisher = { ...publisher, uri: 'https://vl-2.example/validator-list.json' };
        const siblingGate = deferred<Result<readonly ParsedUnlSnapshot[], FetchError>>();
        let siblingStarted!: () => void;
        const siblingStart = new Promise<void>((resolve) => {
            siblingStarted = resolve;
        });
        const fetchUnlSnapshots: FetchUnlSnapshots = async ({ uri }) => {
            if (uri === publisher.uri) throw new Error('unexpected publisher failure');
            siblingStarted();
            return siblingGate.promise;
        };
        const task = createUnlTask({
            ...baseDeps(r, fetchUnlSnapshots),
            publishers: [publisher, secondPublisher],
            concurrency: 2,
        });

        const run = runAndCapture(task);
        await siblingStart;
        let settled = false;
        void run.finally(() => {
            settled = true;
        });
        await new Promise<void>((resolve) => setImmediate(resolve));
        expect(settled).toBe(false);
        siblingGate.resolve(Result.ok([]));

        const error = await run;
        expect(error).toBeInstanceOf(AggregateError);
        expect(r.facts).toEqual([result('internal'), result('success', secondPublisher.uri)]);
    });

    it('does not start or emit for queued publishers after cancellation', async () => {
        const controller = new AbortController();
        const r = recorder();
        const secondPublisher = { ...publisher, uri: 'https://vl-2.example/validator-list.json' };
        const fetched: string[] = [];
        const fetchUnlSnapshots: FetchUnlSnapshots = async ({ uri }) => {
            fetched.push(uri);
            controller.abort();
            return Result.ok([]);
        };
        const task = createUnlTask({
            ...baseDeps(r, fetchUnlSnapshots),
            publishers: [publisher, secondPublisher],
            concurrency: 1,
        });

        await task.run({ ...ctx, signal: controller.signal });

        expect(fetched).toEqual([publisher.uri]);
        expect(r.facts).toEqual([result('cancel')]);
    });

    it('bounds publisher fetch concurrency and emits one result per started branch', async () => {
        const r = recorder();
        let active = 0;
        let maxActive = 0;
        let started = 0;
        const releases: Array<() => void> = [];
        const waitForStarted = async (count: number): Promise<void> => {
            while (started < count) await new Promise<void>((resolve) => setImmediate(resolve));
        };
        const fetchUnlSnapshots: FetchUnlSnapshots = async () => {
            active++;
            started++;
            maxActive = Math.max(maxActive, active);
            await new Promise<void>((resolve) => releases.push(resolve));
            active--;
            return Result.ok([]);
        };
        const publishers = [
            publisher,
            { ...publisher, uri: 'https://vl-2.example/validator-list.json' },
            { ...publisher, uri: 'https://vl-3.example/validator-list.json' },
        ];
        const task = createUnlTask({ ...baseDeps(r, fetchUnlSnapshots), publishers, concurrency: 2 });

        const run = task.run(ctx);
        await waitForStarted(2);
        expect(maxActive).toBe(2);
        releases.shift()?.();
        await waitForStarted(3);
        for (const release of releases.splice(0)) release();
        await run;

        expect(r.facts).toEqual(publishers.map((entry) => result('success', entry.uri)));
    });

    it('retains two per-subject failures within five minutes at the nominal 180-second cadence', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        jest.setSystemTime(attemptStartedAt);
        const r = recorder();
        const scheduler = new Scheduler({ logger: silentLogger });
        const task = createUnlTask({
            ...baseDeps(r, async () => Result.err(new FetchError('dns'))),
            intervalMs: 180_000,
            now: () => new Date(Date.now()),
        });
        scheduler.register(task);

        try {
            await scheduler.start();
            await new Promise<void>((resolve) => setImmediate(resolve));
            jest.advanceTimersByTime(180_000);
            await new Promise<void>((resolve) => setImmediate(resolve));

            expect(r.facts).toHaveLength(2);
            const results = r.facts.map((fact) => {
                if (fact.factType !== 'unl_probe_result') throw new Error('expected UNL probe result');
                return fact.payload;
            });
            expect(results.map((payload) => payload.subject)).toEqual([publisher.uri, publisher.uri]);
            expect(results.map((payload) => payload.observedAt)).toEqual([
                attemptStartedAt,
                new Date(attemptStartedAt.getTime() + 180_000),
            ]);
        } finally {
            await scheduler.stop();
            jest.useRealTimers();
        }
    });

    it('persists one cancel before Writer drain while a store stays pending beyond the producer cap', async () => {
        jest.useFakeTimers({ doNotFake: ['setImmediate'] });
        const r = recorder();
        const storeGate = deferred<Result<readonly VerifiedManifestObservation[], UnlStoreError>>();
        let markStoreStarted!: () => void;
        const storeStarted = new Promise<void>((resolve) => {
            markStoreStarted = resolve;
        });
        let storeCalls = 0;
        const store: UnlStore = {
            recordPublisherUnlSnapshot: async (snapshot) => {
                storeCalls++;
                r.snapshots.push(snapshot);
                markStoreStarted();
                return storeGate.promise;
            },
        };
        const persisted: Fact[] = [];
        const persistFactBatch: PersistFactBatch = async (batch) => {
            persisted.push(...batch.facts);
        };
        const writer = new Writer({
            persistFactBatch,
            logger: silentLogger,
            maxBufferedFacts: 10,
            batchSize: 10,
            flushIntervalMs: 100_000,
        });
        const scheduler = new Scheduler({ logger: silentLogger });
        const queuedPublisher = { ...publisher, uri: 'https://queued.example/validator-list.json' };
        const task = createUnlTask({
            ...baseDeps(r, async () => Result.ok([parsed(snapshotWithManifest())])),
            publishers: [publisher, queuedPublisher],
            concurrency: 1,
            writer,
            store,
        });
        scheduler.register(task);

        try {
            await writer.start();
            await scheduler.start();
            await storeStarted;
            await scheduler.stop();
            jest.advanceTimersByTime(PRODUCER_SHUTDOWN_SETTLE_CAP_MS + 1);
            await writer.stop();

            expect(storeCalls).toBe(1);
            expect(persisted).toEqual([result('cancel')]);
            expect(r.manifests).toEqual([]);

            storeGate.resolve(Result.ok([]));
            await new Promise<void>((resolve) => setImmediate(resolve));
            expect(persisted).toEqual([result('cancel')]);
            expect(r.manifests).toEqual([]);
        } finally {
            storeGate.resolve(Result.ok([]));
            await scheduler.stop();
            await writer.stop().catch(() => undefined);
            jest.useRealTimers();
        }
    });

    it('surfaces changelog admission failure instead of silently losing the result', async () => {
        const r = recorder();
        const admissionError = new Error('changelog queue saturated');
        const task = createUnlTask({
            ...baseDeps(r, async () => Result.ok([])),
            writer: {
                enqueue() {
                    throw admissionError;
                },
            },
        });

        const error = await runAndCapture(task);

        expect(error).toBeInstanceOf(AggregateError);
        expect((error as AggregateError).errors).toContain(admissionError);
        expect(r.facts).toEqual([]);
    });
});
