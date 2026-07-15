import { describe, expect, it } from '@jest/globals';
import {
    classifyManifestSequence,
    Result,
    type VerifiedManifestObservation,
    type ManifestSequence,
    type PublisherMasterPublicKey,
    type PublisherSigningPublicKey,
    type UnlListSequence,
    type UnlSnapshotObservation,
    type ValidatorMasterPublicKey,
    type ValidatorSigningPublicKey,
} from '@vhs-plus/domain';
import {
    IdentityIngestionEventReason,
    identityIngestionRejection,
    makeUnlRefreshSucceededEvent,
    type Fact,
} from '@vhs-plus/facts';
import type { ParsedUnlSnapshot, ValidatorListPublisherConfig } from '@vhs-plus/xrpl';
import type { ErrorLogFields, LogFields, Logger } from '../../../src/runtime/logger.ts';
import type { ManifestCacheSink } from '../../../src/workers/identity/accepted-manifest.ts';
import { createUnlTask, type FetchUnlSnapshots } from '../../../src/workers/unl/task.ts';
import type { UnlStore, UnlStoreError } from '../../../src/workers/unl/store.ts';
import { silentLogger } from '../../support/logger.ts';

const now = (): Date => new Date('2026-05-01T00:00:00.000Z');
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
    readonly reason: string;

    constructor(reason: string) {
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

function identityRejectionPayload(args: Parameters<typeof identityIngestionRejection>[0]) {
    const payload = identityIngestionRejection(args);
    return expect.objectContaining({
        observedAt: payload.observedAt,
        kind: payload.kind,
        subject: payload.subject,
        reason: payload.reason,
    });
}

function recorder() {
    const facts: Fact[] = [];
    const snapshots: UnlSnapshotObservation[] = [];
    const manifests: VerifiedManifestObservation[] = [];
    let storeError: UnlStoreError | null = null;
    let acceptedOverride: readonly VerifiedManifestObservation[] | null = null;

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
        acceptOnly: (manifests: readonly VerifiedManifestObservation[]) => {
            acceptedOverride = manifests;
        },
    };
}

function baseDeps(r: ReturnType<typeof recorder>, fetchUnlSnapshots: FetchUnlSnapshots) {
    return {
        publishers: [publisher],
        intervalMs: 60000,
        timeoutMs: 10000,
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

// The fetch dependency returns parsed blobs paired with their expired-at-fetch outcome, so tests wrap a
// snapshot in that envelope. Fresh unless a case opts into expiry.
function parsed(snapshot: UnlSnapshotObservation, expired = false): ParsedUnlSnapshot {
    return { snapshot, expired };
}

function snapshotWithManifest(): UnlSnapshotObservation {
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
    });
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
        expect(r.snapshots).toHaveLength(0);
    });

    it('enqueues and logs an identity diagnostic when fetching or parsing fails', async () => {
        // The reason string is produced by the xrpl layer's closed unions and forwarded verbatim, so the
        // test uses the wire literal rather than a facts-registry mirror.
        const unlFetchFailed = 'unl_fetch_failed';
        const r = recorder();
        const logs = recordingLogger();
        const task = createUnlTask({
            ...baseDeps(r, async () => Result.err(new FetchError(unlFetchFailed))),
            logger: logs.logger,
        });

        await task.run(ctx);

        expect(r.snapshots).toHaveLength(0);
        expect(r.facts).toEqual([
            expect.objectContaining({
                factType: 'collector_event',
                payload: identityRejectionPayload({
                    observedAt: now(),
                    subject: publisher.uri,
                    reason: unlFetchFailed,
                }),
            }),
        ]);
        expect(logs.warns).toEqual([
            expect.objectContaining({
                module: 'unl',
                data: { publisher: publisher.name, reason: unlFetchFailed },
            }),
        ]);
    });

    it('logs a credentialed publisher URI only by configured publisher name', async () => {
        const credentialedPublisher: ValidatorListPublisherConfig = {
            ...publisher,
            name: 'Private Publisher',
            uri: 'https://user:password@publisher.example/list?token=secret',
        };
        const snapshot = unlSnapshot({
            publisherName: credentialedPublisher.name,
            sourceUri: credentialedPublisher.uri,
        });
        const logs = recordingLogger();
        const successRecorder = recorder();
        const successTask = createUnlTask({
            ...baseDeps(successRecorder, async () => Result.ok([parsed(snapshot)])),
            publishers: [credentialedPublisher],
            logger: logs.logger,
        });

        await successTask.run(ctx);

        const failureRecorder = recorder();
        failureRecorder.failStore(new StoreError('PostgresOperationFailed'));
        const failureTask = createUnlTask({
            ...baseDeps(failureRecorder, async () => Result.ok([parsed(snapshot)])),
            publishers: [credentialedPublisher],
            logger: logs.logger,
        });

        await failureTask.run(ctx);

        const fetchRecorder = recorder();
        const fetchTask = createUnlTask({
            ...baseDeps(fetchRecorder, async () => Result.err(new FetchError('unl_fetch_failed'))),
            publishers: [credentialedPublisher],
            logger: logs.logger,
        });

        await fetchTask.run(ctx);

        expect(logs.infos[0]?.data).toMatchObject({ publisher: credentialedPublisher.name });
        expect(logs.errors[0]?.data).toMatchObject({ publisher: credentialedPublisher.name });
        expect(logs.warns[0]?.data).toMatchObject({ publisher: credentialedPublisher.name });
        expect(JSON.stringify({ infos: logs.infos, warns: logs.warns, errors: logs.errors })).not.toMatch(
            /password|token=secret/,
        );
    });

    it('propagates cancellation to the fetch and emits no diagnostic after shutdown', async () => {
        const controller = new AbortController();
        const r = recorder();
        const logs = recordingLogger();
        let seenSignal: AbortSignal | undefined;
        const task = createUnlTask({
            ...baseDeps(r, async (opts) => {
                seenSignal = opts.signal;
                controller.abort();
                return Result.err(new FetchError('unl_fetch_failed'));
            }),
            logger: logs.logger,
        });

        await task.run({ ...ctx, signal: controller.signal });

        expect(seenSignal).toBe(controller.signal);
        expect(r.snapshots).toHaveLength(0);
        expect(r.facts).toHaveLength(0);
        expect(logs.warns).toHaveLength(0);
    });

    it('rejects an expired snapshot: emits the diagnostic, does not store it, and does not warm the cache', async () => {
        const r = recorder();
        const logs = recordingLogger();
        const task = createUnlTask({
            ...baseDeps(r, async () => Result.ok([parsed(snapshotWithManifest(), true)])),
            logger: logs.logger,
        });

        await task.run(ctx);

        expect(r.snapshots).toHaveLength(0);
        expect(r.manifests).toHaveLength(0);
        expect(r.facts).toEqual([
            expect.objectContaining({
                payload: identityRejectionPayload({
                    observedAt: now(),
                    subject: publisher.uri,
                    reason: IdentityIngestionEventReason.unlExpiredWhenFetched,
                }),
            }),
        ]);
        expect(logs.warns).toEqual([
            expect.objectContaining({
                module: 'unl',
                data: { publisher: publisher.name, reason: IdentityIngestionEventReason.unlExpiredWhenFetched },
            }),
        ]);
    });

    it('rejects an expired blob but still persists a fresh blob in the same run', async () => {
        const r = recorder();
        const fresh = snapshotWithManifest();
        const task = createUnlTask(
            baseDeps(r, async () => Result.ok([parsed(unlSnapshot(), true), parsed(fresh, false)])),
        );

        await task.run(ctx);

        expect(r.snapshots).toEqual([fresh]);
        expect(r.manifests).toHaveLength(1);
        expect(r.facts).toEqual([
            expect.objectContaining({
                payload: expect.objectContaining({ reason: IdentityIngestionEventReason.unlExpiredWhenFetched }),
            }),
            makeUnlRefreshSucceededEvent({ observedAt: now(), subject: publisher.uri, count: 1 }),
        ]);
    });

    it('emits one success with zero entries for an empty publisher response', async () => {
        const r = recorder();
        const task = createUnlTask(baseDeps(r, async () => Result.ok([])));

        await task.run(ctx);

        expect(r.snapshots).toEqual([]);
        expect(r.facts).toEqual([
            makeUnlRefreshSucceededEvent({ observedAt: now(), subject: publisher.uri, count: 0 }),
        ]);
    });

    it('emits one success after every fresh snapshot stores and sums their response entries', async () => {
        const r = recorder();
        const first = snapshotWithManifest();
        const second = snapshotWithManifest();
        const task = createUnlTask(baseDeps(r, async () => Result.ok([parsed(first), parsed(second)])));

        await task.run(ctx);

        expect(r.snapshots).toEqual([first, second]);
        expect(r.facts).toEqual([
            makeUnlRefreshSucceededEvent({ observedAt: now(), subject: publisher.uri, count: 2 }),
        ]);
    });

    it('does not emit success while a publisher snapshot store write is still in flight', async () => {
        const r = recorder();
        const snapshot = snapshotWithManifest();
        let markStarted: () => void = () => undefined;
        const started = new Promise<void>((resolve) => {
            markStarted = resolve;
        });
        let releaseStore: () => void = () => undefined;
        const storeGate = new Promise<void>((resolve) => {
            releaseStore = resolve;
        });
        const store: UnlStore = {
            recordPublisherUnlSnapshot: async (stored) => {
                r.snapshots.push(stored);
                markStarted();
                await storeGate;
                return Result.ok([]);
            },
        };
        const task = createUnlTask({
            ...baseDeps(r, async () => Result.ok([parsed(snapshot)])),
            store,
        });

        const run = task.run(ctx);
        await started;
        expect(r.facts).toEqual([]);

        releaseStore();
        await run;
        expect(r.facts).toEqual([
            makeUnlRefreshSucceededEvent({ observedAt: now(), subject: publisher.uri, count: 1 }),
        ]);
    });

    it('classifies and logs a generic store failure without warming the signing-key cache', async () => {
        const r = recorder();
        const logs = recordingLogger();
        r.failStore(new StoreError('PostgresOperationFailed'));
        const task = createUnlTask({
            ...baseDeps(r, async () => Result.ok([parsed(snapshotWithManifest())])),
            logger: logs.logger,
        });

        await task.run(ctx);

        expect(r.snapshots).toHaveLength(1);
        expect(r.manifests).toHaveLength(0);
        expect(r.facts).toEqual([
            expect.objectContaining({
                payload: expect.objectContaining({ reason: IdentityIngestionEventReason.unlStoreFailed }),
            }),
        ]);
        expect(logs.errors).toEqual([
            expect.objectContaining({
                module: 'unl',
                data: { publisher: publisher.name, reason: IdentityIngestionEventReason.unlStoreFailed },
            }),
        ]);
    });

    it('classifies an explicitly tagged sequence conflict', async () => {
        const r = recorder();
        r.failStore(new StoreError('UnlSequenceConflict'));
        const task = createUnlTask(baseDeps(r, async () => Result.ok([parsed(unlSnapshot())])));

        await task.run(ctx);

        expect(r.facts).toEqual([
            expect.objectContaining({
                payload: expect.objectContaining({ reason: IdentityIngestionEventReason.unlSequenceConflict }),
            }),
        ]);
    });

    it('classifies a publisher manifest conflict as the same permanent sequence conflict', async () => {
        const r = recorder();
        r.failStore(new StoreError('PublisherManifestConflict'));
        const task = createUnlTask(baseDeps(r, async () => Result.ok([parsed(unlSnapshot())])));

        await task.run(ctx);

        // A divergent publisher manifest for one sequence is permanent, so it maps to unlSequenceConflict,
        // never the transient unlStoreFailed that reads as a retryable DB failure.
        expect(r.facts).toEqual([
            expect.objectContaining({
                payload: expect.objectContaining({ reason: IdentityIngestionEventReason.unlSequenceConflict }),
            }),
        ]);
    });

    it('warms the signing-key cache after a snapshot is stored', async () => {
        const r = recorder();
        const snapshot = snapshotWithManifest();
        const task = createUnlTask(baseDeps(r, async () => Result.ok([parsed(snapshot)])));

        await task.run(ctx);

        expect(r.facts).toEqual([
            makeUnlRefreshSucceededEvent({ observedAt: now(), subject: publisher.uri, count: 1 }),
        ]);
        expect(r.manifests).toEqual([
            {
                evidence: 'verified',
                masterKey,
                seq: manifestSeq,
                signingKey,
                observedAt: snapshot.acceptedAt,
                domain: 'example.com',
                revoked: false,
                manifestHex: 'validator-manifest',
            },
        ]);
    });

    it('uses response entries for success even when the store accepts no embedded manifests', async () => {
        const r = recorder();
        const snapshot = snapshotWithManifest();
        r.acceptOnly([]);
        const task = createUnlTask(baseDeps(r, async () => Result.ok([parsed(snapshot)])));

        await task.run(ctx);

        expect(r.snapshots).toEqual([snapshot]);
        expect(r.manifests).toEqual([]);
        expect(r.facts).toEqual([
            makeUnlRefreshSucceededEvent({ observedAt: now(), subject: publisher.uri, count: 1 }),
        ]);
    });

    it('emits success again when the same publisher response is durably replayed', async () => {
        const r = recorder();
        const snapshot = unlSnapshot({
            entries: [{ validatorMasterKey: masterKey, manifest: null }],
        });
        const task = createUnlTask(baseDeps(r, async () => Result.ok([parsed(snapshot)])));

        await task.run(ctx);
        await task.run(ctx);

        expect(r.snapshots).toEqual([snapshot, snapshot]);
        expect(r.facts).toEqual([
            makeUnlRefreshSucceededEvent({ observedAt: now(), subject: publisher.uri, count: 1 }),
            makeUnlRefreshSucceededEvent({ observedAt: now(), subject: publisher.uri, count: 1 }),
        ]);
    });

    it('emits no success when any fresh snapshot store write fails', async () => {
        const r = recorder();
        const first = snapshotWithManifest();
        const second = snapshotWithManifest();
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
        expect(r.facts).toEqual([
            expect.objectContaining({
                payload: expect.objectContaining({ reason: IdentityIngestionEventReason.unlStoreFailed }),
            }),
        ]);
    });

    it('does not warm or diagnose when cancellation arrives as the completed store returns', async () => {
        const controller = new AbortController();
        const r = recorder();
        const snapshot = snapshotWithManifest();
        const accepted = { ...snapshot.entries[0]!.manifest!, observedAt: snapshot.acceptedAt };
        const store: UnlStore = {
            recordPublisherUnlSnapshot: async (stored) => {
                r.snapshots.push(stored);
                controller.abort();
                return Result.ok([accepted]);
            },
        };
        const task = createUnlTask({
            ...baseDeps(r, async () => Result.ok([parsed(snapshot)])),
            store,
        });

        await task.run({ ...ctx, signal: controller.signal });

        expect(r.snapshots).toEqual([snapshot]);
        expect(r.manifests).toEqual([]);
        expect(r.facts).toEqual([]);
    });

    it('waits for every launched publisher when one branch throws unexpectedly', async () => {
        const r = recorder();
        const logs = recordingLogger();
        const secondPublisher = { ...publisher, uri: 'https://vl-2.example/validator-list.json' };
        let releaseSibling: () => void = () => undefined;
        const siblingGate = new Promise<void>((resolve) => {
            releaseSibling = resolve;
        });
        let siblingStarted: () => void = () => undefined;
        const siblingStart = new Promise<void>((resolve) => {
            siblingStarted = resolve;
        });
        const fetchUnlSnapshots: FetchUnlSnapshots = async ({ uri }) => {
            if (uri === publisher.uri) {
                throw new Error('unexpected publisher failure');
            }
            siblingStarted();
            await siblingGate;
            return Result.ok([]);
        };
        const task = createUnlTask({
            ...baseDeps(r, fetchUnlSnapshots),
            publishers: [publisher, secondPublisher],
            concurrency: 2,
            logger: logs.logger,
        });

        let settled = false;
        const run = Promise.resolve(task.run(ctx))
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
            expect.objectContaining({ message: 'unexpected publisher failure' }),
        ]);
        expect(logs.errors).toEqual([
            expect.objectContaining({
                data: { publisher: publisher.name },
                err: expect.objectContaining({ message: 'unexpected publisher failure' }),
            }),
        ]);
    });

    it('does not start queued publishers after cancellation', async () => {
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
        expect(r.snapshots).toEqual([]);
        expect(r.facts).toEqual([]);
    });

    it('bounds publisher fetch concurrency', async () => {
        const r = recorder();
        let active = 0;
        let maxActive = 0;
        let started = 0;
        const releases: Array<() => void> = [];
        const startedWaiters: Array<() => void> = [];
        const waitForStarted = async (count: number): Promise<void> => {
            if (started >= count) {
                return;
            }
            await new Promise<void>((resolve) => {
                startedWaiters.push(() => {
                    if (started >= count) {
                        resolve();
                    }
                });
            });
        };
        const fetchUnlSnapshots: FetchUnlSnapshots = async () => {
            active++;
            started++;
            maxActive = Math.max(maxActive, active);
            for (const waiter of startedWaiters.splice(0)) {
                waiter();
            }
            await new Promise<void>((resolve) => releases.push(resolve));
            active--;
            return Result.ok([]);
        };
        const task = createUnlTask({
            ...baseDeps(r, fetchUnlSnapshots),
            publishers: [
                publisher,
                { ...publisher, uri: 'https://vl-2.example/validator-list.json' },
                { ...publisher, uri: 'https://vl-3.example/validator-list.json' },
            ],
            concurrency: 2,
        });

        const run = task.run(ctx);
        await waitForStarted(2);
        expect(started).toBe(2);
        expect(maxActive).toBe(2);

        releases.shift()?.();
        await waitForStarted(3);
        expect(started).toBe(3);
        expect(maxActive).toBe(2);

        for (const release of releases.splice(0)) {
            release();
        }
        await run;
        expect(r.snapshots).toHaveLength(0);
    });
});
