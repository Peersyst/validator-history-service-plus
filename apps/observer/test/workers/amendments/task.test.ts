import { describe, expect, it } from '@jest/globals';
import {
    Result,
    type AmendmentFeatureObservation,
    type AmendmentFeatureSnapshotObservation,
    type AmendmentId,
} from '@vhs-plus/domain';
import {
    AmendmentRefreshRejectedReason,
    makeAmendmentRefreshRejectedEvent,
    makeAmendmentRefreshSucceededEvent,
    type Fact,
} from '@vhs-plus/facts';
import { AmendmentRpcError } from '@vhs-plus/xrpl';
import type { ErrorLogFields, LogFields, Logger } from '../../../src/runtime/logger.ts';
import { createAmendmentRefreshTask, type FetchAmendments } from '../../../src/workers/amendments/task.ts';
import type { AmendmentStore, AmendmentStoreError } from '../../../src/workers/amendments/store.ts';
import { silentLogger } from '../../support/logger.ts';

const observedAt = new Date('2026-07-07T00:00:00.000Z');
const primaryUrl = 'https://rpc-one.example';
const secondaryUrl = 'https://rpc-two.example';
const amendmentId = 'A'.repeat(64) as AmendmentId;

const now = (): Date => new Date(observedAt);

type AmendmentRpcReason = ConstructorParameters<typeof AmendmentRpcError>[0];

type AmendmentFetchStep =
    | {
          readonly kind: 'ok';
          readonly amendments: readonly AmendmentFeatureObservation[];
          readonly abort?: AbortController;
      }
    | {
          readonly kind: 'error';
          readonly reason: AmendmentRpcReason;
          readonly abort?: AbortController;
      };

class StoreError extends Error {
    constructor(message = 'store failed') {
        super(message);
        this.name = 'StoreError';
    }
}

function taskContext(signal = new AbortController().signal) {
    return { task: 'amendment-refresh', signal, logger: silentLogger };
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
    const snapshots: AmendmentFeatureSnapshotObservation[] = [];
    const storeResults: Array<Result<void, AmendmentStoreError>> = [];
    const store: AmendmentStore = {
        recordFeatureSnapshot: async (snapshot) => {
            snapshots.push(snapshot);
            return storeResults.shift() ?? Result.ok();
        },
    };

    return {
        facts,
        snapshots,
        store,
        writer: { enqueue: (fact: Fact) => facts.push(fact) },
        failNextStore: (error: AmendmentStoreError) => {
            storeResults.push(Result.err(error));
        },
    };
}

function baseDeps(
    r: ReturnType<typeof recorder>,
    fetchAmendments: FetchAmendments,
    rpcUrls: readonly string[] = [primaryUrl],
) {
    return {
        rpcUrls,
        intervalMs: 60000,
        timeoutMs: 2500,
        writer: r.writer,
        store: r.store,
        logger: silentLogger,
        now,
        fetchAmendments,
    };
}

function scriptedFetch(steps: readonly AmendmentFetchStep[]): {
    readonly fetchAmendments: FetchAmendments;
    readonly calls: Array<Parameters<FetchAmendments>[0]>;
} {
    const queue = [...steps];
    const calls: Array<Parameters<FetchAmendments>[0]> = [];
    const fetchAmendments: FetchAmendments = async (args) => {
        calls.push(args);
        const step = queue.shift();
        if (step === undefined) {
            throw new Error('unexpected amendment fetch');
        }
        step.abort?.abort();
        if (step.kind === 'error') {
            return Result.err(new AmendmentRpcError(step.reason, step.reason));
        }
        return Result.ok(step.amendments);
    };
    return { fetchAmendments, calls };
}

function feature(overrides: Partial<AmendmentFeatureObservation> = {}): AmendmentFeatureObservation {
    return {
        amendmentId,
        name: 'TestAmendment',
        enabled: true,
        majorityAt: null,
        ...overrides,
    };
}

function snapshot(amendments: readonly AmendmentFeatureObservation[]): AmendmentFeatureSnapshotObservation {
    return {
        observedAt: now(),
        amendments,
    };
}

function refreshSucceeded(amendments: readonly AmendmentFeatureObservation[], subject = primaryUrl): Fact {
    return makeAmendmentRefreshSucceededEvent({
        observedAt: now(),
        subject,
        count: amendments.length,
    });
}

describe('createAmendmentRefreshTask', () => {
    it('exposes a one-argument worker fetch contract', () => {
        const argumentCount: 1 = 1 as Parameters<FetchAmendments>['length'];

        expect(argumentCount).toBe(1);
    });

    it('does not run on start or fetch when no rpc urls are configured', async () => {
        const r = recorder();
        const fetch = scriptedFetch([]);
        const task = createAmendmentRefreshTask({
            ...baseDeps(r, fetch.fetchAmendments, []),
            rpcUrls: [],
        });

        await task.run(taskContext());

        expect(task.runOnStart).toBe(false);
        expect(fetch.calls).toHaveLength(0);
        expect(r.facts).toEqual([]);
        expect(r.snapshots).toEqual([]);
    });

    it('warns on a failed url and stores the first valid amendment response from the pool', async () => {
        const r = recorder();
        const logs = recordingLogger();
        const amendments = [feature()];
        const fetch = scriptedFetch([
            { kind: 'error', reason: 'amendment_rpc_failed' },
            { kind: 'ok', amendments },
        ]);
        const task = createAmendmentRefreshTask({
            ...baseDeps(r, fetch.fetchAmendments, [primaryUrl, secondaryUrl]),
            logger: logs.logger,
        });
        const ctx = taskContext();

        await task.run(ctx);

        expect(fetch.calls).toEqual([
            expect.objectContaining({ url: primaryUrl, timeoutMs: 2500, signal: ctx.signal }),
            expect.objectContaining({ url: secondaryUrl, timeoutMs: 2500, signal: ctx.signal }),
        ]);
        expect(logs.warns).toEqual([
            expect.objectContaining({
                module: 'amendments',
                data: { endpoint: primaryUrl, reason: 'amendment_rpc_failed' },
            }),
        ]);
        expect(r.facts).toEqual([refreshSucceeded(amendments, secondaryUrl)]);
        expect(r.snapshots).toEqual([snapshot(amendments)]);
    });

    it('logs credentialed RPC URLs only as sanitized origins', async () => {
        const failedUrl = 'https://user:password@rpc-one.example/private?token=failed-secret';
        const successfulUrl = 'https://other:credential@rpc-two.example/private?token=success-secret';
        const amendments = [feature()];
        const logs = recordingLogger();
        const successRecorder = recorder();
        const successFetch = scriptedFetch([
            { kind: 'error', reason: 'amendment_rpc_failed' },
            { kind: 'ok', amendments },
        ]);
        const successTask = createAmendmentRefreshTask({
            ...baseDeps(successRecorder, successFetch.fetchAmendments, [failedUrl, successfulUrl]),
            logger: logs.logger,
        });

        await successTask.run(taskContext());

        const failureRecorder = recorder();
        failureRecorder.failNextStore(new StoreError());
        const failureFetch = scriptedFetch([{ kind: 'ok', amendments }]);
        const failureTask = createAmendmentRefreshTask({
            ...baseDeps(failureRecorder, failureFetch.fetchAmendments, [successfulUrl]),
            logger: logs.logger,
        });

        await failureTask.run(taskContext());

        expect(logs.warns[0]?.data).toMatchObject({ endpoint: 'https://rpc-one.example' });
        expect(logs.infos[0]?.data).toMatchObject({ endpoint: 'https://rpc-two.example' });
        expect(logs.errors[0]?.data).toMatchObject({ endpoint: 'https://rpc-two.example' });
        expect(JSON.stringify(logs)).not.toMatch(/password|credential|failed-secret|success-secret/);
    });

    it('stores the first successful amendment response without reading later urls', async () => {
        const r = recorder();
        const first = [feature({ name: 'First Catalog' })];
        const later = [feature({ name: 'Later Catalog' })];
        const fetch = scriptedFetch([
            { kind: 'ok', amendments: first },
            { kind: 'ok', amendments: later },
        ]);
        const task = createAmendmentRefreshTask(baseDeps(r, fetch.fetchAmendments, [primaryUrl, secondaryUrl]));

        await task.run(taskContext());

        expect(fetch.calls.map((call) => call.url)).toEqual([primaryUrl]);
        expect(r.snapshots).toEqual([snapshot(first)]);
        expect(r.facts).toEqual([refreshSucceeded(first)]);
    });

    it('does not emit success while the amendment snapshot store write is still in flight', async () => {
        const r = recorder();
        const amendments = [feature()];
        const fetch = scriptedFetch([{ kind: 'ok', amendments }]);
        let markStarted: () => void = () => undefined;
        const started = new Promise<void>((resolve) => {
            markStarted = resolve;
        });
        let releaseStore: () => void = () => undefined;
        const storeGate = new Promise<void>((resolve) => {
            releaseStore = resolve;
        });
        const store: AmendmentStore = {
            recordFeatureSnapshot: async (stored) => {
                r.snapshots.push(stored);
                markStarted();
                await storeGate;
                return Result.ok();
            },
        };
        const task = createAmendmentRefreshTask({
            ...baseDeps(r, fetch.fetchAmendments),
            store,
        });

        const run = task.run(taskContext());
        await started;
        expect(r.facts).toEqual([]);

        releaseStore();
        await run;
        expect(r.facts).toEqual([refreshSucceeded(amendments)]);
    });

    it('emits one fetch_failed event when every url has a transport failure', async () => {
        const r = recorder();
        const fetch = scriptedFetch([
            { kind: 'error', reason: 'amendment_rpc_failed' },
            { kind: 'error', reason: 'amendment_rpc_failed' },
        ]);
        const task = createAmendmentRefreshTask(baseDeps(r, fetch.fetchAmendments, [primaryUrl, secondaryUrl]));

        await task.run(taskContext());

        expect(r.snapshots).toEqual([]);
        expect(r.facts).toEqual([
            makeAmendmentRefreshRejectedEvent({
                observedAt: now(),
                subject: null,
                reason: AmendmentRefreshRejectedReason.fetchFailed,
                count: 2,
            }),
        ]);
    });

    it('attributes a whole-pool invalid response event to the last invalid answering url', async () => {
        const r = recorder();
        const fetch = scriptedFetch([
            { kind: 'error', reason: 'amendment_rpc_invalid' },
            { kind: 'error', reason: 'amendment_rpc_failed' },
        ]);
        const task = createAmendmentRefreshTask(baseDeps(r, fetch.fetchAmendments, [primaryUrl, secondaryUrl]));

        await task.run(taskContext());

        expect(r.snapshots).toEqual([]);
        expect(r.facts).toEqual([
            makeAmendmentRefreshRejectedEvent({
                observedAt: now(),
                subject: primaryUrl,
                reason: AmendmentRefreshRejectedReason.responseInvalid,
                count: 2,
            }),
        ]);
    });

    it('composes observedAt from the injected clock on successful writes', async () => {
        const r = recorder();
        const amendments = [feature({ enabled: false })];
        const fetch = scriptedFetch([{ kind: 'ok', amendments }]);
        const task = createAmendmentRefreshTask(baseDeps(r, fetch.fetchAmendments));

        await task.run(taskContext());

        expect(r.snapshots).toEqual([snapshot(amendments)]);
        expect(r.facts).toEqual([refreshSucceeded(amendments)]);
    });

    it('passes a non-null on-ledger majority timestamp to the store unchanged', async () => {
        const r = recorder();
        const majorityAt = new Date('2026-06-23T10:15:30.000Z');
        const amendments = [feature({ majorityAt })];
        const fetch = scriptedFetch([{ kind: 'ok', amendments }]);
        const task = createAmendmentRefreshTask(baseDeps(r, fetch.fetchAmendments));

        await task.run(taskContext());

        expect(r.snapshots).toEqual([snapshot(amendments)]);
        expect(r.snapshots[0]?.amendments[0]?.majorityAt).toBe(majorityAt);
        expect(r.facts).toEqual([refreshSucceeded(amendments)]);
    });

    it('emits success with zero amendments for an empty merged response', async () => {
        const r = recorder();
        const fetch = scriptedFetch([{ kind: 'ok', amendments: [] }]);
        const task = createAmendmentRefreshTask(baseDeps(r, fetch.fetchAmendments));

        await task.run(taskContext());

        expect(r.snapshots).toEqual([snapshot([])]);
        expect(r.facts).toEqual([refreshSucceeded([])]);
    });

    it('emits success again when an unchanged amendment response is durably replayed', async () => {
        const r = recorder();
        const amendments = [feature()];
        const fetch = scriptedFetch([
            { kind: 'ok', amendments },
            { kind: 'ok', amendments },
        ]);
        const task = createAmendmentRefreshTask(baseDeps(r, fetch.fetchAmendments));

        await task.run(taskContext());
        await task.run(taskContext());

        expect(r.snapshots).toEqual([snapshot(amendments), snapshot(amendments)]);
        expect(r.facts).toEqual([refreshSucceeded(amendments), refreshSucceeded(amendments)]);
    });

    it('emits store_failed when the amendment snapshot cannot be recorded', async () => {
        const r = recorder();
        const amendments = [feature()];
        r.failNextStore(new StoreError());
        const fetch = scriptedFetch([{ kind: 'ok', amendments }]);
        const task = createAmendmentRefreshTask(baseDeps(r, fetch.fetchAmendments));

        await task.run(taskContext());

        expect(r.snapshots).toEqual([snapshot(amendments)]);
        expect(r.facts).toEqual([
            makeAmendmentRefreshRejectedEvent({
                observedAt: now(),
                subject: primaryUrl,
                reason: AmendmentRefreshRejectedReason.storeFailed,
            }),
        ]);
    });

    it('stops after an abort during pool iteration and emits nothing after shutdown', async () => {
        const r = recorder();
        const controller = new AbortController();
        const fetch = scriptedFetch([
            { kind: 'error', reason: 'amendment_rpc_failed', abort: controller },
            { kind: 'ok', amendments: [feature()] },
        ]);
        const task = createAmendmentRefreshTask(baseDeps(r, fetch.fetchAmendments, [primaryUrl, secondaryUrl]));

        await task.run(taskContext(controller.signal));

        expect(fetch.calls).toHaveLength(1);
        expect(r.snapshots).toEqual([]);
        expect(r.facts).toEqual([]);
    });

    it('stops after an abort following a successful fetch before storing', async () => {
        const r = recorder();
        const controller = new AbortController();
        const fetch = scriptedFetch([
            { kind: 'ok', amendments: [feature()], abort: controller },
            { kind: 'ok', amendments: [feature({ name: 'Later Feature' })] },
        ]);
        const task = createAmendmentRefreshTask(baseDeps(r, fetch.fetchAmendments, [primaryUrl, secondaryUrl]));

        await task.run(taskContext(controller.signal));

        expect(fetch.calls.map((call) => call.url)).toEqual([primaryUrl]);
        expect(r.snapshots).toEqual([]);
        expect(r.facts).toEqual([]);
    });

    it('emits no success when cancellation arrives as the completed store returns', async () => {
        const r = recorder();
        const controller = new AbortController();
        const amendments = [feature()];
        const fetch = scriptedFetch([{ kind: 'ok', amendments }]);
        const store: AmendmentStore = {
            recordFeatureSnapshot: async (stored) => {
                r.snapshots.push(stored);
                controller.abort();
                return Result.ok();
            },
        };
        const task = createAmendmentRefreshTask({
            ...baseDeps(r, fetch.fetchAmendments),
            store,
        });

        await task.run(taskContext(controller.signal));

        expect(r.snapshots).toEqual([snapshot(amendments)]);
        expect(r.facts).toEqual([]);
    });
});
