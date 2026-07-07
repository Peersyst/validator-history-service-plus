import { describe, expect, it } from '@jest/globals';
import {
    Result,
    type LedgerIndex,
    type NegativeUnlSnapshotObservation,
    type ValidatorMasterPublicKey,
} from '@vhs-plus/domain';
import { NegativeUnlReadRejectedReason, makeNegativeUnlReadRejectedEvent, type Fact } from '@vhs-plus/facts';
import { NegativeUnlRpcError, type NegativeUnlRpcSnapshot } from '@vhs-plus/xrpl';
import type { ErrorLogFields, LogFields, Logger } from '../../../src/runtime/logger.ts';
import { createNegativeUnlTask, type FetchNegativeUnl } from '../../../src/workers/negative-unl/task.ts';
import type { NegativeUnlStore, NegativeUnlStoreError } from '../../../src/workers/negative-unl/store.ts';
import { silentLogger } from '../../support/logger.ts';

const observedAt = new Date('2026-07-07T00:00:00.000Z');
const ledgerCloseTime = new Date('2026-07-07T00:00:03.000Z');
const primaryUrl = 'https://rpc-one.example';
const secondaryUrl = 'https://rpc-two.example';
const validatorMasterKey = 'validator-master-key' as ValidatorMasterPublicKey;

const now = (): Date => new Date(observedAt);

type NegativeUnlRpcReason = ConstructorParameters<typeof NegativeUnlRpcError>[0];

type NegativeUnlFetchStep =
    | {
          readonly kind: 'ok';
          readonly snapshot: NegativeUnlRpcSnapshot;
          readonly abort?: AbortController;
      }
    | {
          readonly kind: 'error';
          readonly reason: NegativeUnlRpcReason;
          readonly abort?: AbortController;
      };

class StoreError extends Error {
    readonly _tag: NegativeUnlStoreError['_tag'];

    constructor(tag: NegativeUnlStoreError['_tag'] = 'PostgresOperationFailed') {
        super(tag);
        this.name = 'StoreError';
        this._tag = tag;
    }
}

function taskContext(signal = new AbortController().signal) {
    return { task: 'negative-unl-refresh', signal, logger: silentLogger };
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
    const snapshots: NegativeUnlSnapshotObservation[] = [];
    const storeResults: Array<Result<void, NegativeUnlStoreError>> = [];
    const store: NegativeUnlStore = {
        recordNegativeUnlSnapshot: async (snapshot) => {
            snapshots.push(snapshot);
            return storeResults.shift() ?? Result.ok();
        },
    };

    return {
        facts,
        snapshots,
        store,
        writer: { enqueue: (fact: Fact) => facts.push(fact) },
        failNextStore: (error: NegativeUnlStoreError) => {
            storeResults.push(Result.err(error));
        },
    };
}

function baseDeps(
    r: ReturnType<typeof recorder>,
    fetchNegativeUnl: FetchNegativeUnl,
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
        fetchNegativeUnl,
    };
}

function scriptedFetch(steps: readonly NegativeUnlFetchStep[]): {
    readonly fetchNegativeUnl: FetchNegativeUnl;
    readonly calls: Array<Parameters<FetchNegativeUnl>[0]>;
} {
    const queue = [...steps];
    const calls: Array<Parameters<FetchNegativeUnl>[0]> = [];
    const fetchNegativeUnl: FetchNegativeUnl = async (args) => {
        calls.push(args);
        const step = queue.shift();
        if (step === undefined) {
            throw new Error('unexpected negative unl fetch');
        }
        step.abort?.abort();
        if (step.kind === 'error') {
            return Result.err(new NegativeUnlRpcError(step.reason, step.reason));
        }
        return Result.ok(step.snapshot);
    };
    return { fetchNegativeUnl, calls };
}

function ledgerIndex(value: number): LedgerIndex {
    return value as LedgerIndex;
}

function rpcSnapshot(value: number, entries: NegativeUnlRpcSnapshot['entries'] = [negativeUnlEntry()]) {
    return {
        ledgerIndex: ledgerIndex(value),
        ledgerCloseTime,
        entries,
    };
}

function negativeUnlEntry(): NegativeUnlRpcSnapshot['entries'][number] {
    return {
        validatorMasterKey,
        firstLedgerSequence: ledgerIndex(900),
    };
}

function observed(snapshot: NegativeUnlRpcSnapshot): NegativeUnlSnapshotObservation {
    return {
        ...snapshot,
        observedAt: now(),
    };
}

describe('createNegativeUnlTask', () => {
    it('does not run on start or fetch when no rpc urls are configured', async () => {
        const r = recorder();
        const fetch = scriptedFetch([]);
        const task = createNegativeUnlTask({
            ...baseDeps(r, fetch.fetchNegativeUnl, []),
            rpcUrls: [],
        });

        await task.run(taskContext());

        expect(task.runOnStart).toBe(false);
        expect(fetch.calls).toHaveLength(0);
        expect(r.facts).toEqual([]);
        expect(r.snapshots).toEqual([]);
    });

    it('warns on a failed url and stores the first valid response from the pool', async () => {
        const r = recorder();
        const logs = recordingLogger();
        const snapshot = rpcSnapshot(100);
        const fetch = scriptedFetch([
            { kind: 'error', reason: 'negative_unl_rpc_failed' },
            { kind: 'ok', snapshot },
        ]);
        const task = createNegativeUnlTask({
            ...baseDeps(r, fetch.fetchNegativeUnl, [primaryUrl, secondaryUrl]),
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
                module: 'negative-unl',
                data: { url: primaryUrl, reason: 'negative_unl_rpc_failed' },
            }),
        ]);
        expect(r.facts).toEqual([]);
        expect(r.snapshots).toEqual([observed(snapshot)]);
    });

    it('emits one fetch_failed event when every url has a transport failure', async () => {
        const r = recorder();
        const fetch = scriptedFetch([
            { kind: 'error', reason: 'negative_unl_rpc_failed' },
            { kind: 'error', reason: 'negative_unl_rpc_failed' },
        ]);
        const task = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl, [primaryUrl, secondaryUrl]));

        await task.run(taskContext());

        expect(r.snapshots).toEqual([]);
        expect(r.facts).toEqual([
            makeNegativeUnlReadRejectedEvent({
                observedAt: now(),
                subject: null,
                reason: NegativeUnlReadRejectedReason.fetchFailed,
                count: 2,
            }),
        ]);
    });

    it('attributes a whole-pool invalid response event to the last invalid answering url', async () => {
        const r = recorder();
        const fetch = scriptedFetch([
            { kind: 'error', reason: 'negative_unl_rpc_invalid' },
            { kind: 'error', reason: 'negative_unl_rpc_failed' },
        ]);
        const task = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl, [primaryUrl, secondaryUrl]));

        await task.run(taskContext());

        expect(r.snapshots).toEqual([]);
        expect(r.facts).toEqual([
            makeNegativeUnlReadRejectedEvent({
                observedAt: now(),
                subject: primaryUrl,
                reason: NegativeUnlReadRejectedReason.responseInvalid,
                count: 2,
            }),
        ]);
    });

    it('rejects a stale ledger regression without touching the store or remembered ledger', async () => {
        const r = recorder();
        const accepted = rpcSnapshot(101);
        const stale = rpcSnapshot(100);
        const equal = rpcSnapshot(101);
        const fetch = scriptedFetch([
            { kind: 'ok', snapshot: accepted },
            { kind: 'ok', snapshot: stale },
            { kind: 'ok', snapshot: equal },
        ]);
        const task = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl));

        await task.run(taskContext());
        await task.run(taskContext());
        await task.run(taskContext());

        expect(r.snapshots).toEqual([observed(accepted), observed(equal)]);
        expect(r.facts).toEqual([
            makeNegativeUnlReadRejectedEvent({
                observedAt: now(),
                subject: primaryUrl,
                reason: NegativeUnlReadRejectedReason.staleRead,
                ledgerIndex: ledgerIndex(100),
            }),
        ]);
    });

    it('moves past a stale url and stores the fresh response from the next url without events', async () => {
        const r = recorder();
        const accepted = rpcSnapshot(101);
        const stale = rpcSnapshot(100);
        const fresh = rpcSnapshot(102);
        const fetch = scriptedFetch([
            { kind: 'ok', snapshot: accepted },
            { kind: 'ok', snapshot: stale },
            { kind: 'ok', snapshot: fresh },
        ]);
        const task = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl, [primaryUrl, secondaryUrl]));

        await task.run(taskContext());
        await task.run(taskContext());

        expect(fetch.calls.map((call) => call.url)).toEqual([primaryUrl, primaryUrl, secondaryUrl]);
        expect(r.snapshots).toEqual([observed(accepted), observed(fresh)]);
        expect(r.facts).toEqual([]);
    });

    it('emits store_failed and keeps the remembered ledger at the last stored snapshot', async () => {
        const r = recorder();
        const accepted = rpcSnapshot(40);
        const failed = rpcSnapshot(41);
        const retry = rpcSnapshot(41);
        const stillAccepted = rpcSnapshot(40);
        const fetch = scriptedFetch([
            { kind: 'ok', snapshot: accepted },
            { kind: 'ok', snapshot: failed },
            { kind: 'ok', snapshot: retry },
            { kind: 'ok', snapshot: stillAccepted },
        ]);
        const task = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl));

        await task.run(taskContext());
        r.failNextStore(new StoreError());
        r.failNextStore(new StoreError());
        await task.run(taskContext());
        await task.run(taskContext());
        await task.run(taskContext());

        expect(r.snapshots).toEqual([observed(accepted), observed(failed), observed(retry), observed(stillAccepted)]);
        expect(r.facts).toEqual([
            makeNegativeUnlReadRejectedEvent({
                observedAt: now(),
                subject: primaryUrl,
                reason: NegativeUnlReadRejectedReason.storeFailed,
                ledgerIndex: ledgerIndex(41),
            }),
            makeNegativeUnlReadRejectedEvent({
                observedAt: now(),
                subject: primaryUrl,
                reason: NegativeUnlReadRejectedReason.storeFailed,
                ledgerIndex: ledgerIndex(41),
            }),
        ]);
    });

    it('records a successful snapshot, advances memory, and enqueues no diagnostics', async () => {
        const r = recorder();
        const accepted = rpcSnapshot(50);
        const stale = rpcSnapshot(49);
        const fetch = scriptedFetch([
            { kind: 'ok', snapshot: accepted },
            { kind: 'ok', snapshot: stale },
        ]);
        const task = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl));

        await task.run(taskContext());
        await task.run(taskContext());

        expect(r.snapshots).toEqual([observed(accepted)]);
        expect(r.facts).toEqual([
            makeNegativeUnlReadRejectedEvent({
                observedAt: now(),
                subject: primaryUrl,
                reason: NegativeUnlReadRejectedReason.staleRead,
                ledgerIndex: ledgerIndex(49),
            }),
        ]);
    });

    it('stops after an abort during pool iteration and emits nothing after shutdown', async () => {
        const r = recorder();
        const controller = new AbortController();
        const fetch = scriptedFetch([
            { kind: 'error', reason: 'negative_unl_rpc_failed', abort: controller },
            { kind: 'ok', snapshot: rpcSnapshot(70) },
        ]);
        const task = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl, [primaryUrl, secondaryUrl]));

        await task.run(taskContext(controller.signal));

        expect(fetch.calls).toHaveLength(1);
        expect(r.snapshots).toEqual([]);
        expect(r.facts).toEqual([]);
    });

    it('stores an empty entryNotFound-shaped snapshot as a normal NegativeUNL read', async () => {
        const r = recorder();
        const snapshot = rpcSnapshot(80, []);
        const fetch = scriptedFetch([{ kind: 'ok', snapshot }]);
        const task = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl));

        await task.run(taskContext());

        expect(r.snapshots).toEqual([observed(snapshot)]);
        expect(r.facts).toEqual([]);
    });
});
