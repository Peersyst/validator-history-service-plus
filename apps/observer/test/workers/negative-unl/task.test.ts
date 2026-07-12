import { describe, expect, it } from '@jest/globals';
import {
    Result,
    type LedgerIndex,
    type NegativeUnlSnapshotObservation,
    type ValidatorMasterPublicKey,
} from '@vhs-plus/domain';
import {
    NegativeUnlReadRejectedReason,
    makeNegativeUnlReadRejectedEvent,
    makeNegativeUnlRefreshSucceededEvent,
    type Fact,
} from '@vhs-plus/facts';
import { NegativeUnlRpcError, type NegativeUnlRpcSnapshot } from '@vhs-plus/xrpl';
import type { AgreedLedgerReader, AgreedLedgerSnapshot } from '../../../src/runtime/agreed-ledger.ts';
import type { ErrorLogFields, LogFields, Logger } from '../../../src/runtime/logger.ts';
import { createNegativeUnlTask, type FetchNegativeUnl } from '../../../src/workers/negative-unl/task.ts';
import type { NegativeUnlStore, NegativeUnlStoreError } from '../../../src/workers/negative-unl/store.ts';
import { silentLogger } from '../../support/logger.ts';

const observedAt = new Date('2026-07-07T00:00:00.000Z');
const ledgerCloseTime = new Date('2026-07-07T00:00:03.000Z');
const primaryUrl = 'https://rpc-one.example';
const secondaryUrl = 'https://rpc-two.example';
const tertiaryUrl = 'https://rpc-three.example';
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

function agreedLedgerSnapshot(ledgerIndex = 257, observedAtValue: Date = observedAt): AgreedLedgerSnapshot {
    return { ledgerIndex, observedAt: observedAtValue };
}

function fakeAgreedLedger(initialSnapshot: AgreedLedgerSnapshot | null = agreedLedgerSnapshot()): {
    readonly agreedLedger: AgreedLedgerReader;
    readonly setCurrent: (snapshot: AgreedLedgerSnapshot | null) => void;
} {
    let current = initialSnapshot;
    return {
        agreedLedger: {
            currentAgreedLedger: () =>
                current === null
                    ? null
                    : { ledgerIndex: current.ledgerIndex, observedAt: new Date(current.observedAt.getTime()) },
        },
        setCurrent: (snapshot) => {
            current = snapshot;
        },
    };
}

function baseDeps(
    r: ReturnType<typeof recorder>,
    fetchNegativeUnl: FetchNegativeUnl,
    rpcUrls: readonly string[] = [primaryUrl],
    agreedLedger: AgreedLedgerReader = fakeAgreedLedger().agreedLedger,
    opts: { readonly graceMs?: number; readonly now?: () => Date } = {},
) {
    return {
        rpcUrls,
        checkIntervalMs: 60000,
        graceMs: opts.graceMs ?? 0,
        timeoutMs: 2500,
        writer: r.writer,
        store: r.store,
        agreedLedger,
        logger: silentLogger,
        now: opts.now ?? now,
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

function refreshSucceeded(
    snapshot: NegativeUnlRpcSnapshot,
    subject = primaryUrl,
    successObservedAt: Date = now(),
): Fact {
    return makeNegativeUnlRefreshSucceededEvent({
        observedAt: successObservedAt,
        subject,
        ledgerIndex: snapshot.ledgerIndex,
        count: snapshot.entries.length,
    });
}

describe('createNegativeUnlTask', () => {
    it('exposes a one-argument worker fetch seam', () => {
        const argumentCount: 1 = 1 as Parameters<FetchNegativeUnl>['length'];

        expect(argumentCount).toBe(1);
    });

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

    it('does not fetch when the agreed ledger state has no current agreed ledger', async () => {
        const r = recorder();
        const fetch = scriptedFetch([]);
        const clock = fakeAgreedLedger(null);
        const task = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl, [primaryUrl], clock.agreedLedger));

        await task.run(taskContext());

        expect(fetch.calls).toEqual([]);
        expect(r.facts).toEqual([]);
        expect(r.snapshots).toEqual([]);
    });

    it('does not fetch before the agreed ledger reaches the NegativeUNL target ledger', async () => {
        const r = recorder();
        const fetch = scriptedFetch([]);
        const clock = fakeAgreedLedger(agreedLedgerSnapshot(256));
        const task = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl, [primaryUrl], clock.agreedLedger));

        await task.run(taskContext());

        expect(fetch.calls).toEqual([]);
        expect(r.facts).toEqual([]);
        expect(r.snapshots).toEqual([]);
    });

    it('waits for grace after the agreed ledger reaches the NegativeUNL target', async () => {
        const r = recorder();
        const fetch = scriptedFetch([{ kind: 'ok', snapshot: rpcSnapshot(260) }]);
        const clock = fakeAgreedLedger(agreedLedgerSnapshot(257, observedAt));
        let nowMs = observedAt.getTime() + 999;
        const task = createNegativeUnlTask(
            baseDeps(r, fetch.fetchNegativeUnl, [primaryUrl], clock.agreedLedger, {
                graceMs: 1000,
                now: () => new Date(nowMs),
            }),
        );

        await task.run(taskContext());
        nowMs = observedAt.getTime() + 1000;
        await task.run(taskContext());

        expect(fetch.calls).toHaveLength(1);
        expect(r.snapshots).toEqual([{ ...rpcSnapshot(260), observedAt: new Date(observedAt.getTime() + 1000) }]);
        expect(r.facts).toEqual([
            refreshSucceeded(rpcSnapshot(260), primaryUrl, new Date(observedAt.getTime() + 1000)),
        ]);
    });

    it('does not start grace at the flag ledger before the target ledger is eligible', async () => {
        const r = recorder();
        const targetObservedAt = new Date(observedAt.getTime() + 5000);
        const fetch = scriptedFetch([{ kind: 'ok', snapshot: rpcSnapshot(513) }]);
        const clock = fakeAgreedLedger(agreedLedgerSnapshot(512, observedAt));
        let nowMs = observedAt.getTime() + 2000;
        const task = createNegativeUnlTask(
            baseDeps(r, fetch.fetchNegativeUnl, [primaryUrl], clock.agreedLedger, {
                graceMs: 1000,
                now: () => new Date(nowMs),
            }),
        );

        await task.run(taskContext());
        expect(fetch.calls).toHaveLength(0);

        clock.setCurrent(agreedLedgerSnapshot(513, targetObservedAt));
        nowMs = targetObservedAt.getTime() + 999;
        await task.run(taskContext());
        expect(fetch.calls).toHaveLength(0);

        nowMs = targetObservedAt.getTime() + 1000;
        await task.run(taskContext());

        expect(fetch.calls).toHaveLength(1);
        expect(r.snapshots).toEqual([{ ...rpcSnapshot(513), observedAt: new Date(nowMs) }]);
        expect(r.facts).toEqual([refreshSucceeded(rpcSnapshot(513), primaryUrl, new Date(nowMs))]);
    });

    it('resets grace when a later target arrives before the previous target is due', async () => {
        const r = recorder();
        const laterObservedAt = new Date(observedAt.getTime() + 700);
        const fetch = scriptedFetch([{ kind: 'ok', snapshot: rpcSnapshot(513) }]);
        const clock = fakeAgreedLedger(agreedLedgerSnapshot(257, observedAt));
        let nowMs = observedAt.getTime();
        const task = createNegativeUnlTask(
            baseDeps(r, fetch.fetchNegativeUnl, [primaryUrl], clock.agreedLedger, {
                graceMs: 1000,
                now: () => new Date(nowMs),
            }),
        );

        await task.run(taskContext());
        clock.setCurrent(agreedLedgerSnapshot(513, laterObservedAt));
        nowMs = observedAt.getTime() + 1000;
        await task.run(taskContext());
        expect(fetch.calls).toHaveLength(0);

        nowMs = laterObservedAt.getTime() + 1000;
        await task.run(taskContext());

        expect(fetch.calls).toHaveLength(1);
        expect(r.snapshots).toEqual([{ ...rpcSnapshot(513), observedAt: new Date(nowMs) }]);
        expect(r.facts).toEqual([refreshSucceeded(rpcSnapshot(513), primaryUrl, new Date(nowMs))]);
    });

    it('warns on a failed url and stores a valid response from the pool', async () => {
        const r = recorder();
        const logs = recordingLogger();
        const snapshot = rpcSnapshot(260);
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
        expect(r.facts).toEqual([refreshSucceeded(snapshot, secondaryUrl)]);
        expect(r.snapshots).toEqual([observed(snapshot)]);
    });

    it('stores a valid response after an invalid response and emits no rejection event', async () => {
        const r = recorder();
        const snapshot = rpcSnapshot(260);
        const fetch = scriptedFetch([
            { kind: 'error', reason: 'negative_unl_rpc_invalid' },
            { kind: 'ok', snapshot },
        ]);
        const task = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl, [primaryUrl, secondaryUrl]));

        await task.run(taskContext());

        expect(fetch.calls.map((call) => call.url)).toEqual([primaryUrl, secondaryUrl]);
        expect(r.snapshots).toEqual([observed(snapshot)]);
        expect(r.facts).toEqual([refreshSucceeded(snapshot, secondaryUrl)]);
    });

    it('stores the highest-ledger valid response regardless of URL order', async () => {
        const r = recorder();
        const first = rpcSnapshot(260);
        const second = rpcSnapshot(265);
        const fetch = scriptedFetch([
            { kind: 'ok', snapshot: first },
            { kind: 'ok', snapshot: second },
        ]);
        const task = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl, [primaryUrl, secondaryUrl]));
        const ctx = taskContext();

        await task.run(ctx);

        expect(fetch.calls).toEqual([
            expect.objectContaining({ url: primaryUrl, timeoutMs: 2500, signal: ctx.signal }),
            expect.objectContaining({ url: secondaryUrl, timeoutMs: 2500, signal: ctx.signal }),
        ]);
        expect(r.snapshots).toEqual([observed(second)]);
        expect(r.facts).toEqual([refreshSucceeded(second, secondaryUrl)]);
    });

    it('does not emit success while the selected snapshot store write is still in flight', async () => {
        const r = recorder();
        const snapshot = rpcSnapshot(260);
        const fetch = scriptedFetch([{ kind: 'ok', snapshot }]);
        let markStarted: () => void = () => undefined;
        const started = new Promise<void>((resolve) => {
            markStarted = resolve;
        });
        let releaseStore: () => void = () => undefined;
        const storeGate = new Promise<void>((resolve) => {
            releaseStore = resolve;
        });
        const store: NegativeUnlStore = {
            recordNegativeUnlSnapshot: async (stored) => {
                r.snapshots.push(stored);
                markStarted();
                await storeGate;
                return Result.ok();
            },
        };
        const task = createNegativeUnlTask({
            ...baseDeps(r, fetch.fetchNegativeUnl),
            store,
        });

        const run = task.run(taskContext());
        await started;
        expect(r.facts).toEqual([]);

        releaseStore();
        await run;
        expect(r.facts).toEqual([refreshSucceeded(snapshot)]);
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

    it('retries the same target after transport failure and stores a later success', async () => {
        const r = recorder();
        const snapshot = rpcSnapshot(260);
        const fetch = scriptedFetch([
            { kind: 'error', reason: 'negative_unl_rpc_failed' },
            { kind: 'ok', snapshot },
        ]);
        const task = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl));

        await task.run(taskContext());
        await task.run(taskContext());

        expect(fetch.calls).toHaveLength(2);
        expect(r.snapshots).toEqual([observed(snapshot)]);
        expect(r.facts).toEqual([
            makeNegativeUnlReadRejectedEvent({
                observedAt: now(),
                subject: null,
                reason: NegativeUnlReadRejectedReason.fetchFailed,
                count: 1,
            }),
            refreshSucceeded(snapshot),
        ]);
    });

    it('retains an attempted target after transport failure when the agreed ledger state advances', async () => {
        const r = recorder();
        const clock = fakeAgreedLedger(agreedLedgerSnapshot(257));
        const snapshot = rpcSnapshot(260);
        const fetch = scriptedFetch([
            { kind: 'error', reason: 'negative_unl_rpc_failed' },
            { kind: 'ok', snapshot },
        ]);
        const task = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl, [primaryUrl], clock.agreedLedger));

        await task.run(taskContext());
        clock.setCurrent(agreedLedgerSnapshot(513));
        await task.run(taskContext());

        expect(fetch.calls).toHaveLength(2);
        expect(r.snapshots).toEqual([observed(snapshot)]);
        expect(r.facts).toEqual([
            makeNegativeUnlReadRejectedEvent({
                observedAt: now(),
                subject: null,
                reason: NegativeUnlReadRejectedReason.fetchFailed,
                count: 1,
            }),
            refreshSucceeded(snapshot),
        ]);
    });

    it('retains an attempted target after invalid responses when the agreed ledger state advances', async () => {
        const r = recorder();
        const clock = fakeAgreedLedger(agreedLedgerSnapshot(257));
        const snapshot = rpcSnapshot(260);
        const fetch = scriptedFetch([
            { kind: 'error', reason: 'negative_unl_rpc_invalid' },
            { kind: 'ok', snapshot },
        ]);
        const task = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl, [primaryUrl], clock.agreedLedger));

        await task.run(taskContext());
        clock.setCurrent(agreedLedgerSnapshot(513));
        await task.run(taskContext());

        expect(fetch.calls).toHaveLength(2);
        expect(r.snapshots).toEqual([observed(snapshot)]);
        expect(r.facts).toEqual([
            makeNegativeUnlReadRejectedEvent({
                observedAt: now(),
                subject: primaryUrl,
                reason: NegativeUnlReadRejectedReason.responseInvalid,
                count: 1,
            }),
            refreshSucceeded(snapshot),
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

    it('uses the latest reached flag ledger target when the agreed ledger is already far ahead', async () => {
        const r = recorder();
        const clock = fakeAgreedLedger(agreedLedgerSnapshot(1025));
        const fetch = scriptedFetch([{ kind: 'ok', snapshot: rpcSnapshot(1024) }]);
        const task = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl, [primaryUrl], clock.agreedLedger));

        await task.run(taskContext());

        expect(r.snapshots).toEqual([]);
        expect(r.facts).toEqual([
            makeNegativeUnlReadRejectedEvent({
                observedAt: now(),
                subject: primaryUrl,
                reason: NegativeUnlReadRejectedReason.staleRead,
                ledgerIndex: ledgerIndex(1024),
            }),
        ]);
    });

    it('rejects snapshots below the target ledger and emits one stale_read event when none qualify', async () => {
        const r = recorder();
        const fetch = scriptedFetch([
            { kind: 'ok', snapshot: rpcSnapshot(256) },
            { kind: 'ok', snapshot: rpcSnapshot(255) },
        ]);
        const task = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl, [primaryUrl, secondaryUrl]));

        await task.run(taskContext());

        expect(r.snapshots).toEqual([]);
        expect(r.facts).toEqual([
            makeNegativeUnlReadRejectedEvent({
                observedAt: now(),
                subject: secondaryUrl,
                reason: NegativeUnlReadRejectedReason.staleRead,
                ledgerIndex: ledgerIndex(255),
            }),
        ]);
    });

    it('retries the same target after stale responses and stores a later fresh response', async () => {
        const r = recorder();
        const snapshot = rpcSnapshot(260);
        const fetch = scriptedFetch([
            { kind: 'ok', snapshot: rpcSnapshot(256) },
            { kind: 'ok', snapshot },
        ]);
        const task = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl));

        await task.run(taskContext());
        await task.run(taskContext());

        expect(fetch.calls).toHaveLength(2);
        expect(r.snapshots).toEqual([observed(snapshot)]);
        expect(r.facts).toEqual([
            makeNegativeUnlReadRejectedEvent({
                observedAt: now(),
                subject: primaryUrl,
                reason: NegativeUnlReadRejectedReason.staleRead,
                ledgerIndex: ledgerIndex(256),
            }),
            refreshSucceeded(snapshot),
        ]);
    });

    it('retains an attempted target after stale responses when the agreed ledger state advances', async () => {
        const r = recorder();
        const clock = fakeAgreedLedger(agreedLedgerSnapshot(257));
        const snapshot = rpcSnapshot(260);
        const fetch = scriptedFetch([
            { kind: 'ok', snapshot: rpcSnapshot(256) },
            { kind: 'ok', snapshot },
        ]);
        const task = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl, [primaryUrl], clock.agreedLedger));

        await task.run(taskContext());
        clock.setCurrent(agreedLedgerSnapshot(513));
        await task.run(taskContext());

        expect(fetch.calls).toHaveLength(2);
        expect(r.snapshots).toEqual([observed(snapshot)]);
        expect(r.facts).toEqual([
            makeNegativeUnlReadRejectedEvent({
                observedAt: now(),
                subject: primaryUrl,
                reason: NegativeUnlReadRejectedReason.staleRead,
                ledgerIndex: ledgerIndex(256),
            }),
            refreshSucceeded(snapshot),
        ]);
    });

    it('emits one stale_read event when stale and failed responses are mixed', async () => {
        const r = recorder();
        const fetch = scriptedFetch([
            { kind: 'error', reason: 'negative_unl_rpc_failed' },
            { kind: 'ok', snapshot: rpcSnapshot(256) },
            { kind: 'error', reason: 'negative_unl_rpc_invalid' },
        ]);
        const task = createNegativeUnlTask(
            baseDeps(r, fetch.fetchNegativeUnl, [primaryUrl, secondaryUrl, tertiaryUrl]),
        );

        await task.run(taskContext());

        expect(r.snapshots).toEqual([]);
        expect(r.facts).toEqual([
            makeNegativeUnlReadRejectedEvent({
                observedAt: now(),
                subject: secondaryUrl,
                reason: NegativeUnlReadRejectedReason.staleRead,
                ledgerIndex: ledgerIndex(256),
            }),
        ]);
    });

    it('ignores stale pool responses and stores the highest candidate at or above the target', async () => {
        const r = recorder();
        const freshest = rpcSnapshot(260);
        const fetch = scriptedFetch([
            { kind: 'ok', snapshot: freshest },
            { kind: 'ok', snapshot: rpcSnapshot(256) },
            { kind: 'ok', snapshot: rpcSnapshot(259) },
        ]);
        const task = createNegativeUnlTask(
            baseDeps(r, fetch.fetchNegativeUnl, [primaryUrl, secondaryUrl, tertiaryUrl]),
        );

        await task.run(taskContext());

        expect(fetch.calls.map((call) => call.url)).toEqual([primaryUrl, secondaryUrl, tertiaryUrl]);
        expect(r.snapshots).toEqual([observed(freshest)]);
        expect(r.facts).toEqual([refreshSucceeded(freshest)]);
    });

    it('marks a target complete only after store success', async () => {
        const r = recorder();
        const failed = rpcSnapshot(260);
        const retry = rpcSnapshot(261);
        const fetch = scriptedFetch([
            { kind: 'ok', snapshot: failed },
            { kind: 'ok', snapshot: retry },
        ]);
        const task = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl));

        r.failNextStore(new StoreError());
        await task.run(taskContext());
        await task.run(taskContext());
        await task.run(taskContext());

        expect(fetch.calls).toHaveLength(2);
        expect(r.snapshots).toEqual([observed(failed), observed(retry)]);
        expect(r.facts).toEqual([
            makeNegativeUnlReadRejectedEvent({
                observedAt: now(),
                subject: primaryUrl,
                reason: NegativeUnlReadRejectedReason.storeFailed,
                ledgerIndex: ledgerIndex(260),
            }),
            refreshSucceeded(retry),
        ]);
    });

    it('retains an attempted target after store failure when the agreed ledger state advances', async () => {
        const r = recorder();
        const clock = fakeAgreedLedger(agreedLedgerSnapshot(257));
        const failed = rpcSnapshot(260);
        const retry = rpcSnapshot(261);
        const fetch = scriptedFetch([
            { kind: 'ok', snapshot: failed },
            { kind: 'ok', snapshot: retry },
        ]);
        const task = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl, [primaryUrl], clock.agreedLedger));

        r.failNextStore(new StoreError());
        await task.run(taskContext());
        clock.setCurrent(agreedLedgerSnapshot(513));
        await task.run(taskContext());

        expect(fetch.calls).toHaveLength(2);
        expect(r.snapshots).toEqual([observed(failed), observed(retry)]);
        expect(r.facts).toEqual([
            makeNegativeUnlReadRejectedEvent({
                observedAt: now(),
                subject: primaryUrl,
                reason: NegativeUnlReadRejectedReason.storeFailed,
                ledgerIndex: ledgerIndex(260),
            }),
            refreshSucceeded(retry),
        ]);
    });

    it('emits success for a store result with no changed-row detail and does not refetch the target', async () => {
        const r = recorder();
        const snapshot = rpcSnapshot(260);
        const fetch = scriptedFetch([{ kind: 'ok', snapshot }]);
        const task = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl));

        await task.run(taskContext());
        await task.run(taskContext());

        expect(fetch.calls).toHaveLength(1);
        expect(r.snapshots).toEqual([observed(snapshot)]);
        expect(r.facts).toEqual([refreshSucceeded(snapshot)]);
    });

    it('emits success when a restarted task durably replays the same accepted snapshot', async () => {
        const r = recorder();
        const snapshot = rpcSnapshot(260);
        const fetch = scriptedFetch([
            { kind: 'ok', snapshot },
            { kind: 'ok', snapshot },
        ]);
        const firstTask = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl));
        const restartedTask = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl));

        await firstTask.run(taskContext());
        await restartedTask.run(taskContext());

        expect(fetch.calls).toHaveLength(2);
        expect(r.snapshots).toEqual([observed(snapshot), observed(snapshot)]);
        expect(r.facts).toEqual([refreshSucceeded(snapshot), refreshSucceeded(snapshot)]);
    });

    it('marks target windows covered by a far-future accepted snapshot as complete', async () => {
        const r = recorder();
        const clock = fakeAgreedLedger(agreedLedgerSnapshot(257));
        const highSnapshot = rpcSnapshot(2000);
        const nextWindowSnapshot = rpcSnapshot(2050);
        const fetch = scriptedFetch([
            { kind: 'ok', snapshot: highSnapshot },
            { kind: 'ok', snapshot: nextWindowSnapshot },
        ]);
        const task = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl, [primaryUrl], clock.agreedLedger));

        await task.run(taskContext());
        clock.setCurrent(agreedLedgerSnapshot(513));
        await task.run(taskContext());
        clock.setCurrent(agreedLedgerSnapshot(1793));
        await task.run(taskContext());
        clock.setCurrent(agreedLedgerSnapshot(2049));
        await task.run(taskContext());

        expect(fetch.calls.map((call) => call.url)).toEqual([primaryUrl, primaryUrl]);
        expect(r.snapshots).toEqual([observed(highSnapshot), observed(nextWindowSnapshot)]);
        expect(r.facts).toEqual([refreshSucceeded(highSnapshot), refreshSucceeded(nextWindowSnapshot)]);
    });

    it('does not let an exact flag-ledger snapshot complete the following target window', async () => {
        const r = recorder();
        const clock = fakeAgreedLedger(agreedLedgerSnapshot(257));
        const flagLedgerSnapshot = rpcSnapshot(512);
        const nextTargetSnapshot = rpcSnapshot(520);
        const fetch = scriptedFetch([
            { kind: 'ok', snapshot: flagLedgerSnapshot },
            { kind: 'ok', snapshot: nextTargetSnapshot },
        ]);
        const task = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl, [primaryUrl], clock.agreedLedger));

        await task.run(taskContext());
        clock.setCurrent(agreedLedgerSnapshot(513));
        await task.run(taskContext());

        expect(fetch.calls).toHaveLength(2);
        expect(r.snapshots).toEqual([observed(flagLedgerSnapshot), observed(nextTargetSnapshot)]);
        expect(r.facts).toEqual([refreshSucceeded(flagLedgerSnapshot), refreshSucceeded(nextTargetSnapshot)]);
    });

    it('stops after an abort during pool iteration and emits nothing after shutdown', async () => {
        const r = recorder();
        const controller = new AbortController();
        const fetch = scriptedFetch([
            { kind: 'error', reason: 'negative_unl_rpc_failed', abort: controller },
            { kind: 'ok', snapshot: rpcSnapshot(270) },
        ]);
        const task = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl, [primaryUrl, secondaryUrl]));

        await task.run(taskContext(controller.signal));

        expect(fetch.calls).toHaveLength(1);
        expect(r.snapshots).toEqual([]);
        expect(r.facts).toEqual([]);
    });

    it('emits no success when cancellation arrives as the completed store returns', async () => {
        const r = recorder();
        const controller = new AbortController();
        const snapshot = rpcSnapshot(280);
        const fetch = scriptedFetch([{ kind: 'ok', snapshot }]);
        const store: NegativeUnlStore = {
            recordNegativeUnlSnapshot: async (stored) => {
                r.snapshots.push(stored);
                controller.abort();
                return Result.ok();
            },
        };
        const task = createNegativeUnlTask({
            ...baseDeps(r, fetch.fetchNegativeUnl),
            store,
        });

        await task.run(taskContext(controller.signal));

        expect(r.snapshots).toEqual([observed(snapshot)]);
        expect(r.facts).toEqual([]);
    });

    it('stores an empty entryNotFound-shaped snapshot as a normal NegativeUNL read when it meets the target', async () => {
        const r = recorder();
        const snapshot = rpcSnapshot(280, []);
        const fetch = scriptedFetch([{ kind: 'ok', snapshot }]);
        const task = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl));

        await task.run(taskContext());

        expect(r.snapshots).toEqual([observed(snapshot)]);
        expect(r.facts).toEqual([refreshSucceeded(snapshot)]);
    });
});
