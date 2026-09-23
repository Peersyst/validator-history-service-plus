import { describe, expect, it } from '@jest/globals';
import {
    Result,
    parseLedgerIndex,
    parseValidatorMasterPublicKey,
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
import {
    createNegativeUnlTask,
    type FetchNegativeUnl,
    type WaitForNegativeUnlRetry,
} from '../../../src/workers/negative-unl/task.ts';
import type { NegativeUnlStore, NegativeUnlStoreError } from '../../../src/workers/negative-unl/store.ts';
import { silentLogger } from '../../support/logger.ts';

const observedAt = new Date('2026-07-07T00:00:00.000Z');
const ledgerCloseTime = new Date('2026-07-07T00:00:03.000Z');
const primaryUrl = 'https://rpc-one.example';
const secondaryUrl = 'https://rpc-two.example';
const tertiaryUrl = 'https://rpc-three.example';
const immediateRetryWait: WaitForNegativeUnlRetry = async () => 'elapsed';

type NegativeUnlRpcReason = ConstructorParameters<typeof NegativeUnlRpcError>[0];

type NegativeUnlFetchStep =
    | { readonly kind: 'ok'; readonly snapshot: NegativeUnlRpcSnapshot; readonly abort?: AbortController }
    | { readonly kind: 'error'; readonly reason: NegativeUnlRpcReason; readonly abort?: AbortController };

class StoreError extends Error {}

function index(value: number): LedgerIndex {
    const parsed = parseLedgerIndex(value);
    if (Result.isError(parsed)) {
        throw parsed.error;
    }
    return parsed.value;
}

function validatorKey(): ValidatorMasterPublicKey {
    const parsed = parseValidatorMasterPublicKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf');
    if (Result.isError(parsed)) {
        throw parsed.error;
    }
    return parsed.value;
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
        failNextStore: () => storeResults.push(Result.err(new StoreError())),
    };
}

function agreedLedgerSnapshot(ledgerIndex = 257, observedAtValue: Date = observedAt): AgreedLedgerSnapshot {
    return { ledgerIndex: index(ledgerIndex), observedAt: observedAtValue };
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
    opts: {
        readonly rpcUrls?: readonly string[];
        readonly agreedLedger?: AgreedLedgerReader;
        readonly graceMs?: number;
        readonly now?: () => Date;
        readonly waitForRetry?: WaitForNegativeUnlRetry;
        readonly logger?: Logger;
    } = {},
) {
    return {
        rpcUrls: opts.rpcUrls ?? [primaryUrl],
        checkIntervalMs: 60_000,
        graceMs: opts.graceMs ?? 0,
        timeoutMs: 2_500,
        writer: r.writer,
        store: r.store,
        agreedLedger: opts.agreedLedger ?? fakeAgreedLedger().agreedLedger,
        logger: opts.logger ?? silentLogger,
        now: opts.now ?? (() => new Date(observedAt)),
        fetchNegativeUnl,
        waitForRetry: opts.waitForRetry ?? immediateRetryWait,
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

function rpcSnapshot(value: number, entries: NegativeUnlRpcSnapshot['entries'] = [negativeUnlEntry()]) {
    return { ledgerIndex: index(value), ledgerCloseTime, entries };
}

function negativeUnlEntry(): NegativeUnlRpcSnapshot['entries'][number] {
    return { validatorMasterKey: validatorKey(), firstLedgerSequence: index(250) };
}

function observed(snapshot: NegativeUnlRpcSnapshot, at: Date = observedAt): NegativeUnlSnapshotObservation {
    return { ...snapshot, observedAt: new Date(at) };
}

function refreshSucceeded(snapshot: NegativeUnlRpcSnapshot, subject = primaryUrl, at: Date = observedAt): Fact {
    return makeNegativeUnlRefreshSucceededEvent({
        observedAt: new Date(at),
        subject,
        ledgerIndex: snapshot.ledgerIndex,
        count: snapshot.entries.length,
    });
}

describe('createNegativeUnlTask', () => {
    it('does not run on start or fetch when no RPC URLs are configured', async () => {
        const r = recorder();
        const fetch = scriptedFetch([]);
        const task = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl, { rpcUrls: [] }));

        await task.run(taskContext());

        expect(task.runOnStart).toBe(false);
        expect(fetch.calls).toEqual([]);
        expect(r.facts).toEqual([]);
    });

    it('does not fetch before the observer agrees on the exact target after a flag ledger', async () => {
        const r = recorder();
        const fetch = scriptedFetch([]);
        const clock = fakeAgreedLedger(agreedLedgerSnapshot(256));
        const task = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl, { agreedLedger: clock.agreedLedger }));

        await task.run(taskContext());

        expect(fetch.calls).toEqual([]);
    });

    it('waits for grace, then requests exactly flag ledger plus one', async () => {
        const r = recorder();
        const snapshot = rpcSnapshot(257);
        const fetch = scriptedFetch([{ kind: 'ok', snapshot }]);
        let nowMs = observedAt.getTime() + 999;
        const task = createNegativeUnlTask(
            baseDeps(r, fetch.fetchNegativeUnl, {
                graceMs: 1_000,
                now: () => new Date(nowMs),
            }),
        );

        await task.run(taskContext());
        nowMs += 1;
        await task.run(taskContext());

        expect(fetch.calls).toEqual([expect.objectContaining({ url: primaryUrl, timeoutMs: 2_500, ledgerIndex: 257 })]);
        expect(r.snapshots).toEqual([observed(snapshot, new Date(nowMs))]);
    });

    it('accepts the first valid exact-target source and does not query later URLs', async () => {
        const r = recorder();
        const logs = recordingLogger();
        const snapshot = rpcSnapshot(257);
        const fetch = scriptedFetch([
            { kind: 'error', reason: 'negative_unl_rpc_failed' },
            { kind: 'ok', snapshot },
        ]);
        const task = createNegativeUnlTask(
            baseDeps(r, fetch.fetchNegativeUnl, {
                rpcUrls: [primaryUrl, secondaryUrl, tertiaryUrl],
                logger: logs.logger,
            }),
        );

        await task.run(taskContext());

        expect(fetch.calls.map((call) => [call.url, call.ledgerIndex])).toEqual([
            [primaryUrl, 257],
            [secondaryUrl, 257],
        ]);
        expect(r.snapshots).toEqual([observed(snapshot)]);
        expect(r.facts).toEqual([refreshSucceeded(snapshot, secondaryUrl)]);
        expect(logs.warns).toHaveLength(1);
    });

    it('rejects a non-target snapshot from the fetch dependency and continues through the pool', async () => {
        const r = recorder();
        const exact = rpcSnapshot(257);
        const fetch = scriptedFetch([
            { kind: 'ok', snapshot: rpcSnapshot(9_000_000) },
            { kind: 'ok', snapshot: exact },
        ]);
        const task = createNegativeUnlTask(
            baseDeps(r, fetch.fetchNegativeUnl, { rpcUrls: [primaryUrl, secondaryUrl] }),
        );

        await task.run(taskContext());

        expect(fetch.calls.map((call) => call.url)).toEqual([primaryUrl, secondaryUrl]);
        expect(r.snapshots).toEqual([observed(exact)]);
        expect(r.facts).toEqual([refreshSucceeded(exact, secondaryUrl)]);
    });

    it('waits five seconds and retries the same exact target once before succeeding', async () => {
        const r = recorder();
        const snapshot = rpcSnapshot(257);
        const fetch = scriptedFetch([
            { kind: 'error', reason: 'negative_unl_rpc_failed' },
            { kind: 'ok', snapshot },
        ]);
        const waits: Array<{ readonly delayMs: number; readonly signal: AbortSignal }> = [];
        const waitForRetry: WaitForNegativeUnlRetry = async (delayMs, opts) => {
            waits.push({ delayMs, signal: opts.signal });
            return 'elapsed';
        };
        const task = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl, { waitForRetry }));
        const ctx = taskContext();

        await task.run(ctx);

        expect(waits).toEqual([{ delayMs: 5_000, signal: ctx.signal }]);
        expect(fetch.calls.map((call) => call.ledgerIndex)).toEqual([257, 257]);
        expect(r.snapshots).toEqual([observed(snapshot)]);
        expect(r.facts).toEqual([refreshSucceeded(snapshot)]);
    });

    it('keeps the exact target pending after two failed pool passes so the next run retries it', async () => {
        const r = recorder();
        const fetch = scriptedFetch([
            { kind: 'error', reason: 'negative_unl_rpc_failed' },
            { kind: 'error', reason: 'negative_unl_rpc_failed' },
            { kind: 'error', reason: 'negative_unl_rpc_failed' },
            { kind: 'error', reason: 'negative_unl_rpc_failed' },
            { kind: 'error', reason: 'negative_unl_rpc_failed' },
            { kind: 'error', reason: 'negative_unl_rpc_failed' },
            { kind: 'error', reason: 'negative_unl_rpc_failed' },
            { kind: 'error', reason: 'negative_unl_rpc_failed' },
        ]);
        let nowMs = observedAt.getTime();
        const task = createNegativeUnlTask(
            baseDeps(r, fetch.fetchNegativeUnl, {
                rpcUrls: [primaryUrl, secondaryUrl],
                now: () => new Date(nowMs),
            }),
        );

        await task.run(taskContext());
        nowMs += 60_000;
        await task.run(taskContext());

        // Both runs exercise both passes over both URLs against the same still-pending target 257.
        expect(fetch.calls.map((call) => call.ledgerIndex)).toEqual([257, 257, 257, 257, 257, 257, 257, 257]);
        expect(r.snapshots).toEqual([]);
        const rejected = makeNegativeUnlReadRejectedEvent({
            observedAt,
            subject: null,
            reason: NegativeUnlReadRejectedReason.targetUnavailableAfterRetry,
            ledgerIndex: index(257),
            count: 4,
        });
        expect(r.facts).toEqual([
            rejected,
            makeNegativeUnlReadRejectedEvent({
                observedAt: new Date(nowMs),
                subject: null,
                reason: NegativeUnlReadRejectedReason.targetUnavailableAfterRetry,
                ledgerIndex: index(257),
                count: 4,
            }),
        ]);
    });

    it('backs off failed runs exponentially up to five minutes and resets after an endpoint answers', async () => {
        const r = recorder();
        const logs = recordingLogger();
        let nowMs = observedAt.getTime();
        const backoffsMs = [1_000, 2_000, 4_000, 8_000, 16_000, 32_000, 64_000, 128_000, 256_000, 300_000, 300_000];
        const failedRun: NegativeUnlFetchStep[] = [
            { kind: 'error', reason: 'negative_unl_rpc_failed' },
            { kind: 'error', reason: 'negative_unl_rpc_failed' },
        ];
        const fetch = scriptedFetch([
            ...backoffsMs.flatMap(() => failedRun),
            { kind: 'ok', snapshot: rpcSnapshot(257) },
            ...failedRun,
        ]);
        const clock = fakeAgreedLedger(agreedLedgerSnapshot(257));
        const task = createNegativeUnlTask(
            baseDeps(r, fetch.fetchNegativeUnl, {
                agreedLedger: clock.agreedLedger,
                now: () => new Date(nowMs),
                logger: logs.logger,
            }),
        );
        const loggedBackoffs = () =>
            logs.warns.flatMap((fields) => (fields.data?.backoffMs === undefined ? [] : [fields.data.backoffMs]));

        await task.run(taskContext());
        for (const backoffMs of backoffsMs) {
            const callCount = fetch.calls.length;
            nowMs += backoffMs - 1;
            await task.run(taskContext());
            expect(fetch.calls).toHaveLength(callCount);
            nowMs += 1;
            await task.run(taskContext());
            expect(fetch.calls.length).toBeGreaterThan(callCount);
        }

        expect(loggedBackoffs()).toEqual(backoffsMs);
        expect(r.snapshots).toHaveLength(1);

        clock.setCurrent(agreedLedgerSnapshot(513));
        await task.run(taskContext());
        expect(loggedBackoffs()).toEqual([...backoffsMs, 1_000]);
    });

    it('records the still-pending target on a later run once endpoints recover', async () => {
        const r = recorder();
        const snapshot = rpcSnapshot(257);
        const fetch = scriptedFetch([
            { kind: 'error', reason: 'negative_unl_rpc_failed' },
            { kind: 'error', reason: 'negative_unl_rpc_failed' },
            { kind: 'error', reason: 'negative_unl_rpc_failed' },
            { kind: 'error', reason: 'negative_unl_rpc_failed' },
            { kind: 'ok', snapshot },
        ]);
        let nowMs = observedAt.getTime();
        const task = createNegativeUnlTask(
            baseDeps(r, fetch.fetchNegativeUnl, {
                rpcUrls: [primaryUrl, secondaryUrl],
                now: () => new Date(nowMs),
            }),
        );

        await task.run(taskContext());
        nowMs += 60_000;
        await task.run(taskContext());

        // First run: two failed passes (four calls). Second run: primary recovers on the first call.
        expect(fetch.calls.map((call) => call.ledgerIndex)).toEqual([257, 257, 257, 257, 257]);
        expect(r.snapshots).toEqual([observed(snapshot, new Date(nowMs))]);
        expect(r.facts).toEqual([
            makeNegativeUnlReadRejectedEvent({
                observedAt,
                subject: null,
                reason: NegativeUnlReadRejectedReason.targetUnavailableAfterRetry,
                ledgerIndex: index(257),
                count: 4,
            }),
            refreshSucceeded(snapshot, primaryUrl, new Date(nowMs)),
        ]);
    });

    it('stops retrying a failed-then-superseded target once a newer agreed ledger arrives', async () => {
        const r = recorder();
        const later = rpcSnapshot(513);
        const fetch = scriptedFetch([
            { kind: 'error', reason: 'negative_unl_rpc_failed' },
            { kind: 'error', reason: 'negative_unl_rpc_failed' },
            { kind: 'ok', snapshot: later },
        ]);
        const clock = fakeAgreedLedger(agreedLedgerSnapshot(257));
        let nowMs = observedAt.getTime();
        const task = createNegativeUnlTask(
            baseDeps(r, fetch.fetchNegativeUnl, { agreedLedger: clock.agreedLedger, now: () => new Date(nowMs) }),
        );

        await task.run(taskContext());
        nowMs += 1_000;
        clock.setCurrent(agreedLedgerSnapshot(513));
        await task.run(taskContext());
        clock.setCurrent(agreedLedgerSnapshot(257));
        await task.run(taskContext());

        // The obsolete 257 target is not revisited once 513 is recorded, even if the agreed ledger regresses.
        expect(fetch.calls.map((call) => call.ledgerIndex)).toEqual([257, 257, 513]);
        expect(r.snapshots).toEqual([observed(later, new Date(nowMs))]);
    });

    it('attributes a skipped target to the last invalid source across both passes', async () => {
        const r = recorder();
        const fetch = scriptedFetch([
            { kind: 'error', reason: 'negative_unl_rpc_invalid' },
            { kind: 'error', reason: 'negative_unl_rpc_failed' },
            { kind: 'error', reason: 'negative_unl_rpc_failed' },
            { kind: 'error', reason: 'negative_unl_rpc_invalid' },
        ]);
        const task = createNegativeUnlTask(
            baseDeps(r, fetch.fetchNegativeUnl, { rpcUrls: [primaryUrl, secondaryUrl] }),
        );

        await task.run(taskContext());

        expect(r.facts).toEqual([
            makeNegativeUnlReadRejectedEvent({
                observedAt,
                subject: secondaryUrl,
                reason: NegativeUnlReadRejectedReason.targetUnavailableAfterRetry,
                ledgerIndex: index(257),
                count: 4,
            }),
        ]);
    });

    it('advances to a later flag window after an earlier target is skipped', async () => {
        const r = recorder();
        const later = rpcSnapshot(513);
        const fetch = scriptedFetch([
            { kind: 'error', reason: 'negative_unl_rpc_failed' },
            { kind: 'error', reason: 'negative_unl_rpc_failed' },
            { kind: 'ok', snapshot: later },
        ]);
        const clock = fakeAgreedLedger(agreedLedgerSnapshot(257));
        let nowMs = observedAt.getTime();
        const task = createNegativeUnlTask(
            baseDeps(r, fetch.fetchNegativeUnl, { agreedLedger: clock.agreedLedger, now: () => new Date(nowMs) }),
        );

        await task.run(taskContext());
        nowMs += 1_000;
        clock.setCurrent(agreedLedgerSnapshot(513));
        await task.run(taskContext());

        expect(fetch.calls.map((call) => call.ledgerIndex)).toEqual([257, 257, 513]);
        expect(r.snapshots).toEqual([observed(later, new Date(nowMs))]);
    });

    it('uses only the latest logical target when the agreed ledger is already far ahead', async () => {
        const r = recorder();
        const snapshot = rpcSnapshot(1025);
        const fetch = scriptedFetch([{ kind: 'ok', snapshot }]);
        const clock = fakeAgreedLedger(agreedLedgerSnapshot(1025));
        const task = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl, { agreedLedger: clock.agreedLedger }));

        await task.run(taskContext());

        expect(fetch.calls.map((call) => call.ledgerIndex)).toEqual([1025]);
        expect(r.snapshots).toEqual([observed(snapshot)]);
    });

    it('does not revisit an older handled target when the agreed ledger regresses', async () => {
        const r = recorder();
        const snapshot = rpcSnapshot(513);
        const fetch = scriptedFetch([{ kind: 'ok', snapshot }]);
        const clock = fakeAgreedLedger(agreedLedgerSnapshot(513));
        const task = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl, { agreedLedger: clock.agreedLedger }));

        await task.run(taskContext());
        clock.setCurrent(agreedLedgerSnapshot(257));
        await task.run(taskContext());

        expect(fetch.calls.map((call) => call.ledgerIndex)).toEqual([513]);
        expect(r.snapshots).toEqual([observed(snapshot)]);
    });

    it('cancels during the retry wait without a second fetch or diagnostic', async () => {
        const r = recorder();
        const controller = new AbortController();
        const fetch = scriptedFetch([{ kind: 'error', reason: 'negative_unl_rpc_failed' }]);
        const waitForRetry: WaitForNegativeUnlRetry = async (_delayMs, opts) => {
            controller.abort();
            expect(opts.signal).toBe(controller.signal);
            return 'aborted';
        };
        const task = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl, { waitForRetry }));

        await task.run(taskContext(controller.signal));

        expect(fetch.calls).toHaveLength(1);
        expect(r.facts).toEqual([]);
        expect(r.snapshots).toEqual([]);
    });

    it('does not mark a target handled until its store write succeeds', async () => {
        const r = recorder();
        const logs = recordingLogger();
        const credentialedUrl = 'https://user:password@rpc-one.example/private?token=secret';
        const snapshot = rpcSnapshot(257);
        const fetch = scriptedFetch([
            { kind: 'ok', snapshot },
            { kind: 'ok', snapshot },
        ]);
        const task = createNegativeUnlTask(
            baseDeps(r, fetch.fetchNegativeUnl, { rpcUrls: [credentialedUrl], logger: logs.logger }),
        );
        r.failNextStore();

        await task.run(taskContext());
        await task.run(taskContext());
        await task.run(taskContext());

        expect(fetch.calls).toHaveLength(2);
        expect(r.snapshots).toEqual([observed(snapshot), observed(snapshot)]);
        expect(r.facts).toEqual([
            makeNegativeUnlReadRejectedEvent({
                observedAt,
                subject: credentialedUrl,
                reason: NegativeUnlReadRejectedReason.storeFailed,
                ledgerIndex: index(257),
            }),
            refreshSucceeded(snapshot, credentialedUrl),
        ]);
        expect(logs.errors[0]?.data).toMatchObject({ endpoint: 'https://rpc-one.example' });
        expect(JSON.stringify(logs.errors)).not.toMatch(/password|token=secret/);
    });

    it('stores an empty exact-target entryNotFound snapshot as a normal read', async () => {
        const r = recorder();
        const snapshot = rpcSnapshot(257, []);
        const fetch = scriptedFetch([{ kind: 'ok', snapshot }]);
        const task = createNegativeUnlTask(baseDeps(r, fetch.fetchNegativeUnl));

        await task.run(taskContext());

        expect(r.snapshots).toEqual([observed(snapshot)]);
        expect(r.facts).toEqual([refreshSucceeded(snapshot)]);
    });

    it('emits no success when cancellation arrives as the store returns', async () => {
        const r = recorder();
        const controller = new AbortController();
        const snapshot = rpcSnapshot(257);
        const fetch = scriptedFetch([{ kind: 'ok', snapshot }]);
        const store: NegativeUnlStore = {
            recordNegativeUnlSnapshot: async (stored) => {
                r.snapshots.push(stored);
                controller.abort();
                return Result.ok();
            },
        };
        const task = createNegativeUnlTask({ ...baseDeps(r, fetch.fetchNegativeUnl), store });

        await task.run(taskContext(controller.signal));

        expect(r.snapshots).toEqual([observed(snapshot)]);
        expect(r.facts).toEqual([]);
    });
});
