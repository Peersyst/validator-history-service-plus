import { describe, expect, it } from '@jest/globals';
import {
    Result,
    ledgerHashToString,
    ledgerIndexToNumber,
    parseLedgerHash,
    parseLedgerIndex,
    type CorroboratedLedgerBranch,
    type LedgerBranchKey,
    type LedgerClose,
    type LedgerHash,
    type LedgerIndex,
} from '@vhs-plus/domain';
import { LedgerParentRpcError, ValidatedLedgerCloseRpcError } from '@vhs-plus/xrpl';
import type { ErrorLogFields, LogFields, Logger } from '../../../src/runtime/logger.ts';
import {
    createLedgerBackfillService,
    type FetchLedgerParent,
    type FetchValidatedLedgerClose,
    type LedgerBackfillStore,
    type LedgerBranchParentPage,
    type ParentFillOutcome,
} from '../../../src/workers/ledger-backfill/service.ts';
import { silentLogger } from '../../support/logger.ts';

const firstCorroboratedAt = new Date('2026-07-10T12:00:03.000Z');

function index(value: number): LedgerIndex {
    const parsed = parseLedgerIndex(value);
    if (Result.isError(parsed)) throw parsed.error;
    return parsed.value;
}

function close(
    ledgerIndex: number,
    hashCharacter: string,
    metadata: { readonly closeTime?: string; readonly txnCount?: number } = {},
): LedgerClose {
    const hash = parseLedgerHash(hashCharacter.repeat(64));
    if (Result.isError(hash)) throw hash.error;
    return {
        ledgerIndex: index(ledgerIndex),
        ledgerHash: hash.value,
        closeTime: new Date(metadata.closeTime ?? '2026-07-10T12:00:00.000Z'),
        txnCount: metadata.txnCount ?? 1,
        parentHash: null,
    };
}

function rpcFailure(reason: ConstructorParameters<typeof ValidatedLedgerCloseRpcError>[0] = 'request_failed') {
    return Result.err(new ValidatedLedgerCloseRpcError(reason, 'arbitrary secret cause'));
}

function deferred<T>(): { readonly promise: Promise<T>; readonly resolve: (value: T) => void } {
    let resolve!: (value: T) => void;
    const promise = new Promise<T>((done) => {
        resolve = done;
    });
    return { promise, resolve };
}

function recordingLogger(): {
    readonly logger: Logger;
    readonly calls: Array<{
        readonly level: string;
        readonly fields: LogFields | ErrorLogFields;
        readonly message: string;
    }>;
} {
    const calls: Array<{ level: string; fields: LogFields | ErrorLogFields; message: string }> = [];
    return {
        calls,
        logger: {
            debug: (fields, message) => calls.push({ level: 'debug', fields, message }),
            info: (fields, message) => calls.push({ level: 'info', fields, message }),
            warn: (fields, message) => calls.push({ level: 'warn', fields, message }),
            error: (fields, message) => calls.push({ level: 'error', fields, message }),
        },
    };
}

function service(args: {
    readonly urls?: readonly string[];
    readonly concurrency?: number;
    readonly fetch?: FetchValidatedLedgerClose;
    readonly fetchParent?: FetchLedgerParent;
    readonly store: Partial<LedgerBackfillStore>;
    readonly logger?: Logger;
    readonly now?: () => Date;
}) {
    return createLedgerBackfillService({
        rpcUrls: args.urls ?? ['https://archive-1.test', 'https://archive-2.test'],
        timeoutMs: 10_000,
        concurrency: args.concurrency ?? 4,
        fetchLedgerClose: args.fetch ?? (async () => rpcFailure()),
        ...(args.fetchParent !== undefined ? { fetchLedgerParent: args.fetchParent } : {}),
        store: {
            recordCorroboratedLedgerBranches: async () => {},
            loadBranchesMissingParentHash: async () => ({ keys: [], highWater: null, moreInCycle: false }),
            fillLedgerBranchParentHash: async () => 'filled',
            ...args.store,
        },
        logger: args.logger ?? silentLogger,
        now: args.now ?? (() => firstCorroboratedAt),
    });
}

// A faithful in-memory model of the persistence keyset used by the enrichment scheduler: the same
// null-parent filter, `(ledger_index, ledger_hash)` order, fixed high-water (`through`), and keyset
// (`after`) semantics as loadBranchesMissingParentHash, so service-level scheduling behavior is exact.
const enrichmentParentHash = ((): LedgerHash => {
    const parsed = parseLedgerHash('E'.repeat(64));
    if (Result.isError(parsed)) throw parsed.error;
    return parsed.value;
})();

function branchKey(value: number): LedgerBranchKey {
    const hash = parseLedgerHash(value.toString(16).toUpperCase().padStart(64, '0'));
    if (Result.isError(hash)) throw hash.error;
    return { ledgerIndex: index(value), ledgerHash: hash.value };
}

function keyId(key: LedgerBranchKey): string {
    return `${ledgerIndexToNumber(key.ledgerIndex)}#${ledgerHashToString(key.ledgerHash)}`;
}

function compareKey(a: LedgerBranchKey, b: LedgerBranchKey): number {
    const ai = ledgerIndexToNumber(a.ledgerIndex);
    const bi = ledgerIndexToNumber(b.ledgerIndex);
    if (ai !== bi) return ai - bi;
    const ah = ledgerHashToString(a.ledgerHash);
    const bh = ledgerHashToString(b.ledgerHash);
    return ah < bh ? -1 : ah > bh ? 1 : 0;
}

function range(start: number, end: number): number[] {
    return Array.from({ length: end - start + 1 }, (_, offset) => start + offset);
}

function modelStore(
    indexes: readonly number[],
    opts: { readonly onFill?: (key: LedgerBranchKey) => Promise<ParentFillOutcome> } = {},
) {
    const missing = new Map<string, LedgerBranchKey>();
    for (const value of indexes) {
        const key = branchKey(value);
        missing.set(keyId(key), key);
    }
    const loadCalls: Array<{
        readonly after: LedgerBranchKey | null;
        readonly through: LedgerBranchKey | null;
        readonly limit: number;
    }> = [];
    const fillCalls: LedgerBranchKey[] = [];
    let throwLoadOnce = false;

    const store: LedgerBackfillStore = {
        recordCorroboratedLedgerBranches: async () => {},
        loadBranchesMissingParentHash: async ({ after, through, limit }): Promise<LedgerBranchParentPage> => {
            loadCalls.push({ after, through, limit });
            if (throwLoadOnce) {
                throwLoadOnce = false;
                throw new Error('load failed');
            }
            const all = [...missing.values()].sort(compareKey);
            const highWater = through ?? all.at(-1) ?? null;
            if (highWater === null) {
                return { keys: [], highWater: null, moreInCycle: false };
            }
            const within = all.filter(
                (key) => compareKey(key, highWater) <= 0 && (after === null || compareKey(key, after) > 0),
            );
            return { keys: within.slice(0, limit), highWater, moreInCycle: within.length > limit };
        },
        fillLedgerBranchParentHash: async ({ key }) => {
            fillCalls.push(key);
            if (opts.onFill !== undefined) {
                return opts.onFill(key);
            }
            missing.delete(keyId(key));
            return 'filled';
        },
    };

    return {
        store,
        missing,
        loadCalls,
        fillCalls,
        insert: (value: number) => {
            const key = branchKey(value);
            missing.set(keyId(key), key);
        },
        remove: (value: number) => missing.delete(keyId(branchKey(value))),
        throwLoadOnce: () => {
            throwLoadOnce = true;
        },
    };
}

function uniqueSorted(values: readonly number[]): number[] {
    return [...new Set(values)].sort((a, b) => a - b);
}

describe('ledger backfill service', () => {
    it('requires at least two distinct sources', () => {
        const fetch: FetchValidatedLedgerClose = async () => rpcFailure();
        const store: Partial<LedgerBackfillStore> = { recordCorroboratedLedgerBranches: async () => {} };

        expect(() => service({ urls: ['https://only.test'], fetch, store })).toThrow(/at least two/);
        expect(() => service({ urls: ['https://same.test', 'https://same.test'], fetch, store })).toThrow(/distinct/);
        expect(() => service({ urls: ['https://same.test', 'https://same.test/'], fetch, store })).toThrow(/distinct/);
        expect(() => service({ urls: ['ftp://archive.test', 'https://archive.test'], fetch, store })).toThrow(
            /HTTP or HTTPS/,
        );
    });

    it('uses completion order metadata from the response that crosses quorum', async () => {
        const first = deferred<Awaited<ReturnType<FetchValidatedLedgerClose>>>();
        const second = deferred<Awaited<ReturnType<FetchValidatedLedgerClose>>>();
        const writes: CorroboratedLedgerBranch[][] = [];
        const backfill = service({
            fetch: ({ url }) => (url.endsWith('1.test') ? first.promise : second.promise),
            store: {
                recordCorroboratedLedgerBranches: async (branches) => {
                    writes.push([...branches]);
                },
            },
        });

        const running = backfill.backfillLedgerIndexes([index(100)], new AbortController().signal);
        second.resolve(Result.ok(close(100, 'A', { closeTime: '2026-07-10T12:00:02.000Z', txnCount: 2 })));
        await Promise.resolve();
        first.resolve(Result.ok(close(100, 'A', { closeTime: '2026-07-10T12:00:01.000Z', txnCount: 1 })));

        await expect(running).resolves.toEqual({ kind: 'completed', indexesRequested: 1, branchesRecorded: 1 });
        expect(writes).toHaveLength(1);
        expect(writes[0]?.[0]?.closeTime.toISOString()).toBe('2026-07-10T12:00:01.000Z');
        expect(writes[0]?.[0]?.txnCount).toBe(1);
        expect(writes[0]?.[0]?.firstCorroboratedAt).toBe(firstCorroboratedAt);
    });

    it('uses a threshold of three with 30 sources', async () => {
        const urls = Array.from({ length: 30 }, (_, i) => `https://archive-${i}.test`);
        const writes: CorroboratedLedgerBranch[][] = [];
        const fetch: FetchValidatedLedgerClose = async ({ url }) => {
            const ordinal = Number(/archive-(\d+)/.exec(url)?.[1]);
            if (ordinal < 2) return Result.ok(close(100, 'A'));
            if (ordinal < 5) return Result.ok(close(100, 'B'));
            return rpcFailure();
        };
        const backfill = service({
            urls,
            concurrency: 8,
            fetch,
            store: {
                recordCorroboratedLedgerBranches: async (branches) => {
                    writes.push([...branches]);
                },
            },
        });

        const result = await backfill.backfillLedgerIndexes([index(100)], new AbortController().signal);

        expect(result).toEqual({ kind: 'completed', indexesRequested: 1, branchesRecorded: 1 });
        expect(writes[0]?.map((entry) => ledgerHashToString(entry.ledgerHash))).toEqual(['B'.repeat(64)]);
    });

    it('retains a divergent branch only when that branch reaches its own quorum', async () => {
        const urls = ['https://one.test', 'https://two.test', 'https://three.test', 'https://four.test'];
        const writes: CorroboratedLedgerBranch[][] = [];
        const backfill = service({
            urls,
            fetch: async ({ url }) => {
                if (url.includes('one') || url.includes('two')) return Result.ok(close(100, 'A'));
                if (url.includes('three')) return Result.ok(close(100, 'B'));
                return rpcFailure();
            },
            store: {
                recordCorroboratedLedgerBranches: async (branches) => {
                    writes.push([...branches]);
                },
            },
        });

        await backfill.backfillLedgerIndexes([index(100)], new AbortController().signal);

        expect(writes[0]?.map((entry) => ledgerHashToString(entry.ledgerHash))).toEqual(['A'.repeat(64)]);
    });

    it('persists two divergent branches when each independently reaches quorum', async () => {
        const urls = ['https://one.test', 'https://two.test', 'https://three.test', 'https://four.test'];
        const writes: CorroboratedLedgerBranch[][] = [];
        const corroborationTimes = [new Date('2026-07-10T12:00:03.000Z'), new Date('2026-07-10T12:00:04.000Z')];
        let clockCalls = 0;
        const backfill = service({
            urls,
            fetch: async ({ url }) => Result.ok(close(100, url.includes('one') || url.includes('two') ? 'A' : 'B')),
            store: {
                recordCorroboratedLedgerBranches: async (branches) => {
                    writes.push([...branches]);
                },
            },
            now: () => {
                const value = corroborationTimes[clockCalls];
                if (value === undefined) throw new Error('backfill clock called after every branch crossed quorum');
                clockCalls += 1;
                return value;
            },
        });

        const result = await backfill.backfillLedgerIndexes([index(100)], new AbortController().signal);

        expect(result).toEqual({ kind: 'completed', indexesRequested: 1, branchesRecorded: 2 });
        expect(writes[0]?.map((entry) => ledgerHashToString(entry.ledgerHash)).sort()).toEqual([
            'A'.repeat(64),
            'B'.repeat(64),
        ]);
        expect(clockCalls).toBe(2);
        expect(writes[0]?.map((entry) => entry.firstCorroboratedAt).sort()).toEqual(corroborationTimes);
    });

    it('deduplicates requested indexes so one URL cannot vote twice', async () => {
        let calls = 0;
        const writes: CorroboratedLedgerBranch[][] = [];
        const backfill = service({
            fetch: async () => {
                calls += 1;
                return Result.ok(close(100, 'A'));
            },
            store: {
                recordCorroboratedLedgerBranches: async (branches) => {
                    writes.push([...branches]);
                },
            },
        });

        const result = await backfill.backfillLedgerIndexes(
            [index(100), index(100), index(100)],
            new AbortController().signal,
        );

        expect(calls).toBe(2);
        expect(result).toEqual({ kind: 'completed', indexesRequested: 1, branchesRecorded: 1 });
        expect(writes).toHaveLength(1);
    });

    it('bounds fetch concurrency globally across all indexes and sources', async () => {
        let active = 0;
        let maxActive = 0;
        const fetch: FetchValidatedLedgerClose = async ({ ledgerIndex }) => {
            active += 1;
            maxActive = Math.max(maxActive, active);
            await new Promise<void>((resolve) => setImmediate(resolve));
            active -= 1;
            return Result.ok(close(ledgerIndexToNumber(ledgerIndex), 'A'));
        };
        const backfill = service({
            concurrency: 3,
            fetch,
            store: { recordCorroboratedLedgerBranches: async () => {} },
        });

        await backfill.backfillLedgerIndexes(
            [index(100), index(101), index(102), index(103)],
            new AbortController().signal,
        );

        expect(maxActive).toBe(3);
    });

    it('aborts without late writes or logs after pending fetches settle', async () => {
        const pending = [
            deferred<Awaited<ReturnType<FetchValidatedLedgerClose>>>(),
            deferred<Awaited<ReturnType<FetchValidatedLedgerClose>>>(),
        ];
        let calls = 0;
        let writes = 0;
        const logs = recordingLogger();
        const backfill = service({
            fetch: () => pending[calls++]?.promise ?? Promise.resolve(rpcFailure()),
            store: { recordCorroboratedLedgerBranches: async () => void (writes += 1) },
            logger: logs.logger,
        });
        const controller = new AbortController();

        const running = backfill.backfillLedgerIndexes([index(100)], controller.signal);
        await Promise.resolve();
        expect(calls).toBe(2);
        controller.abort();
        pending[0]?.resolve(Result.ok(close(100, 'A')));
        pending[1]?.resolve(Result.ok(close(100, 'A')));

        await expect(running).resolves.toEqual({ kind: 'aborted' });
        expect(writes).toBe(0);
        expect(logs.calls).toEqual([]);
    });

    it('continues other indexes after a safe direct-store failure', async () => {
        const writes: number[] = [];
        const logs = recordingLogger();
        const backfill = service({
            fetch: async ({ ledgerIndex }) => Result.ok(close(ledgerIndexToNumber(ledgerIndex), 'A')),
            store: {
                recordCorroboratedLedgerBranches: async (branches) => {
                    const ledgerIndex = ledgerIndexToNumber(branches[0]?.ledgerIndex ?? index(1));
                    if (ledgerIndex === 100) throw new Error('postgres://user:secret@database/private');
                    writes.push(ledgerIndex);
                },
            },
            logger: logs.logger,
        });

        const result = await backfill.backfillLedgerIndexes([index(100), index(101)], new AbortController().signal);

        expect(result).toMatchObject({
            kind: 'incomplete',
            indexesRequested: 2,
            branchesRecorded: 1,
            missingLedgerIndexCount: 1,
        });
        if (result.kind === 'incomplete') {
            expect(result.missingLedgerIndexes.map(ledgerIndexToNumber)).toEqual([100]);
        }
        expect(writes).toEqual([101]);
        expect(JSON.stringify(logs.calls)).not.toContain('secret');
        expect(JSON.stringify(logs.calls)).not.toContain('postgres://');
        expect(logs.calls[0]?.fields).not.toHaveProperty('err');
    });

    it('logs failed sources by ordinal without exposing credentialed URLs or arbitrary causes', async () => {
        const logs = recordingLogger();
        const urls = [
            'https://user:password@one.test',
            'https://user:password@two.test',
            'https://user:password@three.test',
        ];
        const backfill = service({
            urls,
            fetch: async ({ url }) => {
                if (url.includes('one')) throw new Error('arbitrary secret cause');
                return Result.ok(close(100, 'A'));
            },
            store: { recordCorroboratedLedgerBranches: async () => {} },
            logger: logs.logger,
        });

        await backfill.backfillLedgerIndexes([index(100)], new AbortController().signal);

        const serialized = JSON.stringify(logs.calls);
        expect(serialized).not.toContain('password');
        expect(serialized).not.toContain('arbitrary secret cause');
        expect(logs.calls[0]?.fields.data).toMatchObject({ sourceOrdinal: 1, sourceCount: 3 });
        expect(logs.calls[0]?.fields).not.toHaveProperty('err');
    });

    it('bounds the incomplete index list while reporting the full missing count', async () => {
        const backfill = service({
            fetch: async () => rpcFailure(),
            store: { recordCorroboratedLedgerBranches: async () => {} },
        });
        const indexes = Array.from({ length: 125 }, (_, offset) => index(1_000 + offset));

        const result = await backfill.backfillLedgerIndexes(indexes, new AbortController().signal);

        expect(result.kind).toBe('incomplete');
        if (result.kind === 'incomplete') {
            expect(result.missingLedgerIndexCount).toBe(125);
            expect(result.missingLedgerIndexes).toHaveLength(100);
        }
    });
});

describe('ledger parent-hash enrichment', () => {
    const openSignal = () => new AbortController().signal;

    const successParent: FetchLedgerParent = async ({ ledgerIndex, ledgerHash }) =>
        Result.ok({ ledgerIndex, ledgerHash, parentHash: enrichmentParentHash });

    it('attempts exactly the first 100 on run one, then branch 101 on run two before retrying failures', async () => {
        const model = modelStore(range(1, 101));
        let attempted: number[] = [];
        const fetchParent: FetchLedgerParent = async ({ ledgerIndex, ledgerHash }) => {
            const value = ledgerIndexToNumber(ledgerIndex);
            attempted.push(value);
            // The first 100 fail permanently; branch 101 succeeds.
            if (value <= 100) return Result.err(new LedgerParentRpcError('rpc_error', 'permanent'));
            return Result.ok({ ledgerIndex, ledgerHash, parentHash: enrichmentParentHash });
        };
        const backfill = service({ store: model.store, fetchParent });

        attempted = [];
        const runOne = await backfill.enrichMissingParentHashes(openSignal());
        const firstAttempts = uniqueSorted(attempted);

        attempted = [];
        const runTwo = await backfill.enrichMissingParentHashes(openSignal());
        const secondAttempts = uniqueSorted(attempted);

        expect(runOne).toMatchObject({ kind: 'attempted', attempted: 100, cycleComplete: false });
        expect(firstAttempts).toEqual(range(1, 100));
        // Advancing past the failing first page is what lets branch 101 be attempted next.
        expect(secondAttempts).toEqual([101]);
        expect(runTwo).toMatchObject({ kind: 'attempted', cycleComplete: true, filled: 1 });
        expect(model.missing.has(keyId(branchKey(101)))).toBe(false);
    });

    it('ends the fixed cycle despite newly inserted rows, then makes failures and new rows eligible next cycle', async () => {
        const model = modelStore(range(1, 150));
        let attempted: number[] = [];
        const fetchParent: FetchLedgerParent = async ({ ledgerIndex }) => {
            attempted.push(ledgerIndexToNumber(ledgerIndex));
            return Result.err(new LedgerParentRpcError('rpc_error', 'permanent'));
        };
        const backfill = service({ store: model.store, fetchParent });

        attempted = [];
        await backfill.enrichMissingParentHashes(openSignal()); // run one: keys 1..100, cursor -> 100, high-water 150

        model.insert(200); // a newer ledger arrives above the fixed high-water while the cycle is open

        attempted = [];
        model.loadCalls.length = 0;
        const runTwo = await backfill.enrichMissingParentHashes(openSignal()); // run two: keys 101..150, cycle ends
        expect(model.loadCalls[0]?.through).toEqual(branchKey(150)); // the high-water stayed fixed at 150
        expect(uniqueSorted(attempted)).toEqual(range(101, 150)); // branch 200 was not chased this cycle
        expect(runTwo).toMatchObject({ kind: 'attempted', cycleComplete: true });

        attempted = [];
        model.loadCalls.length = 0;
        await backfill.enrichMissingParentHashes(openSignal()); // run three: a new cycle opens
        expect(model.loadCalls[0]?.through).toBeNull(); // new cycle captures a fresh high-water
        expect(model.loadCalls[0]?.after).toBeNull();
        expect(uniqueSorted(attempted)).toContain(1); // an earlier failure is retried

        attempted = [];
        await backfill.enrichMissingParentHashes(openSignal()); // run four: later page of the new cycle
        expect(uniqueSorted(attempted)).toContain(200); // the newly inserted row is now eligible
    });

    it('clears both service values on a completed cycle so a new cycle captures a new high-water', async () => {
        const model = modelStore([1]);
        const backfill = service({ store: model.store, fetchParent: successParent });

        await backfill.enrichMissingParentHashes(openSignal()); // fills branch 1, single-page cycle completes
        expect(model.missing.size).toBe(0);

        model.insert(2);
        model.loadCalls.length = 0;
        await backfill.enrichMissingParentHashes(openSignal());
        // A completed cycle cleared the cursor and high-water, so the next run opens a fresh cycle.
        expect(model.loadCalls[0]).toMatchObject({ after: null, through: null });
    });

    it('completes and clears a cycle whose remaining rows were concurrently emptied', async () => {
        const model = modelStore(range(1, 150));
        const backfill = service({ store: model.store, fetchParent: successParent });

        await backfill.enrichMissingParentHashes(openSignal()); // page one fills 1..100, cursor -> 100, high-water 150

        // Everything remaining in the fixed cycle disappears before the next run (e.g. a concurrent fill).
        for (const value of range(101, 150)) model.remove(value);

        model.loadCalls.length = 0;
        const runTwo = await backfill.enrichMissingParentHashes(openSignal());
        expect(runTwo.kind).toBe('idle'); // empty page inside the cycle completes it
        expect(model.loadCalls[0]).toMatchObject({ after: branchKey(100), through: branchKey(150) });

        model.insert(400);
        model.loadCalls.length = 0;
        await backfill.enrichMissingParentHashes(openSignal());
        expect(model.loadCalls[0]).toMatchObject({ after: null, through: null }); // cleared, so a new cycle opens
    });

    it('advances the cursor after a whole page even when every fill in it fails', async () => {
        const model = modelStore(range(1, 101), {
            onFill: async () => {
                throw new Error('fill failed');
            },
        });
        const backfill = service({ store: model.store, fetchParent: successParent });

        await backfill.enrichMissingParentHashes(openSignal()); // page one: 100 fills all throw, cursor still advances

        model.loadCalls.length = 0;
        await backfill.enrichMissingParentHashes(openSignal());
        // The cursor advanced past the failed page, so run two reads strictly after key 100.
        expect(model.loadCalls[0]).toMatchObject({ after: branchKey(100), through: branchKey(101) });
    });

    it('does not advance scheduling state when a page load fails', async () => {
        const model = modelStore(range(1, 150));
        const alwaysFail: FetchLedgerParent = async () => Result.err(new LedgerParentRpcError('rpc_error', 'x'));
        const backfill = service({ store: model.store, fetchParent: alwaysFail });

        await backfill.enrichMissingParentHashes(openSignal()); // run one advances the cursor to 100

        model.throwLoadOnce();
        const failed = await backfill.enrichMissingParentHashes(openSignal());
        expect(failed).toMatchObject({ kind: 'load_failed' });

        model.loadCalls.length = 0;
        await backfill.enrichMissingParentHashes(openSignal());
        // A load failure left the cursor and high-water untouched, so the same page is retried.
        expect(model.loadCalls[0]).toMatchObject({ after: branchKey(100), through: branchKey(150) });
    });

    it('stops before loading when already cancelled and performs no fill', async () => {
        const model = modelStore(range(1, 3));
        const backfill = service({ store: model.store, fetchParent: successParent });
        const controller = new AbortController();
        controller.abort();

        const summary = await backfill.enrichMissingParentHashes(controller.signal);

        expect(summary).toMatchObject({ kind: 'aborted' });
        expect(model.loadCalls).toHaveLength(0);
        expect(model.fillCalls).toHaveLength(0);
    });

    it('does not dispatch a fill when cancellation is observed after RPC completion', async () => {
        const model = modelStore(range(1, 3));
        const controller = new AbortController();
        const fetchParent: FetchLedgerParent = async ({ ledgerIndex, ledgerHash }) => {
            controller.abort();
            return Result.ok({ ledgerIndex, ledgerHash, parentHash: enrichmentParentHash });
        };
        const backfill = service({ store: model.store, fetchParent });

        const summary = await backfill.enrichMissingParentHashes(controller.signal);
        expect(summary.kind).toBe('aborted');
        expect(model.fillCalls).toHaveLength(0); // aborted before any fill

        model.loadCalls.length = 0;
        await backfill.enrichMissingParentHashes(openSignal());
        expect(model.loadCalls[0]?.after).toBeNull(); // cursor never advanced on the cancelled run
    });

    it('drains an in-flight fill after cancellation and leaves the cycle unchanged', async () => {
        const fillGate = deferred<void>();
        const fillStarted = deferred<void>();
        let committed = false;
        const model = modelStore(range(1, 2), {
            onFill: async () => {
                fillStarted.resolve();
                await fillGate.promise;
                committed = true;
                return 'filled';
            },
        });
        const backfill = service({ store: model.store, fetchParent: successParent, concurrency: 1 });
        const controller = new AbortController();

        let settled = false;
        const running = backfill.enrichMissingParentHashes(controller.signal).finally(() => {
            settled = true;
        });
        await fillStarted.promise;
        controller.abort();
        await new Promise<void>((resolve) => setImmediate(resolve));

        try {
            expect(settled).toBe(false); // cancellation drains the fill already handed to persistence
            expect(committed).toBe(false);
            expect(model.fillCalls).toHaveLength(1); // no second target is dispatched after cancellation
        } finally {
            fillGate.resolve();
        }

        await expect(running).resolves.toEqual({
            kind: 'aborted',
            attempted: 1,
            filled: 1,
            cycleComplete: false,
        });
        expect(committed).toBe(true); // the in-flight idempotent fill may commit before cancellation completes
        expect(model.fillCalls).toHaveLength(1);

        model.loadCalls.length = 0;
        await backfill.enrichMissingParentHashes(openSignal());
        expect(model.loadCalls[0]).toMatchObject({ after: null, through: null });
    });

    it('bounds concurrency and never loads more than 100 targets per run', async () => {
        const model = modelStore(range(1, 250));
        let active = 0;
        let maxActive = 0;
        const fetchParent: FetchLedgerParent = async ({ ledgerIndex, ledgerHash }) => {
            active += 1;
            maxActive = Math.max(maxActive, active);
            await new Promise<void>((resolve) => setImmediate(resolve));
            active -= 1;
            return Result.ok({ ledgerIndex, ledgerHash, parentHash: enrichmentParentHash });
        };
        const backfill = service({ store: model.store, fetchParent, concurrency: 3 });

        await backfill.enrichMissingParentHashes(openSignal());

        expect(maxActive).toBe(3);
        expect(model.loadCalls[0]?.limit).toBe(100);
        expect(model.fillCalls).toHaveLength(100); // one page, never more than the limit
    });

    it('stops asking sources after the first valid matching response', async () => {
        const model = modelStore([5]);
        let calls = 0;
        const fetchParent: FetchLedgerParent = async ({ ledgerIndex, ledgerHash }) => {
            calls += 1;
            return Result.ok({ ledgerIndex, ledgerHash, parentHash: enrichmentParentHash });
        };
        const backfill = service({ store: model.store, fetchParent });

        await backfill.enrichMissingParentHashes(openSignal());

        expect(calls).toBe(1); // the second RPC URL is never consulted once the first answers
        expect(model.fillCalls).toHaveLength(1);
    });

    it('continues selection when the cursor row has since left the missing set', async () => {
        const model = modelStore(range(1, 150));
        const alwaysFail: FetchLedgerParent = async () => Result.err(new LedgerParentRpcError('rpc_error', 'x'));
        const backfill = service({ store: model.store, fetchParent: alwaysFail });

        await backfill.enrichMissingParentHashes(openSignal()); // cursor -> key(100)
        model.remove(100); // the cursor row is filled elsewhere and leaves the missing set

        model.loadCalls.length = 0;
        const runTwo = await backfill.enrichMissingParentHashes(openSignal());
        // The cursor key need not remain present: the page still resumes strictly after it.
        expect(model.loadCalls[0]).toMatchObject({ after: branchKey(100), through: branchKey(150) });
        expect(runTwo.kind).toBe('attempted');
    });

    it('is a no-op on an empty initial result and leaves a fresh cycle for the next run', async () => {
        const model = modelStore([]);
        const backfill = service({ store: model.store, fetchParent: successParent });

        const summary = await backfill.enrichMissingParentHashes(openSignal());

        expect(summary).toMatchObject({ kind: 'idle', attempted: 0, filled: 0 });
        expect(model.fillCalls).toHaveLength(0);
    });
});
