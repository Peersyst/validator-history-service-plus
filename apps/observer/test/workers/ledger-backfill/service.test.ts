import { describe, expect, it } from '@jest/globals';
import {
    Result,
    ledgerHashToString,
    ledgerIndexToNumber,
    parseLedgerHash,
    parseLedgerIndex,
    type CorroboratedLedgerBranch,
    type LedgerClose,
    type LedgerIndex,
} from '@vhs-plus/domain';
import { ValidatedLedgerCloseRpcError } from '@vhs-plus/xrpl';
import type { ErrorLogFields, LogFields, Logger } from '../../../src/runtime/logger.ts';
import {
    createLedgerBackfillService,
    type FetchValidatedLedgerClose,
    type LedgerBackfillStore,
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
    readonly store: Partial<LedgerBackfillStore>;
    readonly logger?: Logger;
    readonly now?: () => Date;
}) {
    return createLedgerBackfillService({
        rpcUrls: args.urls ?? ['https://archive-1.test', 'https://archive-2.test'],
        timeoutMs: 10_000,
        concurrency: args.concurrency ?? 4,
        fetchLedgerClose: args.fetch ?? (async () => rpcFailure()),
        store: {
            recordCorroboratedLedgerBranches: async () => {},
            ...args.store,
        },
        logger: args.logger ?? silentLogger,
        now: args.now ?? (() => firstCorroboratedAt),
    });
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

    it('does not corroborate matching hashes with different retained metadata', async () => {
        const writes: CorroboratedLedgerBranch[][] = [];
        const backfill = service({
            fetch: async ({ url }) =>
                Result.ok(
                    close(100, 'A', {
                        closeTime: url.endsWith('1.test') ? '2026-07-10T12:00:01.000Z' : '2026-07-10T12:00:02.000Z',
                        txnCount: url.endsWith('1.test') ? 1 : 2,
                    }),
                ),
            store: {
                recordCorroboratedLedgerBranches: async (branches) => {
                    writes.push([...branches]);
                },
            },
        });

        const result = await backfill.backfillLedgerIndexes([index(100)], new AbortController().signal);

        expect(result).toMatchObject({ kind: 'incomplete', missingLedgerIndexCount: 1, branchesRecorded: 0 });
        expect(writes).toEqual([]);
    });

    it('does not choose between two independently corroborated tuples for the same hash', async () => {
        const urls = ['https://one.test', 'https://two.test', 'https://three.test', 'https://four.test'];
        const writes: CorroboratedLedgerBranch[][] = [];
        const backfill = service({
            urls,
            fetch: async ({ url }) =>
                Result.ok(
                    close(100, 'A', {
                        txnCount: url.includes('one') || url.includes('two') ? 1 : 2,
                    }),
                ),
            store: {
                recordCorroboratedLedgerBranches: async (branches) => {
                    writes.push([...branches]);
                },
            },
        });

        const result = await backfill.backfillLedgerIndexes([index(100)], new AbortController().signal);

        expect(result).toMatchObject({ kind: 'incomplete', missingLedgerIndexCount: 1, branchesRecorded: 0 });
        expect(writes).toEqual([]);
    });

    it('corroborates the complete retained ledger tuple', async () => {
        const writes: CorroboratedLedgerBranch[][] = [];
        const backfill = service({
            fetch: async () => Result.ok(close(100, 'A', { txnCount: 2 })),
            store: {
                recordCorroboratedLedgerBranches: async (branches) => {
                    writes.push([...branches]);
                },
            },
        });

        await expect(backfill.backfillLedgerIndexes([index(100)], new AbortController().signal)).resolves.toEqual({
            kind: 'completed',
            indexesRequested: 1,
            branchesRecorded: 1,
        });
        expect(writes[0]?.[0]).toMatchObject({ txnCount: 2, firstCorroboratedAt });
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

    it('persists two divergent hashes when each complete tuple independently reaches quorum', async () => {
        const urls = ['https://one.test', 'https://two.test', 'https://three.test', 'https://four.test'];
        const writes: CorroboratedLedgerBranch[][] = [];
        const backfill = service({
            urls,
            fetch: async ({ url }) => Result.ok(close(100, url.includes('one') || url.includes('two') ? 'A' : 'B')),
            store: {
                recordCorroboratedLedgerBranches: async (branches) => {
                    writes.push([...branches]);
                },
            },
        });

        const result = await backfill.backfillLedgerIndexes([index(100)], new AbortController().signal);

        expect(result).toEqual({ kind: 'completed', indexesRequested: 1, branchesRecorded: 2 });
        expect(writes[0]?.map((entry) => ledgerHashToString(entry.ledgerHash)).sort()).toEqual([
            'A'.repeat(64),
            'B'.repeat(64),
        ]);
    });

    it('deduplicates requested indexes so one URL cannot vote twice', async () => {
        let calls = 0;
        const backfill = service({
            fetch: async () => {
                calls += 1;
                return Result.ok(close(100, 'A'));
            },
            store: { recordCorroboratedLedgerBranches: async () => {} },
        });

        const result = await backfill.backfillLedgerIndexes(
            [index(100), index(100), index(100)],
            new AbortController().signal,
        );

        expect(calls).toBe(2);
        expect(result).toEqual({ kind: 'completed', indexesRequested: 1, branchesRecorded: 1 });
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
        controller.abort();
        pending[0]?.resolve(Result.ok(close(100, 'A')));
        pending[1]?.resolve(Result.ok(close(100, 'A')));

        await expect(running).resolves.toEqual({ kind: 'aborted' });
        expect(writes).toBe(0);
        expect(logs.calls).toEqual([]);
    });

    it('continues other indexes after a direct-store failure', async () => {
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
        expect(logs.calls[0]?.fields.data).toMatchObject({
            sourceCount: 3,
            fetchFailureCount: 1,
            sourceFailureCounts: [{ sourceOrdinal: 1, count: 1 }],
            quorumMissingLedgerIndexCount: 0,
        });
        expect(logs.calls[0]?.fields).not.toHaveProperty('err');
    });

    it('bounds the incomplete index list and aggregates outage warnings per run', async () => {
        const logs = recordingLogger();
        const backfill = service({
            fetch: async () => rpcFailure(),
            store: { recordCorroboratedLedgerBranches: async () => {} },
            logger: logs.logger,
        });
        const indexes = Array.from({ length: 125 }, (_, offset) => index(1_000 + offset));

        const result = await backfill.backfillLedgerIndexes(indexes, new AbortController().signal);

        expect(result.kind).toBe('incomplete');
        if (result.kind === 'incomplete') {
            expect(result.missingLedgerIndexCount).toBe(125);
            expect(result.missingLedgerIndexes).toHaveLength(100);
        }
        expect(logs.calls).toHaveLength(1);
        expect(logs.calls[0]).toMatchObject({
            level: 'warn',
            message: 'ledger backfill run degraded',
            fields: {
                data: {
                    fetchFailureCount: 250,
                    sourceFailureCounts: [
                        { sourceOrdinal: 1, count: 125 },
                        { sourceOrdinal: 2, count: 125 },
                    ],
                    quorumMissingLedgerIndexCount: 125,
                },
            },
        });
        expect(logs.calls[0]?.fields.data?.quorumMissingLedgerIndexes).toHaveLength(10);
    });
});
