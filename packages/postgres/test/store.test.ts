import { it, expect, beforeAll, afterAll, afterEach } from '@jest/globals';
import { eq } from 'drizzle-orm';
import { parseLedgerHash, parseLedgerIndex, parseNodePublicKey, Result, type LedgerHash } from '@vhs-plus/domain';
import type { FactForTable } from '@vhs-plus/facts';
import { createPostgresStore, type ObserverStore } from '../src/index.ts';
import { describeDb, expectRejectsWithCode, firstRow, startTestDb, truncateAll, type TestDb } from './support/pg.ts';
import {
    collectorEvent,
    crawlRun,
    ledger,
    node,
    nodeState,
    nodeVersion,
    validation,
    validator,
} from '../src/schema/index.ts';

function ledgerIndex(value: number) {
    const result = parseLedgerIndex(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function ledgerHash(value: string) {
    const result = parseLedgerHash(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function nodeKey(value: string) {
    const result = parseNodePublicKey(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function ledgerFact(payload: FactForTable<'ledger'>['payload']): FactForTable<'ledger'> {
    return { table: 'ledger', shape: 'sample', observedAt: payload.closeTime, payload };
}

function validationFact(payload: FactForTable<'validation'>['payload']): FactForTable<'validation'> {
    return { table: 'validation', shape: 'sample', observedAt: payload.arrivalTime, payload };
}

describeDb('observer store', () => {
    let h: TestDb;
    let store: ObserverStore;

    beforeAll(async () => {
        h = await startTestDb();
        store = createPostgresStore(h.connectionString);
    }, 120_000);

    afterEach(async () => {
        await truncateAll(h.db);
    });

    afterAll(async () => {
        try {
            await store?.close();
        } finally {
            await h?.stop();
        }
    });

    it('exposes a queued fact persistence seam for ledger closes', async () => {
        const payload = {
            ledgerIndex: ledgerIndex(10),
            ledgerHash: ledgerHash('A'.repeat(64)),
            closeTime: new Date('2026-01-01T00:00:01.000Z'),
            txnCount: 3,
        };

        await store.persistFactBatch({ table: 'ledger', facts: [ledgerFact(payload)] });
        await store.persistFactBatch({ table: 'ledger', facts: [ledgerFact(payload)] });

        expect(await h.db.select().from(ledger)).toHaveLength(1);
        expect(await h.db.select().from(validation)).toHaveLength(0);
    });

    it('persists validation facts and creates validator anchors', async () => {
        await store.persistFactBatch({
            table: 'validation',
            facts: [
                validationFact({
                    validatorMasterKey: 'V1',
                    ledgerIndex: ledgerIndex(10),
                    ledgerHash: ledgerHash('A'.repeat(64)),
                    status: 'full',
                    signingTime: null,
                    arrivalTime: new Date('2026-01-01T00:00:02.000Z'),
                }),
            ],
        });
        await store.persistFactBatch({
            table: 'validation',
            facts: [
                validationFact({
                    validatorMasterKey: 'V1',
                    ledgerIndex: ledgerIndex(10),
                    ledgerHash: ledgerHash('A'.repeat(64)),
                    status: 'full',
                    signingTime: null,
                    arrivalTime: new Date('2026-01-01T00:00:02.000Z'),
                }),
            ],
        });

        expect(await h.db.select().from(validator)).toHaveLength(1);
        expect(await h.db.select().from(validation)).toHaveLength(1);
    });

    it('uses the earliest arrival time in the batch for a new validator anchor', async () => {
        await store.persistFactBatch({
            table: 'validation',
            facts: [
                validationFact({
                    validatorMasterKey: 'V1',
                    ledgerIndex: ledgerIndex(11),
                    ledgerHash: ledgerHash('B'.repeat(64)),
                    status: 'full',
                    arrivalTime: new Date('2026-01-01T00:00:03.000Z'),
                }),
                validationFact({
                    validatorMasterKey: 'V1',
                    ledgerIndex: ledgerIndex(10),
                    ledgerHash: ledgerHash('A'.repeat(64)),
                    status: 'full',
                    arrivalTime: new Date('2026-01-01T00:00:02.000Z'),
                }),
            ],
        });

        const row = firstRow(await h.db.select().from(validator).where(eq(validator.masterKey, 'V1')));
        expect(row.firstSeen.toISOString()).toBe('2026-01-01T00:00:02.000Z');
    });

    it('persists collector event facts', async () => {
        const observedAt = new Date('2026-01-01T00:00:05.000Z');
        await store.persistFactBatch({
            table: 'collector_event',
            facts: [
                {
                    table: 'collector_event',
                    shape: 'sample',
                    observedAt,
                    payload: {
                        observedAt,
                        kind: 'writer_backpressure',
                        subject: 'sample',
                        reason: 'buffer_over_capacity',
                        count: 7,
                    },
                },
            ],
        });

        const rows = await h.db.select().from(collectorEvent);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).kind).toBe('writer_backpressure');
        expect(firstRow(rows).reason).toBe('buffer_over_capacity');
        expect(firstRow(rows).count).toBe(7);
    });

    it('rolls back validator anchors when a validation cannot be written', async () => {
        await expectRejectsWithCode(
            store.persistFactBatch({
                table: 'validation',
                facts: [
                    validationFact({
                        validatorMasterKey: 'V1',
                        ledgerIndex: ledgerIndex(10),
                        ledgerHash: null as unknown as LedgerHash,
                        status: 'full',
                        arrivalTime: new Date('2026-01-01T00:00:02.000Z'),
                    }),
                ],
            }),
            '23502',
        );

        expect(await h.db.select().from(validator)).toHaveLength(0);
        expect(await h.db.select().from(validation)).toHaveLength(0);
    });

    it('persists node version and state facts, each creating the node anchor', async () => {
        const key = nodeKey(Buffer.from(new Uint8Array(33).fill(2)).toString('base64'));
        const observedAt = new Date('2026-03-01T00:00:01.000Z');

        await store.persistFactBatch({
            table: 'node_version',
            facts: [
                {
                    table: 'node_version',
                    shape: 'changelog',
                    observedAt,
                    payload: { nodePublicKey: key, observedAt, version: '2.0.0' },
                },
            ],
        });
        await store.persistFactBatch({
            table: 'node_state',
            facts: [
                {
                    table: 'node_state',
                    shape: 'changelog',
                    observedAt,
                    payload: { nodePublicKey: key, observedAt, serverState: 'full' },
                },
            ],
        });

        expect(await h.db.select().from(node)).toHaveLength(1);
        expect(firstRow(await h.db.select().from(nodeVersion)).version).toBe('2.0.0');
        expect(firstRow(await h.db.select().from(nodeState)).serverState).toBe('full');
    });

    it('crawl store writes node history and suppresses unchanged changelog rows', async () => {
        const key = nodeKey(Buffer.from(new Uint8Array(33).fill(3)).toString('base64'));
        await store.crawl.recordNodeObservations([
            {
                publicKey: key,
                observedAt: new Date('2026-03-01T00:00:01.000Z'),
                direct: true,
                version: '2.0.0',
                serverState: 'full',
                oldestLedger: 100,
                newestLedger: 200,
                ledgerRanges: 1,
                ledgerCount: 101,
            },
        ]);
        await store.crawl.recordNodeObservations([
            {
                publicKey: key,
                observedAt: new Date('2026-03-01T00:00:02.000Z'),
                direct: true,
                version: '2.0.0',
                serverState: 'full',
                oldestLedger: 100,
                newestLedger: 240,
                ledgerRanges: 1,
                ledgerCount: 141,
            },
        ]);

        expect(await h.db.select().from(node)).toHaveLength(1);
        expect(await h.db.select().from(nodeVersion)).toHaveLength(1);
        expect(await h.db.select().from(nodeState)).toHaveLength(1);
    });

    it('startCrawl reaps an open run as interrupted then opens a new one; endCrawl closes it by id', async () => {
        const first = await store.crawl.startCrawl({ startedAt: new Date('2026-04-01T00:00:00.000Z') });
        if (Result.isError(first)) {
            throw first.error;
        }
        const second = await store.crawl.startCrawl({ startedAt: new Date('2026-04-01T00:02:00.000Z') });
        if (Result.isError(second)) {
            throw second.error;
        }
        const closed = await store.crawl.endCrawl({
            crawlId: second.value,
            finishedAt: new Date('2026-04-01T00:03:00.000Z'),
            nodesDiscovered: 5,
            result: 'success',
        });
        expect(Result.isOk(closed)).toBe(true);

        const rows = await h.db.select().from(crawlRun).orderBy(crawlRun.startedAt);
        expect(rows).toHaveLength(2);
        expect(rows[0]?.result).toBe('interrupted');
        expect(rows[1]?.result).toBe('success');
        expect(rows[1]?.nodesDiscovered).toBe(5);
    });

    it('endCrawl returns a tagged error when the crawl id is no longer open', async () => {
        const started = await store.crawl.startCrawl({ startedAt: new Date('2026-04-01T00:00:00.000Z') });
        if (Result.isError(started)) {
            throw started.error;
        }
        const closed = await store.crawl.endCrawl({
            crawlId: started.value,
            finishedAt: new Date('2026-04-01T00:03:00.000Z'),
            nodesDiscovered: 5,
            result: 'success',
        });
        expect(Result.isOk(closed)).toBe(true);

        const duplicateClose = await store.crawl.endCrawl({
            crawlId: started.value,
            finishedAt: new Date('2026-04-01T00:04:00.000Z'),
            nodesDiscovered: 5,
            result: 'success',
        });
        expect(Result.isError(duplicateClose)).toBe(true);
        if (!Result.isError(duplicateClose)) {
            throw new Error('expected duplicate close to fail');
        }
        expect(duplicateClose.error).toMatchObject({ _tag: 'CrawlRunNotOpen' });
    });
});
