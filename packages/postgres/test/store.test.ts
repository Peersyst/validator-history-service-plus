import { it, expect, beforeAll, afterAll, afterEach } from '@jest/globals';
import { eq } from 'drizzle-orm';
import { parseLedgerHash, parseLedgerIndex, parseNodePublicKey, Result, type LedgerHash } from '@vhs-plus/domain';
import { createPostgresStore, type ObserverStore } from '../src/index.ts';
import { describeDb, expectRejectsWithCode, firstRow, startTestDb, truncateAll, type TestDb } from './support/pg.ts';
import {
    collectorEvent,
    ledger,
    validation,
    validator,
    node,
    nodeVersion,
    nodeState,
    nodeCoverage,
    crawlRun,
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

    it('writes ledger closes through the app-facing store API', async () => {
        const rows = [
            {
                ledgerIndex: ledgerIndex(10),
                ledgerHash: ledgerHash('A'.repeat(64)),
                closeTime: new Date('2026-01-01T00:00:01.000Z'),
                txnCount: 3,
            },
        ];

        await store.writeLedgerCloses(rows);
        await store.writeLedgerCloses(rows);

        expect(await h.db.select().from(ledger)).toHaveLength(1);
        expect(await h.db.select().from(validation)).toHaveLength(0);
    });

    it('writes validation observations and creates validator anchors', async () => {
        const rows = [
            {
                validatorMasterKey: 'V1',
                ledgerIndex: ledgerIndex(10),
                ledgerHash: ledgerHash('A'.repeat(64)),
                status: 'full' as const,
                signingTime: null,
                arrivalTime: new Date('2026-01-01T00:00:02.000Z'),
            },
        ];

        await store.writeValidationObservations(rows);
        await store.writeValidationObservations(rows);

        expect(await h.db.select().from(validator)).toHaveLength(1);
        expect(await h.db.select().from(validation)).toHaveLength(1);
    });

    it('uses the earliest arrival time in the batch for a new validator anchor', async () => {
        await store.writeValidationObservations([
            {
                validatorMasterKey: 'V1',
                ledgerIndex: ledgerIndex(11),
                ledgerHash: ledgerHash('B'.repeat(64)),
                status: 'full',
                arrivalTime: new Date('2026-01-01T00:00:03.000Z'),
            },
            {
                validatorMasterKey: 'V1',
                ledgerIndex: ledgerIndex(10),
                ledgerHash: ledgerHash('A'.repeat(64)),
                status: 'full',
                arrivalTime: new Date('2026-01-01T00:00:02.000Z'),
            },
        ]);

        const row = firstRow(await h.db.select().from(validator).where(eq(validator.masterKey, 'V1')));
        expect(row.firstSeen.toISOString()).toBe('2026-01-01T00:00:02.000Z');
    });

    it('writes collector events through the app-facing store API', async () => {
        await store.writeCollectorEvents([
            {
                observedAt: new Date('2026-01-01T00:00:05.000Z'),
                kind: 'writer_backpressure',
                subject: 'sample',
                reason: 'buffer_over_capacity',
                count: 7,
            },
        ]);

        const rows = await h.db.select().from(collectorEvent);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).kind).toBe('writer_backpressure');
        expect(firstRow(rows).reason).toBe('buffer_over_capacity');
        expect(firstRow(rows).count).toBe(7);
    });

    it('rolls back validator anchors when a validation cannot be written', async () => {
        await expectRejectsWithCode(
            store.writeValidationObservations([
                {
                    validatorMasterKey: 'V1',
                    ledgerIndex: ledgerIndex(10),
                    ledgerHash: null as unknown as LedgerHash,
                    status: 'full',
                    arrivalTime: new Date('2026-01-01T00:00:02.000Z'),
                },
            ]),
            '23502',
        );

        expect(await h.db.select().from(validator)).toHaveLength(0);
        expect(await h.db.select().from(validation)).toHaveLength(0);
    });

    it('writes node version and state changelogs and coverage, each creating the node anchor', async () => {
        // Pass the base64 peer-listing form (33 bytes) so the test needs no codec import. The store
        // persists the canonical base58 that parseNodePublicKey returns.
        const key = nodeKey(Buffer.from(new Uint8Array(33).fill(2)).toString('base64'));
        const observedAt = new Date('2026-03-01T00:00:01.000Z');

        await store.writeNodeVersions([{ nodePublicKey: key, observedAt, version: '2.0.0' }]);
        await store.writeNodeStates([{ nodePublicKey: key, observedAt, serverState: 'full' }]);
        await store.recordNodeCoverage([
            {
                nodePublicKey: key,
                observedAt,
                direct: true,
                oldestLedger: 100,
                newestLedger: 200,
                ledgerRanges: 1,
                ledgerCount: 101,
            },
        ]);

        expect(await h.db.select().from(node)).toHaveLength(1);
        expect(firstRow(await h.db.select().from(nodeVersion)).version).toBe('2.0.0');
        expect(firstRow(await h.db.select().from(nodeState)).serverState).toBe('full');
        expect(firstRow(await h.db.select().from(nodeCoverage))).toMatchObject({
            oldestLedger: 100,
            newestLedger: 200,
        });
    });

    it('recordNodeObservations writes node history and suppresses unchanged changelog rows', async () => {
        const key = nodeKey(Buffer.from(new Uint8Array(33).fill(3)).toString('base64'));
        await store.recordNodeObservations([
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
        await store.recordNodeObservations([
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
        expect(firstRow(await h.db.select().from(nodeCoverage))).toMatchObject({ newestLedger: 240, ledgerCount: 141 });
    });

    it('startCrawl reaps an open run as interrupted then opens a new one; endCrawl closes it', async () => {
        await store.startCrawl({ startedAt: new Date('2026-04-01T00:00:00.000Z') });
        await store.startCrawl({ startedAt: new Date('2026-04-01T00:02:00.000Z') }); // reaps the first
        await store.endCrawl({
            finishedAt: new Date('2026-04-01T00:03:00.000Z'),
            nodesDiscovered: 5,
            result: 'success',
        });

        const rows = await h.db.select().from(crawlRun).orderBy(crawlRun.startedAt);
        expect(rows).toHaveLength(2);
        expect(rows[0]?.result).toBe('interrupted');
        expect(rows[1]?.result).toBe('success');
        expect(rows[1]?.nodesDiscovered).toBe(5);
    });
});
