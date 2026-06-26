import { it, expect, beforeAll, afterAll, afterEach } from '@jest/globals';
import { eq } from 'drizzle-orm';
import { createPostgresStore, type ObserverStore } from '../src/index.ts';
import { describeDb, expectRejectsWithCode, startTestDb, truncateAll, type TestDb } from './support/pg.ts';
import { ledger, validation, validator } from '../src/schema/index.ts';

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
                ledgerIndex: 10,
                ledgerHash: 'H1',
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
                ledgerIndex: 10,
                ledgerHash: 'H1',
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
                ledgerIndex: 11,
                ledgerHash: 'H2',
                status: 'full',
                arrivalTime: new Date('2026-01-01T00:00:03.000Z'),
            },
            {
                validatorMasterKey: 'V1',
                ledgerIndex: 10,
                ledgerHash: 'H1',
                status: 'full',
                arrivalTime: new Date('2026-01-01T00:00:02.000Z'),
            },
        ]);

        const [row] = await h.db.select().from(validator).where(eq(validator.masterKey, 'V1'));
        expect(row.firstSeen.toISOString()).toBe('2026-01-01T00:00:02.000Z');
    });

    it('rolls back validator anchors when a validation cannot be written', async () => {
        await expectRejectsWithCode(
            store.writeValidationObservations([
                {
                    validatorMasterKey: 'V1',
                    ledgerIndex: 10,
                    ledgerHash: null as unknown as string,
                    status: 'full',
                    arrivalTime: new Date('2026-01-01T00:00:02.000Z'),
                },
            ]),
            '23502',
        );

        expect(await h.db.select().from(validator)).toHaveLength(0);
        expect(await h.db.select().from(validation)).toHaveLength(0);
    });
});
