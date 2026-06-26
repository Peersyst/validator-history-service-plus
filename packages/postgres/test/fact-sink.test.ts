import { it, expect, beforeAll, afterAll, afterEach } from '@jest/globals';
import { parseLedgerHash, parseLedgerIndex, type FactForTable } from '@vhs-plus/domain';
import { createFactSink, createPostgresStore, type ObserverStore } from '../src/index.ts';
import { describeDb, startTestDb, truncateAll, type TestDb } from './support/pg.ts';
import { collectorEvent, ledger, validation, validator } from '../src/schema/index.ts';

const observedAt = new Date('2026-06-26T00:00:00.000Z');
const canonicalLedgerHash = 'A'.repeat(64);

function ledgerIndex(value: number) {
    return parseLedgerIndex(value);
}

function ledgerHash(value: string) {
    return parseLedgerHash(value);
}

const ledgerFact = (): FactForTable<'ledger'> => ({
    table: 'ledger',
    shape: 'sample',
    observedAt,
    payload: {
        ledgerIndex: ledgerIndex(10),
        ledgerHash: ledgerHash(canonicalLedgerHash),
        closeTime: observedAt,
        txnCount: 3,
    },
});

const validationFact = (): FactForTable<'validation'> => ({
    table: 'validation',
    shape: 'sample',
    observedAt,
    payload: {
        validatorMasterKey: 'V1',
        ledgerIndex: ledgerIndex(10),
        ledgerHash: ledgerHash(canonicalLedgerHash),
        status: 'full',
        arrivalTime: observedAt,
    },
});

const collectorEventFact = (): FactForTable<'collector_event'> => ({
    table: 'collector_event',
    shape: 'sample',
    observedAt,
    payload: {
        observedAt,
        kind: 'writer_backpressure',
        subject: 'sample',
        reason: 'dropped 2 sample facts',
    },
});

describeDb('fact sink', () => {
    let h: TestDb;
    let store: ObserverStore;
    let sink: ReturnType<typeof createFactSink>;

    beforeAll(async () => {
        h = await startTestDb();
        store = createPostgresStore(h.connectionString);
        sink = createFactSink(store);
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

    it('routes ledger facts to the ledger write path', async () => {
        await sink({ table: 'ledger', facts: [ledgerFact()] });

        expect(await h.db.select().from(ledger)).toHaveLength(1);
    });

    it('routes validation facts, interning the validator anchor', async () => {
        await sink({ table: 'validation', facts: [validationFact()] });

        expect(await h.db.select().from(validator)).toHaveLength(1);
        expect(await h.db.select().from(validation)).toHaveLength(1);
    });

    it('routes collector_event facts (the writer backpressure path) to the event log', async () => {
        await sink({ table: 'collector_event', facts: [collectorEventFact()] });

        const rows = await h.db.select().from(collectorEvent);
        expect(rows).toHaveLength(1);
        expect(rows[0].kind).toBe('writer_backpressure');
        expect(rows[0].reason).toBe('dropped 2 sample facts');
    });
});
