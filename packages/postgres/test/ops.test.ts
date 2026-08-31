import { afterAll, afterEach, beforeAll, expect, it } from '@jest/globals';
import * as ops from '../src/repositories/ops.ts';
import { collectorEvent, observerStatus } from '../src/schema/index.ts';
import { describeDb, firstRow, startTestDb, truncateAll, type TestDb } from './support/pg.ts';

describeDb('ops', () => {
    let h: TestDb;

    beforeAll(async () => {
        h = await startTestDb();
    }, 120_000);

    afterEach(async () => {
        await truncateAll(h.db);
    });

    afterAll(async () => {
        await h?.stop();
    });

    it('insertObserverStatus appends a heartbeat sample', async () => {
        await ops.insertObserverStatus(h.db, [
            { observedAt: new Date('2026-04-01T00:00:00.000Z'), connectedNodes: 7, version: '1.0.0' },
        ]);
        const rows = await h.db.select().from(observerStatus);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).connectedNodes).toBe(7);
    });

    it('insertCollectorEvents appends diagnostic rows', async () => {
        await ops.insertCollectorEvents(h.db, [
            { observedAt: new Date(), kind: 'ws_reconnect', subject: 'validations', reason: 'timeout' },
        ]);
        const rows = await h.db.select().from(collectorEvent);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).kind).toBe('ws_reconnect');
    });

    it('recordCollectorEvents preserves canonical UNL result fields', async () => {
        const observedAt = new Date('2026-04-01T00:00:00.000Z');
        await ops.recordCollectorEvents(h.db, [
            {
                observedAt,
                kind: 'unl_probe_result',
                subject: 'https://publisher.example/',
                ledgerIndex: null,
                reason: 'success',
                count: 3,
            },
        ]);

        expect(await h.db.select().from(collectorEvent)).toEqual([
            expect.objectContaining({
                observedAt,
                kind: 'unl_probe_result',
                subject: 'https://publisher.example/',
                ledgerIndex: null,
                reason: 'success',
                count: 3,
            }),
        ]);
    });

    it('recordObserverStatusObservations appends heartbeat samples first-write-wins', async () => {
        const observedAt = new Date('2026-05-01T00:00:03.000Z');
        const sample = {
            observedAt,
            connectedNodes: 3,
            ledgerStreamLastMsg: observedAt,
            validationsStreamLastMsg: null,
            manifestsStreamLastMsg: null,
            version: '1.0.0',
        };
        await ops.recordObserverStatusObservations(h.db, [sample]);
        await ops.recordObserverStatusObservations(h.db, [{ ...sample, connectedNodes: 9 }]);

        const rows = await h.db.select().from(observerStatus);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).connectedNodes).toBe(3);
        expect(firstRow(rows).ledgerStreamLastMsg?.toISOString()).toBe('2026-05-01T00:00:03.000Z');
    });
});
