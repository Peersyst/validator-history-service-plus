import { afterAll, afterEach, beforeAll, expect, it } from '@jest/globals';
import type { LedgerIndex, NegativeUnlSnapshotObservation } from '@vhs-plus/domain';
import * as negativeUnlRepository from '../src/repositories/negative-unl.ts';
import * as validators from '../src/repositories/validators.ts';
import { collectorEvent, negativeUnl, validator } from '../src/schema/index.ts';
import { ledgerIndex, validatorKey } from './support/repository-fixtures.ts';
import { describeDb, expectRejectsWithCode, firstRow, startTestDb, truncateAll, type TestDb } from './support/pg.ts';

const validatorIdA = 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf';
const validatorIdB = 'nHBWa56Vr7csoFcCnEPzCCKVvnDQw3L28mATgHYQMGtbEfUjuYyB';

function negativeUnlSnapshot(over: Partial<NegativeUnlSnapshotObservation> = {}): NegativeUnlSnapshotObservation {
    return {
        ledgerIndex: ledgerIndex(200),
        ledgerCloseTime: new Date('2026-01-01T00:01:00.000Z'),
        observedAt: new Date('2026-01-01T00:01:01.000Z'),
        entries: [
            {
                validatorMasterKey: validatorKey(validatorIdA),
                firstLedgerSequence: ledgerIndex(100),
            },
        ],
        ...over,
    };
}

describeDb('NegativeUNL', () => {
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

    it('recordNegativeUnlSnapshot first sight opens intervals and anchors unseen validators', async () => {
        await negativeUnlRepository.recordNegativeUnlSnapshot(
            h.db,
            negativeUnlSnapshot({
                entries: [
                    { validatorMasterKey: validatorKey(validatorIdA), firstLedgerSequence: ledgerIndex(100) },
                    { validatorMasterKey: validatorKey(validatorIdB), firstLedgerSequence: ledgerIndex(120) },
                ],
            }),
        );

        expect(await h.db.select().from(validator)).toHaveLength(2);
        const rows = await h.db.select().from(negativeUnl).orderBy(negativeUnl.disabledFromIndex);
        expect(rows).toHaveLength(2);
        expect(rows.map((row) => row.disabledFromIndex)).toEqual([100, 120]);
        expect(rows.every((row) => row.disabledToIndex === null)).toBe(true);
    });

    it('recordNegativeUnlSnapshot is idempotent on same-snapshot replay', async () => {
        const snapshot = negativeUnlSnapshot();

        await negativeUnlRepository.recordNegativeUnlSnapshot(h.db, snapshot);
        await negativeUnlRepository.recordNegativeUnlSnapshot(h.db, snapshot);

        const rows = await h.db.select().from(negativeUnl);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).disabledToIndex).toBeNull();
        expect(await h.db.select().from(collectorEvent)).toHaveLength(0);
    });

    it('recordNegativeUnlSnapshot closes an absent validator at the polled ledger and chain close time', async () => {
        const closeTime = new Date('2026-01-01T00:02:00.000Z');
        await validators.insertValidatorIdentities(h.db, [{ masterKey: validatorIdA, firstSeen: new Date() }]);
        await negativeUnlRepository.openNegativeUnl(h.db, [
            { validatorMasterKey: validatorIdA, disabledFromIndex: 100 },
        ]);

        await negativeUnlRepository.recordNegativeUnlSnapshot(
            h.db,
            negativeUnlSnapshot({
                ledgerIndex: ledgerIndex(200),
                ledgerCloseTime: closeTime,
                entries: [],
            }),
        );

        const row = firstRow(await h.db.select().from(negativeUnl));
        expect(row.disabledToIndex).toBe(200);
        expect(row.disabledToTime?.toISOString()).toBe(closeTime.toISOString());
    });

    it('recordNegativeUnlSnapshot closes every open interval when the NegativeUNL entry is missing', async () => {
        await validators.insertValidatorIdentities(h.db, [
            { masterKey: validatorIdA, firstSeen: new Date() },
            { masterKey: validatorIdB, firstSeen: new Date() },
        ]);
        await negativeUnlRepository.openNegativeUnl(h.db, [
            { validatorMasterKey: validatorIdA, disabledFromIndex: 100 },
            { validatorMasterKey: validatorIdB, disabledFromIndex: 120 },
        ]);

        await negativeUnlRepository.recordNegativeUnlSnapshot(
            h.db,
            negativeUnlSnapshot({
                ledgerIndex: ledgerIndex(300),
                ledgerCloseTime: new Date('2026-01-01T00:03:00.000Z'),
                entries: [],
            }),
        );

        const rows = await h.db.select().from(negativeUnl).orderBy(negativeUnl.validatorMasterKey);
        expect(rows).toHaveLength(2);
        expect(rows.map((row) => row.disabledToIndex)).toEqual([300, 300]);
        expect(rows.every((row) => row.disabledToTime?.toISOString() === '2026-01-01T00:03:00.000Z')).toBe(true);
    });

    it('recordNegativeUnlSnapshot records stale absence before an open interval as a conflict', async () => {
        await validators.insertValidatorIdentities(h.db, [{ masterKey: validatorIdA, firstSeen: new Date() }]);
        await negativeUnlRepository.openNegativeUnl(h.db, [
            { validatorMasterKey: validatorIdA, disabledFromIndex: 200 },
        ]);

        await negativeUnlRepository.recordNegativeUnlSnapshot(
            h.db,
            negativeUnlSnapshot({
                ledgerIndex: ledgerIndex(100),
                entries: [],
            }),
        );

        const interval = firstRow(await h.db.select().from(negativeUnl));
        expect(interval.disabledFromIndex).toBe(200);
        expect(interval.disabledToIndex).toBeNull();
        const event = firstRow(await h.db.select().from(collectorEvent));
        expect(event.kind).toBe('identity_ingestion_rejected');
        expect(event.subject).toBe(validatorIdA);
        expect(event.reason).toBe('negative_unl_conflict');
    });

    it('recordNegativeUnlSnapshot leaves all intervals untouched when the snapshot is stale', async () => {
        await validators.insertValidatorIdentities(h.db, [
            { masterKey: validatorIdA, firstSeen: new Date() },
            { masterKey: validatorIdB, firstSeen: new Date() },
        ]);
        await negativeUnlRepository.openNegativeUnl(h.db, [
            { validatorMasterKey: validatorIdA, disabledFromIndex: 100 },
            { validatorMasterKey: validatorIdB, disabledFromIndex: 300 },
        ]);

        await negativeUnlRepository.recordNegativeUnlSnapshot(
            h.db,
            negativeUnlSnapshot({
                ledgerIndex: ledgerIndex(250),
                entries: [{ validatorMasterKey: validatorKey(validatorIdA), firstLedgerSequence: ledgerIndex(100) }],
            }),
        );

        const intervals = await h.db.select().from(negativeUnl).orderBy(negativeUnl.disabledFromIndex);
        expect(intervals).toHaveLength(2);
        expect(intervals.map((row) => [row.validatorMasterKey, row.disabledFromIndex, row.disabledToIndex])).toEqual([
            [validatorIdA, 100, null],
            [validatorIdB, 300, null],
        ]);
        const event = firstRow(await h.db.select().from(collectorEvent));
        expect(event.subject).toBe(validatorIdB);
        expect(event.reason).toBe('negative_unl_conflict');
    });

    it('recordNegativeUnlSnapshot closes and reopens a gap re-entry for the same validator', async () => {
        await validators.insertValidatorIdentities(h.db, [{ masterKey: validatorIdA, firstSeen: new Date() }]);
        await negativeUnlRepository.openNegativeUnl(h.db, [
            { validatorMasterKey: validatorIdA, disabledFromIndex: 100 },
        ]);

        await negativeUnlRepository.recordNegativeUnlSnapshot(
            h.db,
            negativeUnlSnapshot({
                ledgerIndex: ledgerIndex(250),
                entries: [{ validatorMasterKey: validatorKey(validatorIdA), firstLedgerSequence: ledgerIndex(200) }],
            }),
        );

        const rows = await h.db.select().from(negativeUnl).orderBy(negativeUnl.disabledFromIndex);
        expect(rows).toHaveLength(2);
        expect(rows[0]).toMatchObject({ disabledFromIndex: 100, disabledToIndex: 200, disabledToTime: null });
        expect(rows[1]).toMatchObject({ disabledFromIndex: 200, disabledToIndex: null });
        expect(rows.filter((row) => row.disabledToIndex === null)).toHaveLength(1);
        expect(rows.every((row) => row.disabledToIndex === null || row.disabledToIndex >= row.disabledFromIndex)).toBe(
            true,
        );
    });

    it('recordNegativeUnlSnapshot records a conflict and leaves the interval untouched', async () => {
        await validators.insertValidatorIdentities(h.db, [{ masterKey: validatorIdA, firstSeen: new Date() }]);
        await negativeUnlRepository.openNegativeUnl(h.db, [
            { validatorMasterKey: validatorIdA, disabledFromIndex: 200 },
        ]);

        await negativeUnlRepository.recordNegativeUnlSnapshot(
            h.db,
            negativeUnlSnapshot({
                observedAt: new Date('2026-01-01T00:04:00.000Z'),
                entries: [{ validatorMasterKey: validatorKey(validatorIdA), firstLedgerSequence: ledgerIndex(100) }],
            }),
        );

        const interval = firstRow(await h.db.select().from(negativeUnl));
        expect(interval.disabledFromIndex).toBe(200);
        expect(interval.disabledToIndex).toBeNull();
        const event = firstRow(await h.db.select().from(collectorEvent));
        expect(event.kind).toBe('identity_ingestion_rejected');
        expect(event.subject).toBe(validatorIdA);
        expect(event.reason).toBe('negative_unl_conflict');
    });

    it('recordNegativeUnlSnapshot rolls back anchors, intervals, and events when a late open fails', async () => {
        const overflowingLedgerIndex = Number('10000000000000000000') as LedgerIndex;

        await expectRejectsWithCode(
            negativeUnlRepository.recordNegativeUnlSnapshot(
                h.db,
                negativeUnlSnapshot({
                    entries: [
                        {
                            validatorMasterKey: validatorKey(validatorIdB),
                            firstLedgerSequence: overflowingLedgerIndex,
                        },
                    ],
                }),
            ),
            '22003',
        );

        expect(await h.db.select().from(validator)).toHaveLength(0);
        expect(await h.db.select().from(negativeUnl)).toHaveLength(0);
        expect(await h.db.select().from(collectorEvent)).toHaveLength(0);
    });

    it('closeNegativeUnl closes the validator open interval', async () => {
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
        await negativeUnlRepository.openNegativeUnl(h.db, [{ validatorMasterKey: 'V1', disabledFromIndex: 100 }]);
        await negativeUnlRepository.closeNegativeUnl(h.db, {
            validatorMasterKey: 'V1',
            disabledToIndex: 200,
            disabledToTime: new Date(),
        });
        const rows = await h.db.select().from(negativeUnl);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).disabledToIndex).toBe(200);
    });

    it('closeNegativeUnl accepts a null disabled_to_time for gap re-entry closes', async () => {
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
        await negativeUnlRepository.openNegativeUnl(h.db, [{ validatorMasterKey: 'V1', disabledFromIndex: 100 }]);

        await negativeUnlRepository.closeNegativeUnl(h.db, {
            validatorMasterKey: 'V1',
            disabledToIndex: 200,
            disabledToTime: null,
        });

        const row = firstRow(await h.db.select().from(negativeUnl));
        expect(row.disabledToIndex).toBe(200);
        expect(row.disabledToTime).toBeNull();
    });

    it('openNegativeUnl is idempotent on exact replay but rejects a second open interval', async () => {
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
        const open = { validatorMasterKey: 'V1', disabledFromIndex: 100 };
        await negativeUnlRepository.openNegativeUnl(h.db, [open]);
        await negativeUnlRepository.openNegativeUnl(h.db, [open]); // exact replay -> no-op
        expect(await h.db.select().from(negativeUnl)).toHaveLength(1);
        await expectRejectsWithCode(
            negativeUnlRepository.openNegativeUnl(h.db, [{ validatorMasterKey: 'V1', disabledFromIndex: 200 }]),
            '23505', // unique_violation (negative_unl_one_open)
        );
    });

    it('closeNegativeUnl touches only the open interval when a closed one already exists', async () => {
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
        await negativeUnlRepository.openNegativeUnl(h.db, [{ validatorMasterKey: 'V1', disabledFromIndex: 100 }]);
        await negativeUnlRepository.closeNegativeUnl(h.db, {
            validatorMasterKey: 'V1',
            disabledToIndex: 200,
            disabledToTime: new Date(),
        });
        await negativeUnlRepository.openNegativeUnl(h.db, [{ validatorMasterKey: 'V1', disabledFromIndex: 300 }]);
        await negativeUnlRepository.closeNegativeUnl(h.db, {
            validatorMasterKey: 'V1',
            disabledToIndex: 400,
            disabledToTime: new Date(),
        });
        const rows = await h.db.select().from(negativeUnl).orderBy(negativeUnl.disabledFromIndex);
        expect(rows.map((r) => [r.disabledFromIndex, r.disabledToIndex])).toEqual([
            [100, 200],
            [300, 400],
        ]);
    });

    it('closeNegativeUnl rejects a backwards close (disabled_to < disabled_from)', async () => {
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
        await negativeUnlRepository.openNegativeUnl(h.db, [{ validatorMasterKey: 'V1', disabledFromIndex: 300 }]);
        await expectRejectsWithCode(
            negativeUnlRepository.closeNegativeUnl(h.db, {
                validatorMasterKey: 'V1',
                disabledToIndex: 200,
                disabledToTime: new Date(),
            }),
            '23514', // check_violation (negative_unl_interval_order)
        );
    });

    it('closeNegativeUnl rejects a close when no interval is open', async () => {
        await validators.insertValidatorIdentities(h.db, [{ masterKey: 'V1', firstSeen: new Date() }]);
        await expect(
            negativeUnlRepository.closeNegativeUnl(h.db, {
                validatorMasterKey: 'V1',
                disabledToIndex: 200,
                disabledToTime: null,
            }),
        ).rejects.toThrow('No open NegativeUNL interval for validator V1');
    });
});
