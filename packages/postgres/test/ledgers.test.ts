import { afterAll, afterEach, beforeAll, expect, it } from '@jest/globals';
import * as ledgers from '../src/repositories/ledgers.ts';
import { ledger, ledgerBranch, ledgerFork } from '../src/schema/index.ts';
import { ledgerHash, ledgerIndex } from './support/repository-fixtures.ts';
import { describeDb, expectRejectsWithCode, firstRow, startTestDb, truncateAll, type TestDb } from './support/pg.ts';

describeDb('ledgers', () => {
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

    it('recordCorroboratedLedgerBranches keeps metadata immutable and merges the earliest corroboration', async () => {
        const branch = {
            ledgerIndex: ledgerIndex(5),
            closeTime: new Date('2026-01-01T00:00:01.000Z'),
            ledgerHash: ledgerHash('A'.repeat(64)),
            txnCount: 3,
            firstCorroboratedAt: new Date('2026-01-01T00:00:04.000Z'),
        };
        await ledgers.recordCorroboratedLedgerBranches(h.db, [branch]);
        await ledgers.recordCorroboratedLedgerBranches(h.db, [
            {
                ...branch,
                txnCount: 99,
                firstCorroboratedAt: new Date('2026-01-01T00:00:02.000Z'),
            },
        ]);

        const persisted = firstRow(await h.db.select().from(ledgerBranch));
        expect(persisted.txnCount).toBe(3);
        expect(persisted.firstCorroboratedAt.toISOString()).toBe('2026-01-01T00:00:02.000Z');
        expect(await h.db.select().from(ledger)).toEqual([
            expect.objectContaining({
                ledgerIndex: 5,
                ledgerHash: 'A'.repeat(64),
                txnCount: 3,
                branchCount: 1,
                forkDetected: false,
            }),
        ]);
        expect(await h.db.select().from(ledgerFork)).toHaveLength(0);
    });

    it('deduplicates one branch in-batch while retaining its earliest corroboration', async () => {
        const branch = {
            ledgerIndex: ledgerIndex(5),
            closeTime: new Date('2026-01-01T00:00:01.000Z'),
            ledgerHash: ledgerHash('A'.repeat(64)),
            txnCount: 3,
            firstCorroboratedAt: new Date('2026-01-01T00:00:04.000Z'),
        };

        await ledgers.recordCorroboratedLedgerBranches(h.db, [
            branch,
            {
                ...branch,
                txnCount: 99,
                firstCorroboratedAt: new Date('2026-01-01T00:00:02.000Z'),
            },
        ]);

        expect(await h.db.select().from(ledgerBranch)).toEqual([
            expect.objectContaining({
                txnCount: 3,
                firstCorroboratedAt: new Date('2026-01-01T00:00:02.000Z'),
            }),
        ]);
    });

    it('derives the same unresolved fork summary in both branch input orders', async () => {
        for (const [numericIndex, reverse] of [
            [5, false],
            [6, true],
        ] as const) {
            const branches = [
                {
                    ledgerIndex: ledgerIndex(numericIndex),
                    closeTime: new Date('2026-01-01T00:00:01.000Z'),
                    ledgerHash: ledgerHash('A'.repeat(64)),
                    txnCount: 3,
                    firstCorroboratedAt: new Date('2026-01-01T00:00:03.000Z'),
                },
                {
                    ledgerIndex: ledgerIndex(numericIndex),
                    closeTime: new Date('2026-01-01T00:00:02.000Z'),
                    ledgerHash: ledgerHash('B'.repeat(64)),
                    txnCount: 4,
                    firstCorroboratedAt: new Date('2026-01-01T00:00:04.000Z'),
                },
            ];
            await ledgers.recordCorroboratedLedgerBranches(h.db, reverse ? branches.reverse() : branches);
        }

        const summaries = await h.db.select().from(ledger).orderBy(ledger.ledgerIndex);
        expect(summaries).toEqual([
            {
                ledgerIndex: 5,
                closeTime: null,
                ledgerHash: null,
                txnCount: null,
                firstCorroboratedAt: null,
                branchCount: 2,
                forkDetected: true,
            },
            {
                ledgerIndex: 6,
                closeTime: null,
                ledgerHash: null,
                txnCount: null,
                firstCorroboratedAt: null,
                branchCount: 2,
                forkDetected: true,
            },
        ]);
        expect(
            (await h.db.select().from(ledgerFork).orderBy(ledgerFork.ledgerIndex, ledgerFork.ledgerHash)).map((row) => [
                row.ledgerIndex,
                row.ledgerHash,
                row.branchCount,
            ]),
        ).toEqual([
            [5, 'A'.repeat(64), 2],
            [5, 'B'.repeat(64), 2],
            [6, 'A'.repeat(64), 2],
            [6, 'B'.repeat(64), 2],
        ]);
    });

    it('retains concurrent branches without selecting a winner', async () => {
        const branchA = {
            ledgerIndex: ledgerIndex(5),
            closeTime: new Date('2026-01-01T00:00:01.000Z'),
            ledgerHash: ledgerHash('A'.repeat(64)),
            txnCount: 3,
            firstCorroboratedAt: new Date('2026-01-01T00:00:03.000Z'),
        };
        const branchB = {
            ledgerIndex: ledgerIndex(5),
            closeTime: new Date('2026-01-01T00:00:02.000Z'),
            ledgerHash: ledgerHash('B'.repeat(64)),
            txnCount: 4,
            firstCorroboratedAt: new Date('2026-01-01T00:00:04.000Z'),
        };

        await Promise.all([
            ledgers.recordCorroboratedLedgerBranches(h.db, [branchA]),
            ledgers.recordCorroboratedLedgerBranches(h.db, [branchB]),
        ]);

        expect(await h.db.select().from(ledgerBranch)).toHaveLength(2);
        expect(await h.db.select().from(ledger)).toEqual([
            expect.objectContaining({
                ledgerIndex: 5,
                ledgerHash: null,
                branchCount: 2,
                forkDetected: true,
            }),
        ]);
    });

    it('converges concurrent exact replays to the earliest corroboration', async () => {
        const branch = {
            ledgerIndex: ledgerIndex(5),
            closeTime: new Date('2026-01-01T00:00:01.000Z'),
            ledgerHash: ledgerHash('A'.repeat(64)),
            txnCount: 3,
            firstCorroboratedAt: new Date('2026-01-01T00:00:04.000Z'),
        };

        await Promise.all([
            ledgers.recordCorroboratedLedgerBranches(h.db, [branch]),
            ledgers.recordCorroboratedLedgerBranches(h.db, [
                { ...branch, firstCorroboratedAt: new Date('2026-01-01T00:00:02.000Z') },
            ]),
        ]);

        expect(await h.db.select().from(ledgerBranch)).toEqual([
            expect.objectContaining({ firstCorroboratedAt: new Date('2026-01-01T00:00:02.000Z') }),
        ]);
    });

    it('rolls back every branch when one row in the insert is invalid', async () => {
        const valid = {
            ledgerIndex: ledgerIndex(5),
            closeTime: new Date('2026-01-01T00:00:01.000Z'),
            ledgerHash: ledgerHash('A'.repeat(64)),
            txnCount: 3,
            firstCorroboratedAt: new Date('2026-01-01T00:00:03.000Z'),
        };
        const invalid = {
            ledgerIndex: ledgerIndex(5),
            closeTime: new Date('2026-01-01T00:00:02.000Z'),
            ledgerHash: ledgerHash('B'.repeat(64)),
            txnCount: -1,
            firstCorroboratedAt: new Date('2026-01-01T00:00:04.000Z'),
        };

        await expectRejectsWithCode(ledgers.recordCorroboratedLedgerBranches(h.db, [valid, invalid]), '23514');

        expect(await h.db.select().from(ledgerBranch)).toHaveLength(0);
        expect(await h.db.select().from(ledger)).toHaveLength(0);
    });
});
