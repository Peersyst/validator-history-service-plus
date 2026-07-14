import { afterAll, afterEach, beforeAll, expect, it } from '@jest/globals';
import type { AmendmentFeatureObservation, AmendmentFeatureSnapshotObservation } from '@vhs-plus/domain';
import { eq, sql } from 'drizzle-orm';
import * as amendments from '../src/repositories/amendments.ts';
import {
    amendment,
    amendmentStatus,
    amendmentVote,
    amendmentVoteEntry,
    collectorEvent,
    validator,
} from '../src/schema/index.ts';
import { amendmentId, ledgerIndex, validatorKey } from './support/repository-fixtures.ts';
import { describeDb, expectRejectsWithCode, firstRow, startTestDb, truncateAll, type TestDb } from './support/pg.ts';

const amendmentIdA = 'A'.repeat(64);
const validatorIdA = 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf';

function amendmentHex(value: number): string {
    return value.toString(16).toUpperCase().padStart(64, '0');
}

function amendmentFeature(
    id: string,
    over: Partial<Omit<AmendmentFeatureObservation, 'amendmentId'>> = {},
): AmendmentFeatureObservation {
    return {
        amendmentId: amendmentId(id),
        name: `Feature ${id.slice(-4)}`,
        enabled: false,
        ...over,
    };
}

function featureSnapshot(
    amendments: readonly AmendmentFeatureObservation[],
    observedAt = new Date('2026-02-01T00:00:00.000Z'),
): AmendmentFeatureSnapshotObservation {
    return { observedAt, amendments };
}

describeDb('amendments', () => {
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

    it('insertAmendmentIds does not clobber existing metadata', async () => {
        await amendments.upsertAmendments(h.db, [{ amendmentId: amendmentIdA, name: 'Foo' }]);
        await amendments.insertAmendmentIds(h.db, [amendmentIdA]);
        const rows = await h.db.select().from(amendment).where(eq(amendment.amendmentId, amendmentIdA));
        expect(firstRow(rows).name).toBe('Foo');
    });

    it('upsertAmendments updates non-null name on conflict', async () => {
        await amendments.upsertAmendments(h.db, [{ amendmentId: amendmentIdA, name: 'Old' }]);
        await amendments.upsertAmendments(h.db, [{ amendmentId: amendmentIdA, name: null }]);
        const rows = await h.db.select().from(amendment).where(eq(amendment.amendmentId, amendmentIdA));
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).name).toBe('Old');
    });

    it('upsertAmendments merges in-batch duplicate keys before writing', async () => {
        await amendments.upsertAmendments(h.db, [
            { amendmentId: amendmentIdA, name: null },
            { amendmentId: amendmentIdA, name: 'Feature' },
        ]);
        const rows = await h.db.select().from(amendment).where(eq(amendment.amendmentId, amendmentIdA));
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).name).toBe('Feature');
    });

    it('recordAmendmentVoteObservations chunks a large vote set into entry inserts and replays idempotently', async () => {
        const amendmentIds = Array.from({ length: 65_536 }, (_, index) => amendmentId(amendmentHex(index + 1)));
        const set = {
            validatorMasterKey: validatorKey(validatorIdA),
            flagLedgerIndex: ledgerIndex(256),
            changedAt: new Date('2026-01-01T00:00:00.000Z'),
            amendmentIds,
        };

        await amendments.recordAmendmentVoteObservations(h.db, [set]);
        await amendments.recordAmendmentVoteObservations(h.db, [set]);

        const amendmentCount = await h.db.execute(sql`select count(*)::int as count from amendment`);
        const headerCount = await h.db.execute(sql`select count(*)::int as count from amendment_vote`);
        const entryCount = await h.db.execute(sql`select count(*)::int as count from amendment_vote_entry`);
        // One complete vote set header, one interned amendment and one yes entry per id, unchanged on
        // replay: the 65,536 entries exceed the bind-parameter cap and must land across chunks.
        expect(amendmentCount.rows).toEqual([{ count: 65_536 }]);
        expect(headerCount.rows).toEqual([{ count: 1 }]);
        expect(entryCount.rows).toEqual([{ count: 65_536 }]);
        expect(await h.db.select().from(collectorEvent)).toHaveLength(0);
    }, 120_000);

    it('recordAmendmentVoteObservations rolls back the header and its entries when a later chunk fails', async () => {
        const validIds = Array.from({ length: 65_535 }, (_, index) => amendmentId(amendmentHex(index + 1)));
        const invalidId = 'z'.repeat(64) as unknown as ReturnType<typeof amendmentId>;

        await expectRejectsWithCode(
            amendments.recordAmendmentVoteObservations(h.db, [
                {
                    validatorMasterKey: validatorKey(validatorIdA),
                    flagLedgerIndex: ledgerIndex(256),
                    changedAt: new Date('2026-01-01T00:00:00.000Z'),
                    amendmentIds: [...validIds, invalidId],
                },
            ]),
            '23514',
        );

        expect(await h.db.select().from(validator)).toHaveLength(0);
        expect(await h.db.select().from(amendment)).toHaveLength(0);
        expect(await h.db.select().from(amendmentVote)).toHaveLength(0);
        expect(await h.db.select().from(amendmentVoteEntry)).toHaveLength(0);
    }, 120_000);

    it('recordAmendmentVoteObservations records one vote set conflict for a later contradictory set', async () => {
        const amendmentIds = Array.from({ length: 11_000 }, (_, index) => amendmentId(amendmentHex(index + 1)));
        const validatorMasterKey = validatorKey(validatorIdA);
        const flagLedgerIndex = ledgerIndex(256);

        await amendments.recordAmendmentVoteObservations(h.db, [
            {
                validatorMasterKey,
                flagLedgerIndex,
                changedAt: new Date('2026-01-01T00:00:00.000Z'),
                amendmentIds,
            },
        ]);
        await amendments.recordAmendmentVoteObservations(h.db, [
            {
                validatorMasterKey,
                flagLedgerIndex,
                changedAt: new Date('2026-01-01T00:00:01.000Z'),
                amendmentIds: [],
            },
        ]);

        const headerCount = await h.db.execute(sql`select count(*)::int as count from amendment_vote`);
        const entryCount = await h.db.execute(sql`select count(*)::int as count from amendment_vote_entry`);
        const conflictCount = await h.db.execute(sql`
                select count(*)::int as count
                from collector_event
                where reason = 'amendment_vote_conflict'
            `);
        // The contradictory empty set at the same flag is one vote-set conflict, not one per
        // amendment. First evidence wins, so the original 11,000 yes entries stay.
        expect(headerCount.rows).toEqual([{ count: 1 }]);
        expect(entryCount.rows).toEqual([{ count: 11_000 }]);
        expect(conflictCount.rows).toEqual([{ count: 1 }]);
    }, 120_000);

    it('recordAmendmentVoteObservations is idempotent on exact set replay', async () => {
        const set = {
            validatorMasterKey: validatorKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf'),
            flagLedgerIndex: ledgerIndex(256),
            changedAt: new Date('2026-01-01T00:00:00.000Z'),
            amendmentIds: [amendmentId(amendmentIdA)],
        };
        await amendments.recordAmendmentVoteObservations(h.db, [set]);
        await amendments.recordAmendmentVoteObservations(h.db, [set]);
        expect(await h.db.select().from(amendmentVote)).toHaveLength(1);
        expect(await h.db.select().from(amendmentVoteEntry)).toHaveLength(1);
        expect(await h.db.select().from(collectorEvent)).toHaveLength(0);
    });

    it('recordAmendmentVoteObservations keeps both vote sets when one changedAt spans two flag ledgers', async () => {
        const key = validatorKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf');
        const changedAt = new Date('2026-01-01T00:00:00.000Z');
        // A yes vote set at flag 256 then an empty vote set at flag 512 both carry the same changedAt.
        // The flag ledger is the header identity now, so both headers survive instead of colliding.
        await amendments.recordAmendmentVoteObservations(h.db, [
            {
                validatorMasterKey: key,
                flagLedgerIndex: ledgerIndex(256),
                changedAt,
                amendmentIds: [amendmentId(amendmentIdA)],
            },
            {
                validatorMasterKey: key,
                flagLedgerIndex: ledgerIndex(512),
                changedAt,
                amendmentIds: [],
            },
        ]);
        const headers = await h.db.select().from(amendmentVote).orderBy(amendmentVote.flagLedgerIndex);
        expect(headers.map((r) => r.flagLedgerIndex)).toEqual([256, 512]);
        const entries = await h.db.select().from(amendmentVoteEntry);
        expect(entries.map((r) => [r.flagLedgerIndex, r.amendmentId])).toEqual([[256, amendmentIdA]]);
        expect(await h.db.select().from(collectorEvent)).toHaveLength(0);
    });

    it('recordAmendmentVoteObservations rolls back the validator anchor when the amendment write fails', async () => {
        // A non-upper-hex amendment id violates the amendment_id_upper_hex check (23514) at the
        // amendment-id insert, which runs after the validator anchor insert in the same
        // transaction. The anchor must roll back with it, leaving no partial state.
        const badAmendmentId = 'z'.repeat(64) as unknown as ReturnType<typeof amendmentId>;
        await expectRejectsWithCode(
            amendments.recordAmendmentVoteObservations(h.db, [
                {
                    validatorMasterKey: validatorKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf'),
                    flagLedgerIndex: ledgerIndex(256),
                    changedAt: new Date('2026-01-01T00:00:00.000Z'),
                    amendmentIds: [badAmendmentId],
                },
            ]),
            '23514',
        );

        expect(await h.db.select().from(validator)).toHaveLength(0);
        expect(await h.db.select().from(amendment)).toHaveLength(0);
        expect(await h.db.select().from(amendmentVote)).toHaveLength(0);
        expect(await h.db.select().from(amendmentVoteEntry)).toHaveLength(0);
    });

    it('recordAmendmentVoteObservations records a same-flag vote set conflict, first evidence wins', async () => {
        await amendments.recordAmendmentVoteObservations(h.db, [
            {
                validatorMasterKey: validatorKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf'),
                flagLedgerIndex: ledgerIndex(256),
                changedAt: new Date('2026-01-01T00:00:00.000Z'),
                amendmentIds: [amendmentId(amendmentIdA)],
            },
        ]);

        await amendments.recordAmendmentVoteObservations(h.db, [
            {
                validatorMasterKey: validatorKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf'),
                flagLedgerIndex: ledgerIndex(256),
                changedAt: new Date('2026-01-01T00:00:01.000Z'),
                amendmentIds: [],
            },
        ]);
        // First evidence wins: the original yes vote set stays and the contradictory empty set is only
        // a conflict event, never a rewrite of the header or its entry.
        expect(await h.db.select().from(amendmentVote)).toHaveLength(1);
        const entries = await h.db.select().from(amendmentVoteEntry);
        expect(entries.map((r) => r.amendmentId)).toEqual([amendmentIdA]);
        const events = await h.db.select().from(collectorEvent);
        expect(events).toHaveLength(1);
        expect(firstRow(events).reason).toBe('amendment_vote_conflict');
    });

    it('recordAmendmentVoteObservations records an in-batch same-flag vote set conflict', async () => {
        await amendments.recordAmendmentVoteObservations(h.db, [
            {
                validatorMasterKey: validatorKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf'),
                flagLedgerIndex: ledgerIndex(256),
                changedAt: new Date('2026-01-01T00:00:00.000Z'),
                amendmentIds: [amendmentId(amendmentIdA)],
            },
            {
                validatorMasterKey: validatorKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf'),
                flagLedgerIndex: ledgerIndex(256),
                changedAt: new Date('2026-01-01T00:00:01.000Z'),
                amendmentIds: [],
            },
        ]);
        expect(await h.db.select().from(amendmentVote)).toHaveLength(1);
        const entries = await h.db.select().from(amendmentVoteEntry);
        expect(entries.map((r) => r.amendmentId)).toEqual([amendmentIdA]);
        const events = await h.db.select().from(collectorEvent);
        expect(events).toHaveLength(1);
        expect(firstRow(events).reason).toBe('amendment_vote_conflict');
    });

    it('recordAmendmentVoteObservations records yes, observed no, yes as three complete vote sets', async () => {
        const base = {
            validatorMasterKey: validatorKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf'),
            amendmentIds: [amendmentId(amendmentIdA)],
        };
        await amendments.recordAmendmentVoteObservations(h.db, [
            { ...base, flagLedgerIndex: ledgerIndex(256), changedAt: new Date('2026-01-01T00:00:00.000Z') },
            {
                validatorMasterKey: validatorKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf'),
                flagLedgerIndex: ledgerIndex(512),
                changedAt: new Date('2026-01-02T00:00:00.000Z'),
                amendmentIds: [],
            },
            { ...base, flagLedgerIndex: ledgerIndex(768), changedAt: new Date('2026-01-03T00:00:00.000Z') },
        ]);
        // Three headers: the middle empty vote set is a durable header with zero entries. Yes entries
        // exist only at flags 256 and 768.
        const headers = await h.db.select().from(amendmentVote).orderBy(amendmentVote.flagLedgerIndex);
        expect(headers.map((r) => r.flagLedgerIndex)).toEqual([256, 512, 768]);
        const entries = await h.db.select().from(amendmentVoteEntry).orderBy(amendmentVoteEntry.flagLedgerIndex);
        expect(entries.map((r) => [r.flagLedgerIndex, r.amendmentId])).toEqual([
            [256, amendmentIdA],
            [768, amendmentIdA],
        ]);
    });

    it('recordAmendmentVoteObservations persists a later empty header when a validator stops voting', async () => {
        const key = validatorKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf');
        // The prior yes lands in its own batch, so the empty vote set must be derived from the
        // persisted latest vote set, not in-batch memory. This is the "validator stopped voting" path:
        // rippled omits Amendments, the converter emits an empty set, and a new empty header lands.
        await amendments.recordAmendmentVoteObservations(h.db, [
            {
                validatorMasterKey: key,
                flagLedgerIndex: ledgerIndex(256),
                changedAt: new Date('2026-01-01T00:00:00.000Z'),
                amendmentIds: [amendmentId(amendmentIdA)],
            },
        ]);
        await amendments.recordAmendmentVoteObservations(h.db, [
            {
                validatorMasterKey: key,
                flagLedgerIndex: ledgerIndex(512),
                changedAt: new Date('2026-01-02T00:00:00.000Z'),
                amendmentIds: [],
            },
        ]);
        const headers = await h.db.select().from(amendmentVote).orderBy(amendmentVote.flagLedgerIndex);
        expect(headers.map((r) => r.flagLedgerIndex)).toEqual([256, 512]);
        const entries = await h.db.select().from(amendmentVoteEntry);
        // The later empty vote set has zero entries. The earlier yes entry is untouched.
        expect(entries.map((r) => [r.flagLedgerIndex, r.amendmentId])).toEqual([[256, amendmentIdA]]);
    });

    it('recordAmendmentVoteObservations suppresses an unchanged vote set across flag ledgers', async () => {
        const base = {
            validatorMasterKey: validatorKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf'),
            amendmentIds: [amendmentId(amendmentIdA)],
        };
        await amendments.recordAmendmentVoteObservations(h.db, [
            { ...base, flagLedgerIndex: ledgerIndex(256), changedAt: new Date('2026-01-01T00:00:00.000Z') },
        ]);
        await amendments.recordAmendmentVoteObservations(h.db, [
            { ...base, flagLedgerIndex: ledgerIndex(512), changedAt: new Date('2026-01-02T00:00:00.000Z') },
        ]);
        const headers = await h.db.select().from(amendmentVote);
        expect(headers).toHaveLength(1);
        expect(firstRow(headers).flagLedgerIndex).toBe(256);
        expect(await h.db.select().from(amendmentVoteEntry)).toHaveLength(1);
    });

    it('recordAmendmentVoteObservations ignores stale sets behind the latest evidence', async () => {
        const base = {
            validatorMasterKey: validatorKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf'),
            amendmentIds: [amendmentId(amendmentIdA)],
        };
        await amendments.recordAmendmentVoteObservations(h.db, [
            { ...base, flagLedgerIndex: ledgerIndex(512), changedAt: new Date('2026-01-02T00:00:00.000Z') },
        ]);
        await amendments.recordAmendmentVoteObservations(h.db, [
            {
                validatorMasterKey: validatorKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf'),
                flagLedgerIndex: ledgerIndex(256),
                changedAt: new Date('2026-01-01T00:00:00.000Z'),
                amendmentIds: [],
            },
        ]);
        const headers = await h.db.select().from(amendmentVote);
        expect(headers).toHaveLength(1);
        expect(firstRow(headers).flagLedgerIndex).toBe(512);
        const entries = await h.db.select().from(amendmentVoteEntry);
        expect(entries.map((r) => [r.flagLedgerIndex, r.amendmentId])).toEqual([[512, amendmentIdA]]);
    });

    it('appendAmendmentStatus records enabled as changelog rows', async () => {
        await amendments.insertAmendmentIds(h.db, [amendmentIdA]);
        await amendments.appendAmendmentStatus(h.db, [
            {
                amendmentId: amendmentIdA,
                changedAt: new Date('2026-01-01T00:00:00.000Z'),
                enabled: false,
            },
            {
                amendmentId: amendmentIdA,
                changedAt: new Date('2026-01-02T00:00:00.000Z'),
                enabled: true,
            },
        ]);
        const rows = await h.db.select().from(amendmentStatus).orderBy(amendmentStatus.changedAt);
        expect(rows.map((row) => row.enabled)).toEqual([false, true]);
    });

    it('recordFeatureSnapshot interns all ids and appends one baseline status row per amendment', async () => {
        const observedAt = new Date('2026-02-01T00:00:00.000Z');
        const features = Array.from({ length: 36 }, (_, index) =>
            amendmentFeature(amendmentHex(index + 1), {
                name: index % 3 === 0 ? null : `Feature ${index + 1}`,
                enabled: index % 5 === 0,
            }),
        );

        await amendments.recordFeatureSnapshot(h.db, featureSnapshot(features, observedAt));

        expect(await h.db.select().from(amendment)).toHaveLength(36);
        const rows = await h.db.select().from(amendmentStatus).orderBy(amendmentStatus.amendmentId);
        expect(rows).toHaveLength(36);
        expect(rows.every((row) => row.changedAt.toISOString() === observedAt.toISOString())).toBe(true);
        expect(rows.map((row) => row.enabled)).toEqual(features.map((entry) => entry.enabled));
    });

    it('recordFeatureSnapshot appends zero rows for an unchanged second refresh', async () => {
        const features = [
            amendmentFeature(amendmentIdA, { enabled: false }),
            amendmentFeature(amendmentHex(2), { enabled: true }),
        ];

        await amendments.recordFeatureSnapshot(h.db, featureSnapshot(features, new Date('2026-02-01T00:00:00.000Z')));
        await amendments.recordFeatureSnapshot(h.db, featureSnapshot(features, new Date('2026-02-01T00:05:00.000Z')));

        expect(await h.db.select().from(amendmentStatus)).toHaveLength(2);
    });

    it('recordFeatureSnapshot appends exactly one row for an enabled flip', async () => {
        const idB = amendmentHex(2);
        await amendments.recordFeatureSnapshot(
            h.db,
            featureSnapshot(
                [amendmentFeature(amendmentIdA, { enabled: false }), amendmentFeature(idB, { enabled: false })],
                new Date('2026-02-01T00:00:00.000Z'),
            ),
        );

        await amendments.recordFeatureSnapshot(
            h.db,
            featureSnapshot(
                [amendmentFeature(amendmentIdA, { enabled: true }), amendmentFeature(idB, { enabled: false })],
                new Date('2026-02-01T00:05:00.000Z'),
            ),
        );

        const rows = await h.db.select().from(amendmentStatus).orderBy(amendmentStatus.amendmentId);
        expect(rows).toHaveLength(3);
        expect(rows.filter((row) => row.amendmentId === amendmentIdA).map((row) => row.enabled)).toEqual([false, true]);
        expect(rows.filter((row) => row.amendmentId === idB)).toHaveLength(1);
    });

    it('recordFeatureSnapshot does not let a null-name reply clobber an existing amendment name', async () => {
        await amendments.recordFeatureSnapshot(
            h.db,
            featureSnapshot([amendmentFeature(amendmentIdA, { name: 'Known Feature' })]),
        );
        await amendments.recordFeatureSnapshot(
            h.db,
            featureSnapshot(
                [amendmentFeature(amendmentIdA, { name: null, enabled: true })],
                new Date('2026-02-01T00:05:00.000Z'),
            ),
        );

        const row = firstRow(await h.db.select().from(amendment).where(eq(amendment.amendmentId, amendmentIdA)));
        expect(row.name).toBe('Known Feature');
    });

    it('recordFeatureSnapshot enriches a vote-interned amendment and adds its first status row', async () => {
        await amendments.insertAmendmentIds(h.db, [amendmentIdA]);

        await amendments.recordFeatureSnapshot(
            h.db,
            featureSnapshot([amendmentFeature(amendmentIdA, { name: 'Feature From Reply', enabled: true })]),
        );

        const amendmentRow = firstRow(
            await h.db.select().from(amendment).where(eq(amendment.amendmentId, amendmentIdA)),
        );
        expect(amendmentRow.name).toBe('Feature From Reply');
        const statusRow = firstRow(await h.db.select().from(amendmentStatus));
        expect(statusRow.enabled).toBe(true);
    });

    it('recordFeatureSnapshot absorbs same-changedAt replay through the status primary key', async () => {
        const observedAt = new Date('2026-02-01T00:00:00.000Z');
        await amendments.recordFeatureSnapshot(
            h.db,
            featureSnapshot([amendmentFeature(amendmentIdA, { enabled: false })], observedAt),
        );
        await amendments.recordFeatureSnapshot(
            h.db,
            featureSnapshot([amendmentFeature(amendmentIdA, { enabled: true })], observedAt),
        );

        const rows = await h.db.select().from(amendmentStatus);
        expect(rows).toHaveLength(1);
        expect(firstRow(rows).enabled).toBe(false);
    });

    it('recordFeatureSnapshot rolls back amendment upserts when status append fails', async () => {
        await expectRejectsWithCode(
            amendments.recordFeatureSnapshot(h.db, {
                observedAt: null as unknown as Date,
                amendments: [amendmentFeature(amendmentIdA)],
            }),
            '23502',
        );

        expect(await h.db.select().from(amendment)).toHaveLength(0);
        expect(await h.db.select().from(amendmentStatus)).toHaveLength(0);
    });

    const masterKey = validatorKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf');

    it('recordAmendmentVoteObservations interns amendments and anchors the validator', async () => {
        await amendments.recordAmendmentVoteObservations(h.db, [
            {
                validatorMasterKey: masterKey,
                flagLedgerIndex: ledgerIndex(256),
                changedAt: new Date('2026-05-01T00:00:03.000Z'),
                amendmentIds: [amendmentId(amendmentIdA)],
            },
        ]);

        expect(await h.db.select().from(amendment)).toHaveLength(1);
        expect(await h.db.select().from(validator)).toHaveLength(1);
        const headers = await h.db.select().from(amendmentVote);
        expect(headers).toHaveLength(1);
        expect(firstRow(headers).flagLedgerIndex).toBe(256);
        const entries = await h.db.select().from(amendmentVoteEntry);
        expect(entries).toHaveLength(1);
        expect(firstRow(entries).amendmentId).toBe(amendmentIdA);
    });
});
