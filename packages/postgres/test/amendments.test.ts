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
    publisher,
    publisherManifest,
    unlList,
    unlListEntry,
    validator,
} from '../src/schema/index.ts';
import { amendmentId, ledgerIndex, validatorKey } from './support/repository-fixtures.ts';
import { describeDb, expectRejectsWithCode, firstRow, startTestDb, truncateAll, type TestDb } from './support/pg.ts';

const amendmentIdA = 'A'.repeat(64);
const validatorIdA = 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf';
const validatorIdB = 'nHBWa56Vr7csoFcCnEPzCCKVvnDQw3L28mATgHYQMGtbEfUjuYyB';
const publisherIdA = `ED${'1'.repeat(64)}`;
const publisherIdB = `ED${'2'.repeat(64)}`;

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
        majorityAt: null,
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

    it('recordAmendmentVoteObservations rolls back the header and earlier entries when a later chunk fails', async () => {
        const amendmentIds = Array.from({ length: 65_536 }, (_, index) => amendmentId(amendmentHex(index + 1)));
        const failingId = amendmentHex(65_536);
        await h.db.execute(
            sql.raw(`
            create function fail_late_amendment_vote_entry() returns trigger language plpgsql as $$
            begin
                if new.amendment_id = '${failingId}' then
                    raise exception 'injected later amendment entry failure' using errcode = '23514';
                end if;
                return new;
            end
            $$
        `),
        );
        await h.db.execute(
            sql.raw(`
            create trigger fail_late_amendment_vote_entry
            before insert on amendment_vote_entry
            for each row execute function fail_late_amendment_vote_entry()
        `),
        );

        try {
            await expectRejectsWithCode(
                amendments.recordAmendmentVoteObservations(h.db, [
                    {
                        validatorMasterKey: validatorKey(validatorIdA),
                        flagLedgerIndex: ledgerIndex(256),
                        changedAt: new Date('2026-01-01T00:00:00.000Z'),
                        amendmentIds,
                    },
                ]),
                '23514',
            );
        } finally {
            await h.db.execute(
                sql.raw('drop trigger if exists fail_late_amendment_vote_entry on amendment_vote_entry'),
            );
            await h.db.execute(sql.raw('drop function if exists fail_late_amendment_vote_entry()'));
        }

        // The injected id sorts into the final entry chunk. Interning, the header, and every earlier
        // entry chunk ran first, so empty tables prove the repository transaction rolled them all back.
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

    it('recordAmendmentVoteObservations retains identical non-empty sets at every newer flag ledger', async () => {
        const base = {
            validatorMasterKey: validatorKey(validatorIdA),
            amendmentIds: [amendmentId(amendmentIdA)],
        };
        await amendments.recordAmendmentVoteObservations(h.db, [
            { ...base, flagLedgerIndex: ledgerIndex(256), changedAt: new Date('2026-01-01T00:00:00.000Z') },
        ]);
        await amendments.recordAmendmentVoteObservations(h.db, [
            { ...base, flagLedgerIndex: ledgerIndex(512), changedAt: new Date('2026-01-02T00:00:00.000Z') },
        ]);
        const headers = await h.db.select().from(amendmentVote).orderBy(amendmentVote.flagLedgerIndex);
        expect(headers.map((row) => row.flagLedgerIndex)).toEqual([256, 512]);
        const entries = await h.db.select().from(amendmentVoteEntry).orderBy(amendmentVoteEntry.flagLedgerIndex);
        expect(entries.map((row) => [row.flagLedgerIndex, row.amendmentId])).toEqual([
            [256, amendmentIdA],
            [512, amendmentIdA],
        ]);
    });

    it('recordAmendmentVoteObservations retains identical empty sets as two headers with zero entries', async () => {
        const base = { validatorMasterKey: validatorKey(validatorIdA), amendmentIds: [] };
        await amendments.recordAmendmentVoteObservations(h.db, [
            { ...base, flagLedgerIndex: ledgerIndex(256), changedAt: new Date('2026-01-01T00:00:00.000Z') },
            { ...base, flagLedgerIndex: ledgerIndex(512), changedAt: new Date('2026-01-02T00:00:00.000Z') },
        ]);

        const headers = await h.db.select().from(amendmentVote).orderBy(amendmentVote.flagLedgerIndex);
        expect(headers.map((row) => row.flagLedgerIndex)).toEqual([256, 512]);
        expect(await h.db.select().from(amendmentVoteEntry)).toHaveLength(0);
    });

    it('counts received ballots once after multi-publisher temporal trusted-membership filtering', async () => {
        const trustedKey = validatorKey(validatorIdA);
        const missingKey = validatorKey(validatorIdB);
        const yesAmendment = amendmentId(amendmentIdA);
        await amendments.recordAmendmentVoteObservations(h.db, [
            {
                validatorMasterKey: trustedKey,
                flagLedgerIndex: ledgerIndex(256),
                changedAt: new Date('2026-01-02T00:00:00.000Z'),
                amendmentIds: [yesAmendment],
            },
            {
                validatorMasterKey: trustedKey,
                flagLedgerIndex: ledgerIndex(512),
                changedAt: new Date('2026-01-04T00:00:00.000Z'),
                amendmentIds: [yesAmendment],
            },
            {
                validatorMasterKey: missingKey,
                flagLedgerIndex: ledgerIndex(256),
                changedAt: new Date('2026-01-02T00:00:00.000Z'),
                amendmentIds: [yesAmendment],
            },
        ]);
        await h.db.insert(publisher).values([
            { publisherId: publisherIdA, uri: 'https://publisher-a.example', name: 'Publisher A' },
            { publisherId: publisherIdB, uri: 'https://publisher-b.example', name: 'Publisher B' },
        ]);
        await h.db.insert(publisherManifest).values([
            {
                publisherId: publisherIdA,
                seq: 1,
                observedAt: new Date('2026-01-01T00:00:00.000Z'),
                signingKey: null,
                domain: null,
                revoked: false,
                manifestHex: 'publisher-manifest-a',
            },
            {
                publisherId: publisherIdB,
                seq: 1,
                observedAt: new Date('2026-01-01T00:00:00.000Z'),
                signingKey: null,
                domain: null,
                revoked: false,
                manifestHex: 'publisher-manifest-b',
            },
        ]);
        await h.db.insert(unlList).values(
            (
                [
                    [publisherIdA, 'a', 'B'],
                    [publisherIdB, 'b', 'C'],
                ] as const
            ).map(([publisherId, suffix, hashPrefix]) => ({
                publisherId,
                listSequence: 1,
                version: 1,
                sourceUri: `https://publisher-${suffix}.example`,
                effectiveTime: new Date('2026-01-01T00:00:00.000Z'),
                expirationTime: new Date('2026-01-03T00:00:00.000Z'),
                acceptedAt: new Date('2026-01-01T00:00:00.000Z'),
                blob: `captured-list-${suffix}`,
                blobSha256: hashPrefix.repeat(64),
                signature: 'ABCD',
                publisherManifestSeq: 1,
            })),
        );
        await h.db.insert(unlListEntry).values([
            {
                publisherId: publisherIdA,
                listSequence: 1,
                validatorMasterKey: validatorIdA,
                validatorManifestSeq: null,
            },
            {
                publisherId: publisherIdB,
                listSequence: 1,
                validatorMasterKey: validatorIdA,
                validatorManifestSeq: null,
            },
        ]);

        const support = await h.db.execute(sql`
            with configured_publishers(publisher_id) as (
                values (${publisherIdA}), (${publisherIdB})
            ), trusted_headers as (
                select entry.amendment_id
                from amendment_vote ballot
                left join amendment_vote_entry entry
                  on entry.validator_master_key = ballot.validator_master_key
                 and entry.flag_ledger_index = ballot.flag_ledger_index
                 and entry.amendment_id = ${amendmentIdA}
                where exists (
                    select 1
                    from configured_publishers configured
                    join lateral (
                        select list.list_sequence
                        from unl_list list
                        where list.publisher_id = configured.publisher_id
                          and coalesce(list.effective_time, list.accepted_at) <= ballot.changed_at
                          and list.expiration_time > ballot.changed_at
                        order by list.list_sequence desc
                        limit 1
                    ) trusted_list on true
                    join unl_list_entry member
                      on member.publisher_id = configured.publisher_id
                     and member.list_sequence = trusted_list.list_sequence
                     and member.validator_master_key = ballot.validator_master_key
                )
            )
            select count(*)::int as received, count(amendment_id)::int as yes
            from trusted_headers
        `);

        // The Jan 2 header appears in both configured publisher lists but contributes exactly one
        // denominator/yes row. The missing validator has no membership, and the Jan 4 header has no
        // active list, so neither contributes a denominator row.
        expect(support.rows).toEqual([{ received: 1, yes: 1 }]);
    });

    it('keeps the measured annual ballot growth estimate bounded without adding retention policy', async () => {
        const key = validatorKey(validatorIdA);
        const yesAmendment = amendmentId(amendmentIdA);
        await amendments.recordAmendmentVoteObservations(h.db, [
            {
                validatorMasterKey: key,
                flagLedgerIndex: ledgerIndex(256),
                changedAt: new Date('2026-01-01T00:00:00.000Z'),
                amendmentIds: [yesAmendment],
            },
            {
                validatorMasterKey: key,
                flagLedgerIndex: ledgerIndex(512),
                changedAt: new Date('2026-01-01T00:15:00.000Z'),
                amendmentIds: [yesAmendment],
            },
        ]);
        const widths = await h.db.execute(sql`
            select
                (select avg(pg_column_size(header))::int from amendment_vote header) as header_bytes,
                (select avg(pg_column_size(entry))::int from amendment_vote_entry entry) as entry_bytes
        `);
        const width = firstRow(widths.rows) as { header_bytes: number; entry_bytes: number };
        const expectedFlagCadenceSeconds = 256 * 3.5;
        const roundsPerYear = Math.ceil((365.25 * 24 * 60 * 60) / expectedFlagCadenceSeconds);
        const estimatedAnnualBytesPerValidator = roundsPerYear * (width.header_bytes + width.entry_bytes);

        expect(roundsPerYear).toBe(35_221);
        expect(width.header_bytes).toBeGreaterThan(0);
        expect(width.entry_bytes).toBeGreaterThan(0);
        expect(estimatedAnnualBytesPerValidator).toBeLessThan(10 * 1024 * 1024);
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

    it('recordFeatureSnapshot persists majority gain, correction, loss, and exact 14-day deadlines', async () => {
        const majorityAt = new Date('2026-01-15T09:57:00.000Z');
        const correctedMajorityAt = new Date('2026-01-15T10:00:00.000Z');
        const times = [
            new Date('2026-02-01T00:00:00.000Z'),
            new Date('2026-02-01T00:05:00.000Z'),
            new Date('2026-02-01T00:10:00.000Z'),
            new Date('2026-02-01T00:15:00.000Z'),
            new Date('2026-02-01T00:20:00.000Z'),
        ];
        await amendments.recordFeatureSnapshot(h.db, featureSnapshot([amendmentFeature(amendmentIdA)], times[0]));
        await amendments.recordFeatureSnapshot(
            h.db,
            featureSnapshot([amendmentFeature(amendmentIdA, { majorityAt })], times[1]),
        );
        await amendments.recordFeatureSnapshot(
            h.db,
            featureSnapshot([amendmentFeature(amendmentIdA, { majorityAt: new Date(majorityAt) })], times[2]),
        );
        await amendments.recordFeatureSnapshot(
            h.db,
            featureSnapshot([amendmentFeature(amendmentIdA, { majorityAt: correctedMajorityAt })], times[3]),
        );
        await amendments.recordFeatureSnapshot(h.db, featureSnapshot([amendmentFeature(amendmentIdA)], times[4]));

        const rows = await h.db
            .select()
            .from(amendmentStatus)
            .where(eq(amendmentStatus.amendmentId, amendmentIdA))
            .orderBy(amendmentStatus.changedAt);
        expect(
            rows.map((row) => [row.changedAt.toISOString(), row.enabled, row.majorityAt?.toISOString() ?? null]),
        ).toEqual([
            [times[0]?.toISOString(), false, null],
            [times[1]?.toISOString(), false, majorityAt.toISOString()],
            [times[3]?.toISOString(), false, correctedMajorityAt.toISOString()],
            [times[4]?.toISOString(), false, null],
        ]);
        const deadlines = await h.db.execute(sql`
            select to_char(
                (majority_at + interval '14 days') at time zone 'UTC',
                'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'
            ) as deadline
            from amendment_status
            where amendment_id = ${amendmentIdA} and majority_at is not null
            order by changed_at
        `);
        expect(deadlines.rows).toEqual([
            { deadline: '2026-01-29T09:57:00.000Z' },
            { deadline: '2026-01-29T10:00:00.000Z' },
        ]);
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
