import { afterAll, afterEach, beforeAll, describe, expect, it } from '@jest/globals';
import {
    nodePublicKeyToString,
    parseNodePublicKey,
    Result,
    type NodePublicKey,
    type ProbeResult,
} from '@vhs-plus/domain';
import { and, eq, sql } from 'drizzle-orm';
import { drizzle } from 'drizzle-orm/node-postgres';
import pg from 'pg';
import { pruneExpired, retentionPolicies } from '../src/repositories/retention.ts';
import { recordNodeProbes } from '../src/repositories/node-probes.ts';
import { runProbeCompaction } from '../src/repositories/compaction/probe.ts';
import { probePartitionDdl, probePartitionStart } from '../src/probe-partitioning.ts';
import { MILLIS_PER_HOUR as HOUR_MS } from '../src/rollup-geometry.ts';
import type { Db } from '../src/db.ts';
import { node, nodeProbe, nodeProbeRollupDaily, nodeProbeRollupHourly } from '../src/schema/index.ts';
import { describeDb, dropAllProbePartitions, firstRow, startTestDb, truncateAll, type TestDb } from './support/pg.ts';

function nodeKeyBytes(fillByte: number): NodePublicKey {
    const bytes = new Uint8Array(33).fill(fillByte);
    bytes[0] = 0x02;
    const parsed = parseNodePublicKey(Buffer.from(bytes).toString('base64'));
    if (Result.isError(parsed)) {
        throw parsed.error;
    }
    return parsed.value;
}

const KEY = nodeKeyBytes(0x33);
const STR = nodePublicKeyToString(KEY);

async function seedNode(db: Db): Promise<void> {
    await db
        .insert(node)
        .values({ publicKey: STR, firstSeen: new Date('2026-01-01T00:00:00.000Z') })
        .onConflictDoNothing();
}

// Insert a raw probe row directly into node_probe, creating its covering hour partition first. This
// bypasses the recordNodeProbes admission guard so compaction fixtures can place rows in old hours.
async function seedProbe(
    db: Db,
    args: { readonly observedAt: string; readonly result: ProbeResult; readonly rttMs: number | null },
): Promise<void> {
    const observedAt = new Date(args.observedAt);
    await db.execute(sql.raw(probePartitionDdl(probePartitionStart(observedAt))));
    await db.execute(
        sql`insert into node_probe (node_public_key, observed_at, rtt_ms, result)
            values (${STR}, ${observedAt}, ${args.rttMs}, ${args.result})`,
    );
}

async function probePartitionNames(db: Db): Promise<string[]> {
    const res = await db.execute(
        sql`select c.relname as name
            from pg_inherits i join pg_class c on c.oid = i.inhrelid
            join pg_class p on p.oid = i.inhparent
            where p.relname = 'node_probe' order by c.relname`,
    );
    return (res.rows as unknown as ReadonlyArray<{ name: string }>).map((r) => r.name);
}

// Names of the node_probe child partitions owned by a specific schema. The shadow-schema regression test
// needs to distinguish public partitions from same-named partitions living under another schema.
async function schemaProbePartitionNames(db: Db, schema: string): Promise<string[]> {
    const res = await db.execute(
        sql`select c.relname as name
            from pg_inherits i join pg_class c on c.oid = i.inhrelid
            join pg_class p on p.oid = i.inhparent
            join pg_namespace n on n.oid = p.relnamespace
            where n.nspname = ${schema} and p.relname = 'node_probe' order by c.relname`,
    );
    return (res.rows as unknown as ReadonlyArray<{ name: string }>).map((r) => r.name);
}

type HourlyRollupRow = typeof nodeProbeRollupHourly.$inferSelect;
type DailyRollupRow = typeof nodeProbeRollupDaily.$inferSelect;
// The count columns shared by both rollup grains. Intersecting the two inferred row types keeps this to
// the summable per-result/histogram counts (never hour_start/day_start), so a mapping keyed by ProbeResult
// can index either row.
type ProbeRollupCountField = keyof HourlyRollupRow & keyof DailyRollupRow;

describeDb('probe compaction', () => {
    let h: TestDb;

    beforeAll(async () => {
        h = await startTestDb();
    }, 120_000);

    afterEach(async () => {
        await truncateAll(h.db);
        await dropAllProbePartitions(h.db);
    });

    afterAll(async () => {
        await h.stop();
    });

    it('rolls and retains the observer first partial hour before dropping its raw partition', async () => {
        const hourStart = new Date('2026-06-01T10:00:00.000Z');
        const runtimeState = {
            dirtyHourVersions: new Map<number, number>(),
            lastAggregateUpperMs: null as number | null,
            lastCompleteDayUpperMs: null as number | null,
        };
        await recordNodeProbes(
            h.db,
            [{ nodePublicKey: KEY, observedAt: new Date('2026-06-01T10:29:00.000Z'), result: 'success', rttMs: 10 }],
            {
                now: new Date('2026-06-01T10:29:00.000Z'),
                hotWindowMs: HOUR_MS,
                dirtyRollupHourVersions: runtimeState.dirtyHourVersions,
            },
        );
        await recordNodeProbes(
            h.db,
            [{ nodePublicKey: KEY, observedAt: new Date('2026-06-01T10:59:00.000Z'), result: 'success', rttMs: 20 }],
            {
                now: new Date('2026-06-01T10:59:00.000Z'),
                hotWindowMs: HOUR_MS,
                dirtyRollupHourVersions: runtimeState.dirtyHourVersions,
            },
        );

        const rolled = await runProbeCompaction(h.db, {
            hotWindowMs: HOUR_MS,
            now: new Date('2026-06-01T12:00:00.000Z'),
            runtimeState,
        });
        expect(rolled.hoursRecomputed).toBe(1);
        expect(rolled.partitionsDropped).toBe(0);
        expect(await probePartitionNames(h.db)).toContain('node_probe_p2026060110');
        expect(
            firstRow(
                await h.db.select().from(nodeProbeRollupHourly).where(eq(nodeProbeRollupHourly.hourStart, hourStart)),
            ),
        ).toMatchObject({ successCount: 2, sumRttMs: 30 });

        const dropped = await runProbeCompaction(h.db, {
            hotWindowMs: HOUR_MS,
            now: new Date('2026-06-01T14:00:00.000Z'),
            runtimeState,
        });
        expect(dropped.partitionsDropped).toBe(1);
        expect(await probePartitionNames(h.db)).not.toContain('node_probe_p2026060110');
        expect(
            firstRow(
                await h.db.select().from(nodeProbeRollupHourly).where(eq(nodeProbeRollupHourly.hourStart, hourStart)),
            ).successCount,
        ).toBe(2);
    });

    it('rolls up every histogram bucket, success count, failure counts, and sum_rtt_ms for a complete hour', async () => {
        await seedNode(h.db);
        // Hour 05:00, one probe per bucket plus each failure kind. Distinct minutes keep the PK unique.
        await seedProbe(h.db, { observedAt: '2026-06-01T05:01:00.000Z', result: 'success', rttMs: 5 });
        await seedProbe(h.db, { observedAt: '2026-06-01T05:02:00.000Z', result: 'success', rttMs: 20 });
        await seedProbe(h.db, { observedAt: '2026-06-01T05:03:00.000Z', result: 'success', rttMs: 40 });
        await seedProbe(h.db, { observedAt: '2026-06-01T05:04:00.000Z', result: 'success', rttMs: 80 });
        await seedProbe(h.db, { observedAt: '2026-06-01T05:05:00.000Z', result: 'success', rttMs: 150 });
        await seedProbe(h.db, { observedAt: '2026-06-01T05:06:00.000Z', result: 'success', rttMs: 400 });
        await seedProbe(h.db, { observedAt: '2026-06-01T05:07:00.000Z', result: 'success', rttMs: 700 });
        await seedProbe(h.db, { observedAt: '2026-06-01T05:08:00.000Z', result: 'success', rttMs: 1500 });
        await seedProbe(h.db, { observedAt: '2026-06-01T05:09:00.000Z', result: 'timeout', rttMs: null });
        await seedProbe(h.db, { observedAt: '2026-06-01T05:10:00.000Z', result: 'connect_failed', rttMs: null });
        await seedProbe(h.db, { observedAt: '2026-06-01T05:11:00.000Z', result: 'handshake_failed', rttMs: null });
        await seedProbe(h.db, { observedAt: '2026-06-01T05:12:00.000Z', result: 'identity_mismatch', rttMs: null });

        const summary = await runProbeCompaction(h.db, {
            hotWindowMs: HOUR_MS,
            now: new Date('2026-06-01T10:00:00.000Z'),
        });
        expect(summary.hoursRecomputed).toBe(1);

        const rows = await h.db
            .select()
            .from(nodeProbeRollupHourly)
            .where(
                and(
                    eq(nodeProbeRollupHourly.nodePublicKey, STR),
                    eq(nodeProbeRollupHourly.hourStart, new Date('2026-06-01T05:00:00.000Z')),
                ),
            );
        expect(firstRow(rows)).toMatchObject({
            rttLt10ms: 1,
            rttLt25ms: 1,
            rttLt50ms: 1,
            rttLt100ms: 1,
            rttLt250ms: 1,
            rttLt500ms: 1,
            rttLt1s: 1,
            rttGte1s: 1,
            sumRttMs: 5 + 20 + 40 + 80 + 150 + 400 + 700 + 1500,
            successCount: 8,
            timeoutCount: 1,
            connectFailedCount: 1,
            handshakeFailedCount: 1,
            identityMismatchCount: 1,
        });
    });

    it('recomputes hourly and daily rollups with one count column for every ProbeResult', async () => {
        await seedNode(h.db);

        // Exhaustive over ProbeResult: adding a domain result without a rollup column fails to compile here,
        // the test twin of probeResultRollupColumnByResult in schema/nodes.ts. Each result is seeded into a
        // surviving buffer-partition hour (23:00), then a second time, so the run exercises the INSERT and
        // the ON CONFLICT DO UPDATE recompute for every result at both the hourly and the daily grain. If any
        // result were dropped from the insert columns, the count filters, the daily sums, or either conflict
        // update, its column would not reach 1 then 2.
        const rollupCountFieldByResult = {
            success: 'successCount',
            timeout: 'timeoutCount',
            connect_failed: 'connectFailedCount',
            handshake_failed: 'handshakeFailedCount',
            identity_mismatch: 'identityMismatchCount',
        } as const satisfies Record<ProbeResult, ProbeRollupCountField>;
        const results = Object.keys(rollupCountFieldByResult) as ProbeResult[];

        // now=06-02T02:00, hotWindow=1h: day 06-01 is complete and beyond the cutoff (daily rolls), while the
        // 23:00 raw partition sits exactly on the retained-raw boundary and survives (so the second pass's raw
        // rows join the first pass's for the hourly recompute).
        const now = new Date('2026-06-02T02:00:00.000Z');
        const hourStart = new Date('2026-06-01T23:00:00.000Z');
        const dayStart = new Date('2026-06-01T00:00:00.000Z');

        let minute = 1;
        const seedOnePerResult = async (): Promise<void> => {
            for (const result of results) {
                const observedAt = `2026-06-01T23:${String(minute).padStart(2, '0')}:00.000Z`;
                await seedProbe(h.db, { observedAt, result, rttMs: result === 'success' ? 5 : null });
                minute += 1;
            }
        };
        const readRollups = async (): Promise<{ hourly: HourlyRollupRow; daily: DailyRollupRow }> => ({
            hourly: firstRow(
                await h.db.select().from(nodeProbeRollupHourly).where(eq(nodeProbeRollupHourly.hourStart, hourStart)),
            ),
            daily: firstRow(
                await h.db.select().from(nodeProbeRollupDaily).where(eq(nodeProbeRollupDaily.dayStart, dayStart)),
            ),
        });

        // First pass: INSERT one probe per result.
        await seedOnePerResult();
        const first = await runProbeCompaction(h.db, { hotWindowMs: HOUR_MS, now });
        expect(first.hoursRecomputed).toBe(1);
        expect(first.daysRecomputed).toBe(1);
        expect(first.partitionsDropped).toBe(0); // 23:00 is a retained buffer partition, not dropped
        const afterFirst = await readRollups();
        for (const result of results) {
            const field = rollupCountFieldByResult[result];
            expect(afterFirst.hourly[field]).toBe(1);
            expect(afterFirst.daily[field]).toBe(1);
        }

        // Second pass: a late probe per result lands in the still-present 23:00 partition, forcing the
        // conflict-update recompute of both rollups to 2.
        await seedOnePerResult();
        const second = await runProbeCompaction(h.db, { hotWindowMs: HOUR_MS, now });
        expect(second.hoursRecomputed).toBe(1);
        expect(second.daysRecomputed).toBe(1);
        const afterSecond = await readRollups();
        for (const result of results) {
            const field = rollupCountFieldByResult[result];
            expect(afterSecond.hourly[field]).toBe(2);
            expect(afterSecond.daily[field]).toBe(2);
        }
    });

    it('replace-upserts a late raw row into a still-present buffer partition before it drops', async () => {
        await seedNode(h.db);
        // Hour 07:00 is a buffer partition for now=10:00, hotWindow=1h (dropBound = 07:00), so it survives.
        await seedProbe(h.db, { observedAt: '2026-06-01T07:10:00.000Z', result: 'success', rttMs: 30 });
        await seedProbe(h.db, { observedAt: '2026-06-01T07:20:00.000Z', result: 'success', rttMs: 30 });

        const first = await runProbeCompaction(h.db, {
            hotWindowMs: HOUR_MS,
            now: new Date('2026-06-01T10:00:00.000Z'),
        });
        expect(first.partitionsDropped).toBe(0);
        const afterFirst = firstRow(
            await h.db
                .select()
                .from(nodeProbeRollupHourly)
                .where(eq(nodeProbeRollupHourly.hourStart, new Date('2026-06-01T07:00:00.000Z'))),
        );
        expect(afterFirst.successCount).toBe(2);

        // A late probe lands in the still-present 07:00 partition. The next roll recomputes (not do-nothing).
        await seedProbe(h.db, { observedAt: '2026-06-01T07:30:00.000Z', result: 'success', rttMs: 30 });
        await runProbeCompaction(h.db, { hotWindowMs: HOUR_MS, now: new Date('2026-06-01T10:00:00.000Z') });
        const afterSecond = firstRow(
            await h.db
                .select()
                .from(nodeProbeRollupHourly)
                .where(eq(nodeProbeRollupHourly.hourStart, new Date('2026-06-01T07:00:00.000Z'))),
        );
        expect(afterSecond.successCount).toBe(3);
    });

    it('skips unchanged completed hours and rebuilds a retained hour only after it is dirtied', async () => {
        await seedNode(h.db);
        const hourStart = new Date('2026-06-01T07:00:00.000Z');
        const now = new Date('2026-06-01T10:00:00.000Z');
        const runtimeState = {
            dirtyHourVersions: new Map<number, number>(),
            lastAggregateUpperMs: null as number | null,
            lastCompleteDayUpperMs: null as number | null,
        };
        await seedProbe(h.db, { observedAt: '2026-06-01T07:10:00.000Z', result: 'success', rttMs: 30 });

        const first = await runProbeCompaction(h.db, { hotWindowMs: HOUR_MS, now, runtimeState });
        expect(first.hoursRecomputed).toBe(1);

        const unchanged = await runProbeCompaction(h.db, { hotWindowMs: HOUR_MS, now, runtimeState });
        expect(unchanged.hoursRecomputed).toBe(0);
        expect(unchanged.daysRecomputed).toBe(0);

        await seedProbe(h.db, { observedAt: '2026-06-01T07:20:00.000Z', result: 'success', rttMs: 30 });
        runtimeState.dirtyHourVersions.set(hourStart.getTime(), 1);
        const rebuilt = await runProbeCompaction(h.db, { hotWindowMs: HOUR_MS, now, runtimeState });
        expect(rebuilt.hoursRecomputed).toBe(1);
        expect(runtimeState.dirtyHourVersions.has(hourStart.getTime())).toBe(false);

        const hourly = firstRow(
            await h.db.select().from(nodeProbeRollupHourly).where(eq(nodeProbeRollupHourly.hourStart, hourStart)),
        );
        expect(hourly.successCount).toBe(2);
    });

    it('keeps two complete hourly buffer partitions and never drops the hot-window partition', async () => {
        await seedNode(h.db);
        // now=10:00, hotWindow=1h -> aggregateUpper=09:00, dropBound=07:00. Partitions strictly < 07:00 drop.
        for (const hour of ['05', '06', '07', '08', '09', '10']) {
            await seedProbe(h.db, { observedAt: `2026-06-01T${hour}:15:00.000Z`, result: 'success', rttMs: 15 });
        }

        const confirmedPartitions = new Set(await probePartitionNames(h.db));
        const summary = await runProbeCompaction(h.db, {
            hotWindowMs: HOUR_MS,
            now: new Date('2026-06-01T10:00:00.000Z'),
            confirmedPartitions,
        });
        expect(summary.partitionsDropped).toBe(2); // 05:00 and 06:00
        expect(summary.partitionsSkippedOnLock).toBe(0);

        // 07:00 and 08:00 are the two retained buffer partitions. 09:00 (hot window) and 10:00 (now) stay.
        const retainedNames = [
            'node_probe_p2026060107',
            'node_probe_p2026060108',
            'node_probe_p2026060109',
            'node_probe_p2026060110',
        ];
        expect(await probePartitionNames(h.db)).toEqual(retainedNames);
        expect(confirmedPartitions).toEqual(new Set(retainedNames));
    });

    it('drops a catalog-derived partition name as an escaped public identifier', async () => {
        await seedNode(h.db);
        for (const hour of ['05', '06', '07', '08', '09', '10']) {
            await seedProbe(h.db, { observedAt: `2026-06-01T${hour}:15:00.000Z`, result: 'success', rttMs: 15 });
        }
        const unusualName = 'node_probe_p2026060105";select 1;--';
        await h.db.execute(
            sql`alter table ${sql.identifier('public')}.${sql.identifier('node_probe_p2026060105')}
                rename to ${sql.identifier(unusualName)}`,
        );
        const confirmedPartitions = new Set(await probePartitionNames(h.db));

        const summary = await runProbeCompaction(h.db, {
            hotWindowMs: HOUR_MS,
            now: new Date('2026-06-01T10:00:00.000Z'),
            confirmedPartitions,
        });

        expect(summary.partitionsDropped).toBe(2);
        expect(await probePartitionNames(h.db)).not.toContain(unusualName);
        expect(confirmedPartitions.has(unusualName)).toBe(false);
        expect(await h.db.select().from(node)).toHaveLength(1);
    });

    it('ignores a same-named node_probe in another schema and never drops its partitions', async () => {
        await seedNode(h.db);
        // Public layout: 05 and 06 drop, 07 and 08 are retained buffers, 09 (hot) and 10 (now) stay.
        for (const hour of ['05', '06', '07', '08', '09', '10']) {
            await seedProbe(h.db, { observedAt: `2026-06-01T${hour}:15:00.000Z`, result: 'success', rttMs: 15 });
        }

        // A shadow schema owns its own node_probe partitioned the same way, with child partitions whose
        // relnames collide with public ones (a droppable 05:00, a retained 07:00) plus one for a far older
        // hour that, if it leaked into discovery, would move the oldest bound and enlarge the drop set.
        await h.db.execute(sql`create schema shadow`);
        try {
            await h.db.execute(
                sql`create table shadow.node_probe (
                        node_public_key text not null,
                        observed_at timestamptz not null,
                        rtt_ms integer,
                        result text not null
                    ) partition by range (observed_at)`,
            );
            for (const bound of [
                { name: 'node_probe_p2026060105', from: '2026-06-01T05:00:00.000Z', to: '2026-06-01T06:00:00.000Z' },
                { name: 'node_probe_p2026060107', from: '2026-06-01T07:00:00.000Z', to: '2026-06-01T08:00:00.000Z' },
                { name: 'node_probe_p2020010100', from: '2020-01-01T00:00:00.000Z', to: '2020-01-01T01:00:00.000Z' },
            ]) {
                await h.db.execute(
                    sql.raw(
                        `create table shadow."${bound.name}" partition of shadow.node_probe for values from ('${bound.from}') to ('${bound.to}')`,
                    ),
                );
            }

            const summary = await runProbeCompaction(h.db, {
                hotWindowMs: HOUR_MS,
                now: new Date('2026-06-01T10:00:00.000Z'),
            });

            // The far-older shadow partition did not move the bound: only the two public partitions drop.
            expect(summary.partitionsDropped).toBe(2);
            expect(summary.partitionsSkippedOnLock).toBe(0);

            // The retained public 07:00 survived despite the shadow schema owning a same-named partition.
            expect(await schemaProbePartitionNames(h.db, 'public')).toEqual([
                'node_probe_p2026060107',
                'node_probe_p2026060108',
                'node_probe_p2026060109',
                'node_probe_p2026060110',
            ]);

            // Every shadow partition is untouched: the schema-qualified public drop can never reach them.
            expect(await schemaProbePartitionNames(h.db, 'shadow')).toEqual([
                'node_probe_p2020010100',
                'node_probe_p2026060105',
                'node_probe_p2026060107',
            ]);
        } finally {
            await h.db.execute(sql`drop schema if exists shadow cascade`);
        }
    });

    it('rolls a newly complete day even when no new probe hour completed after downtime', async () => {
        await seedNode(h.db);
        await seedProbe(h.db, { observedAt: '2026-06-01T20:30:00.000Z', result: 'success', rttMs: 10 });
        const runtimeState = {
            dirtyHourVersions: new Map<number, number>(),
            lastAggregateUpperMs: null as number | null,
            lastCompleteDayUpperMs: null as number | null,
        };

        const beforeMidnight = await runProbeCompaction(h.db, {
            hotWindowMs: HOUR_MS,
            now: new Date('2026-06-01T23:00:00.000Z'),
            runtimeState,
        });
        expect(beforeMidnight.hoursRecomputed).toBe(1);
        expect(beforeMidnight.daysRecomputed).toBe(0);

        const afterMidnight = await runProbeCompaction(h.db, {
            hotWindowMs: HOUR_MS,
            now: new Date('2026-06-02T02:00:00.000Z'),
            runtimeState,
        });
        expect(afterMidnight.hoursRecomputed).toBe(0);
        expect(afterMidnight.daysRecomputed).toBe(1);
        expect(await h.db.select().from(nodeProbeRollupDaily)).toEqual([
            expect.objectContaining({ dayStart: new Date('2026-06-01T00:00:00.000Z'), successCount: 1 }),
        ]);
    });

    it('sums a day from hourly rollups and tolerates missing hours (observer downtime)', async () => {
        await seedNode(h.db);
        // Day 2026-06-01 with data only in hours 00:00 and 05:00. Hours 01-04 are downtime gaps.
        await seedProbe(h.db, { observedAt: '2026-06-01T00:30:00.000Z', result: 'success', rttMs: 10 });
        await seedProbe(h.db, { observedAt: '2026-06-01T05:30:00.000Z', result: 'success', rttMs: 20 });
        await seedProbe(h.db, { observedAt: '2026-06-01T05:31:00.000Z', result: 'timeout', rttMs: null });

        const summary = await runProbeCompaction(h.db, {
            hotWindowMs: HOUR_MS,
            now: new Date('2026-06-02T02:00:00.000Z'),
        });
        expect(summary.hoursRecomputed).toBe(2);
        expect(summary.daysRecomputed).toBe(1);

        const daily = await h.db
            .select()
            .from(nodeProbeRollupDaily)
            .where(eq(nodeProbeRollupDaily.dayStart, new Date('2026-06-01T00:00:00.000Z')));
        expect(firstRow(daily)).toMatchObject({ successCount: 2, timeoutCount: 1, sumRttMs: 30 });
    });

    it('counts a partition drop skipped when the DROP cannot take its lock in time', async () => {
        await seedNode(h.db);
        // One droppable partition (05:00 < dropBound 07:00 for now=10:00).
        await seedProbe(h.db, { observedAt: '2026-06-01T05:15:00.000Z', result: 'success', rttMs: 15 });

        // A concurrent transaction holds AccessShare on node_probe, so the DROP's AccessExclusive on the
        // parent blocks past the 2s lock_timeout and the run counts the skip instead of dropping.
        const blocker = new pg.Client({ connectionString: h.connectionString });
        await blocker.connect();
        const blockerDb = drizzle(blocker);
        try {
            await blocker.query('begin');
            await blockerDb
                .select({ value: sql<number>`1` })
                .from(nodeProbe)
                .limit(1);
            const summary = await runProbeCompaction(h.db, {
                hotWindowMs: HOUR_MS,
                now: new Date('2026-06-01T10:00:00.000Z'),
            });
            expect(summary.partitionsSkippedOnLock).toBe(1);
            expect(summary.partitionsDropped).toBe(0);
            // The roll still committed before the drop was attempted.
            expect(summary.hoursRecomputed).toBe(1);
        } finally {
            await blocker.query('rollback');
            await blocker.end();
        }
    }, 20_000);

    it('never emits a premature daily row for a day still inside the hot window', async () => {
        await seedNode(h.db);
        // Only a single hour of "today". With now just one hour later the day is not yet complete.
        await seedProbe(h.db, { observedAt: '2026-06-01T00:30:00.000Z', result: 'success', rttMs: 10 });

        const summary = await runProbeCompaction(h.db, {
            hotWindowMs: HOUR_MS,
            now: new Date('2026-06-01T02:00:00.000Z'),
        });
        expect(summary.daysRecomputed).toBe(0);
        expect(await h.db.select().from(nodeProbeRollupDaily)).toHaveLength(0);
    });

    it('no-ops on an empty layout', async () => {
        const summary = await runProbeCompaction(h.db, {
            hotWindowMs: HOUR_MS,
            now: new Date('2026-06-01T10:00:00.000Z'),
        });
        expect(summary).toEqual({
            hoursRecomputed: 0,
            daysRecomputed: 0,
            partitionsDropped: 0,
            partitionsSkippedOnLock: 0,
        });
    });

    describe('retention prunes probe rollups with the shared retention knobs', () => {
        it('deletes probe hourly/daily rollups past their retention and reports the counts', async () => {
            await seedNode(h.db);
            const recentHour = probePartitionStart(new Date());
            const ancientHour = new Date('2000-01-01T00:00:00.000Z');
            const ancientDay = new Date('2000-01-01T00:00:00.000Z');

            const zeros = {
                rttLt10ms: 0,
                rttLt25ms: 0,
                rttLt50ms: 0,
                rttLt100ms: 0,
                rttLt250ms: 0,
                rttLt500ms: 0,
                rttLt1s: 0,
                rttGte1s: 0,
                sumRttMs: 0,
                successCount: 0,
                timeoutCount: 0,
                connectFailedCount: 0,
                handshakeFailedCount: 0,
                identityMismatchCount: 0,
            };
            await h.db.insert(nodeProbeRollupHourly).values([
                { nodePublicKey: STR, hourStart: ancientHour, ...zeros },
                { nodePublicKey: STR, hourStart: recentHour, ...zeros },
            ]);
            await h.db.insert(nodeProbeRollupDaily).values([{ nodePublicKey: STR, dayStart: ancientDay, ...zeros }]);

            const outcomes = await pruneExpired(
                h.db,
                retentionPolicies({
                    retention: 90,
                    nodePeerListing: 90,
                    hourly: 90,
                    daily: 365,
                }),
            );
            const deleted = Object.fromEntries(outcomes.map((outcome) => [outcome.label, outcome.deleted]));
            expect(deleted.node_probe_rollup_hourly).toBe(1);
            expect(deleted.node_probe_rollup_daily).toBe(1);

            // The recent hourly row survived the hourly prune.
            const remaining = await h.db.select().from(nodeProbeRollupHourly);
            expect(remaining).toHaveLength(1);
            expect(firstRow(remaining).hourStart).toEqual(recentHour);
        });
    });
});
