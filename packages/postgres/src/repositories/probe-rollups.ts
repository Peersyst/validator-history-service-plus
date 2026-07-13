import { sql } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { distinctCount, isLockTimeoutError } from './compaction-helpers.ts';
import { probePartitionStart, retainedRawLowerBound } from '../probe-partitioning.ts';
import { probeResultRollupColumnByResult, probeResults } from '../schema/nodes.ts';

// Row and operation types
//
/** Outcome of one probe-compaction run, shaped for a single structured log line. */
export interface ProbeCompactionSummary {
    /** Distinct hours whose per-node rollup rows were recomputed this run. */
    readonly hoursRolled: number;
    /** Distinct UTC days whose rollup rows were recomputed this run. */
    readonly daysRolled: number;
    /** Complete raw partitions dropped this run. */
    readonly partitionsDropped: number;
    /** Complete raw partitions left in place because DROP could not take its lock in time. */
    readonly partitionsSkippedOnLock: number;
}

interface ProbePartition {
    readonly name: string;
    readonly start: Date;
}

const MILLIS_PER_HOUR = 3_600_000;
const HOUR_BUCKET_SECONDS = 3600;
const DAY_BUCKET_SECONDS = 86400;

// Result-count classification, derived once from the exhaustive ProbeResult -> rollup-column mapping so a
// new probe result cannot be stored in raw node_probe rows yet omitted from any stage of the
// raw -> hourly -> daily rollup path: adding a result to the domain union forces a mapping entry
// (satisfies Record<ProbeResult, string>), which then flows into the inserted column lists, the hourly
// counting filters, the daily sum expressions, and every conflict-update assignment below. These are
// always the trailing columns of each rollup, after the success-only RTT histogram and sum_rtt_ms, which
// are not one-per-result and stay explicit. The mapping order fixes the emitted column order and matches
// `probeResults`, so the insert column list, the select expressions, and the update assignments align.
const resultCountColumns = probeResults.map((result) => probeResultRollupColumnByResult[result]);

// The count columns are interpolated as raw SQL identifiers below. They come from a trusted in-repo mapping,
// but validate the identifier shape at module load so a malformed mapping entry fails loudly here instead of
// emitting broken or unsafe SQL.
for (const column of resultCountColumns) {
    if (!/^[a-z_][a-z0-9_]*$/.test(column)) {
        throw new Error(`unsafe probe rollup count column identifier: ${column}`);
    }
}

// Shared insert column list for both the hourly and daily rollups (identical trailing count columns).
const probeResultCountColumnList = sql.raw(resultCountColumns.join(', '));
// Hourly select: count raw rows per result.
const probeResultCountFilters = sql.raw(
    probeResults.map((result) => `count(*) filter (where result = '${result}')::int`).join(',\n                '),
);
// Daily select: column-wise sum of the hourly count columns.
const probeResultCountDailySums = sql.raw(resultCountColumns.map((column) => `sum(h.${column})::int`).join(', '));
// Conflict-update assignments (same text for the hourly and daily upserts): replace each count column from
// the excluded (recomputed) row so every replacement upsert overwrites the prior tally.
const probeResultCountConflictAssignments = sql.raw(
    resultCountColumns.map((column) => `${column} = excluded.${column}`).join(',\n                '),
);

// Write workflows and state transitions
//
/**
 * Recompute the per-node hourly and daily probe rollups from still-present raw partitions, then drop
 * complete partitions beyond the retained-raw boundary. Time-based twin of runValidationCompaction:
 * node_probe partitions on wall-clock `observed_at`, so hours date themselves (no ledger coverage
 * anchoring needed).
 *
 * Aggregate covers hours fully beyond the hot window (`hour_end <= now - hotWindowMs`); every write is a
 * full recompute-and-replace upsert, so a crash between the upsert and a DROP lets the re-run recompute
 * from raw and overwrite (never `onConflictDoNothing` loss). Raw retention keeps
 * PROBE_RAW_BUFFER_PARTITIONS complete partitions beyond the hot window before dropping older ones, and
 * the drop boundary is `retainedRawLowerBound(now, hotWindowMs)` (the same function the admission guard
 * reads), so the guard can never admit a row the drop already removed.
 */
export async function runProbeCompaction(
    db: Db,
    opts: { readonly hotWindowMs: number; readonly now: Date },
): Promise<ProbeCompactionSummary> {
    const partitions = await loadProbePartitionLayout(db);
    if (partitions.length === 0) {
        return { hoursRolled: 0, daysRolled: 0, partitionsDropped: 0, partitionsSkippedOnLock: 0 };
    }

    const aggregateCutoff = new Date(opts.now.getTime() - opts.hotWindowMs);
    // Exclusive upper hour: hours with start < this are complete AND fully beyond the hot window.
    const aggregateUpper = probePartitionStart(aggregateCutoff);
    const oldestStart = partitions[0]!.start;

    let hoursRolled = 0;
    let daysRolled = 0;
    if (oldestStart.getTime() < aggregateUpper.getTime()) {
        const rolled = await db.transaction(async (tx) => {
            const hours = await upsertProbeHourlyRollups(tx, { lowerBound: oldestStart, upperBound: aggregateUpper });
            const days = await upsertProbeDailyRollups(tx, {
                firstHour: oldestStart,
                lastHour: new Date(aggregateUpper.getTime() - MILLIS_PER_HOUR),
                aggregateCutoff,
            });
            return { hours, days };
        });
        hoursRolled = rolled.hours;
        daysRolled = rolled.days;
    }

    const drop = await dropExpiredProbePartitions(db, partitions, retainedRawLowerBound(opts.now, opts.hotWindowMs));
    return { hoursRolled, daysRolled, ...drop };
}

// Private DB helpers
//
/**
 * Read the live partition layout from the catalog. The aligned start is parsed from the partition bound
 * expression (its own timestamp parser, not the integer ledger-bound parser), and the read forces UTC so
 * `pg_get_expr` renders a deterministic `+00` offset regardless of the session timezone.
 */
async function loadProbePartitionLayout(db: Db): Promise<readonly ProbePartition[]> {
    return db.transaction(async (tx) => {
        await tx.execute(sql`set local time zone 'UTC'`);
        // Restrict discovery to the public parent: an RDS database may hold a same-named node_probe in
        // another schema whose child partitions follow the same naming pattern. Joining pg_namespace on the
        // parent keeps this cleanup scoped to the one node_probe we own and partition.
        const res = await tx.execute(
            sql`select c.relname as name, pg_get_expr(c.relpartbound, c.oid) as bound
                from pg_inherits i
                join pg_class c on c.oid = i.inhrelid
                join pg_class p on p.oid = i.inhparent
                join pg_namespace n on n.oid = p.relnamespace
                where n.nspname = 'public' and p.relname = 'node_probe'`,
        );
        const rows = res.rows as unknown as ReadonlyArray<{ name: string; bound: string }>;
        return rows
            .map((row) => ({ name: row.name, start: probePartitionStartFromBound(row.bound) }))
            .sort((a, b) => a.start.getTime() - b.start.getTime());
    });
}

/** Replacement upsert of the per-node hourly rollup from raw rows in `[lowerBound, upperBound)`. */
async function upsertProbeHourlyRollups(
    db: Db,
    args: { readonly lowerBound: Date; readonly upperBound: Date },
): Promise<number> {
    const res = await db.execute(
        sql`insert into node_probe_rollup_hourly (
                node_public_key, hour_start,
                rtt_lt_10ms, rtt_lt_25ms, rtt_lt_50ms, rtt_lt_100ms, rtt_lt_250ms, rtt_lt_500ms, rtt_lt_1s, rtt_gte_1s,
                sum_rtt_ms, ${probeResultCountColumnList}
            )
            select
                node_public_key,
                to_timestamp(floor(extract(epoch from observed_at) / ${HOUR_BUCKET_SECONDS}) * ${HOUR_BUCKET_SECONDS}) as hour_start,
                count(*) filter (where result = 'success' and rtt_ms < 10)::int,
                count(*) filter (where result = 'success' and rtt_ms >= 10 and rtt_ms < 25)::int,
                count(*) filter (where result = 'success' and rtt_ms >= 25 and rtt_ms < 50)::int,
                count(*) filter (where result = 'success' and rtt_ms >= 50 and rtt_ms < 100)::int,
                count(*) filter (where result = 'success' and rtt_ms >= 100 and rtt_ms < 250)::int,
                count(*) filter (where result = 'success' and rtt_ms >= 250 and rtt_ms < 500)::int,
                count(*) filter (where result = 'success' and rtt_ms >= 500 and rtt_ms < 1000)::int,
                count(*) filter (where result = 'success' and rtt_ms >= 1000)::int,
                coalesce(sum(rtt_ms) filter (where result = 'success'), 0)::bigint,
                ${probeResultCountFilters}
            from node_probe
            where observed_at >= ${args.lowerBound} and observed_at < ${args.upperBound}
            group by node_public_key, 2
            on conflict (node_public_key, hour_start) do update set
                rtt_lt_10ms = excluded.rtt_lt_10ms,
                rtt_lt_25ms = excluded.rtt_lt_25ms,
                rtt_lt_50ms = excluded.rtt_lt_50ms,
                rtt_lt_100ms = excluded.rtt_lt_100ms,
                rtt_lt_250ms = excluded.rtt_lt_250ms,
                rtt_lt_500ms = excluded.rtt_lt_500ms,
                rtt_lt_1s = excluded.rtt_lt_1s,
                rtt_gte_1s = excluded.rtt_gte_1s,
                sum_rtt_ms = excluded.sum_rtt_ms,
                ${probeResultCountConflictAssignments}
            returning hour_start`,
    );
    return distinctCount(res.rows, 'hour_start');
}

/**
 * Replacement upsert of the daily rollup, summed from the hourly rollup rather than raw (hourly outlives
 * raw). Only whole UTC days whose end is at or below the aggregate cutoff are written, and missing hours
 * (observer downtime) contribute zero and never block the roll.
 */
async function upsertProbeDailyRollups(
    db: Db,
    args: { readonly firstHour: Date; readonly lastHour: Date; readonly aggregateCutoff: Date },
): Promise<number> {
    if (args.firstHour.getTime() > args.lastHour.getTime()) {
        return 0;
    }
    const res = await db.execute(
        sql`with target_days as (
                select distinct to_timestamp(floor(extract(epoch from gs) / ${DAY_BUCKET_SECONDS}) * ${DAY_BUCKET_SECONDS}) as day_start
                from generate_series(${args.firstHour}::timestamptz, ${args.lastHour}::timestamptz, make_interval(secs => ${HOUR_BUCKET_SECONDS})) as gs
            )
            insert into node_probe_rollup_daily (
                node_public_key, day_start,
                rtt_lt_10ms, rtt_lt_25ms, rtt_lt_50ms, rtt_lt_100ms, rtt_lt_250ms, rtt_lt_500ms, rtt_lt_1s, rtt_gte_1s,
                sum_rtt_ms, ${probeResultCountColumnList}
            )
            select
                h.node_public_key,
                to_timestamp(floor(extract(epoch from h.hour_start) / ${DAY_BUCKET_SECONDS}) * ${DAY_BUCKET_SECONDS}) as day_start,
                sum(h.rtt_lt_10ms)::int, sum(h.rtt_lt_25ms)::int, sum(h.rtt_lt_50ms)::int, sum(h.rtt_lt_100ms)::int,
                sum(h.rtt_lt_250ms)::int, sum(h.rtt_lt_500ms)::int, sum(h.rtt_lt_1s)::int, sum(h.rtt_gte_1s)::int,
                sum(h.sum_rtt_ms)::bigint, ${probeResultCountDailySums}
            from node_probe_rollup_hourly h
            join target_days td
                on to_timestamp(floor(extract(epoch from h.hour_start) / ${DAY_BUCKET_SECONDS}) * ${DAY_BUCKET_SECONDS}) = td.day_start
            where td.day_start + make_interval(secs => ${DAY_BUCKET_SECONDS}) <= ${args.aggregateCutoff}
            group by h.node_public_key, 2
            on conflict (node_public_key, day_start) do update set
                rtt_lt_10ms = excluded.rtt_lt_10ms,
                rtt_lt_25ms = excluded.rtt_lt_25ms,
                rtt_lt_50ms = excluded.rtt_lt_50ms,
                rtt_lt_100ms = excluded.rtt_lt_100ms,
                rtt_lt_250ms = excluded.rtt_lt_250ms,
                rtt_lt_500ms = excluded.rtt_lt_500ms,
                rtt_lt_1s = excluded.rtt_lt_1s,
                rtt_gte_1s = excluded.rtt_gte_1s,
                sum_rtt_ms = excluded.sum_rtt_ms,
                ${probeResultCountConflictAssignments}
            returning day_start`,
    );
    return distinctCount(res.rows, 'day_start');
}

/**
 * Drop complete partitions whose start is strictly older than the retained-raw boundary, oldest first.
 * Each DROP runs in its own transaction with a short lock_timeout, since DROP briefly takes ACCESS
 * EXCLUSIVE on the parent. On a lock timeout the skip is counted and the loop stops, because dropping out
 * of oldest-first order could strand a still-needed partition behind a dropped newer one; the next run retries.
 */
async function dropExpiredProbePartitions(
    db: Db,
    partitions: readonly ProbePartition[],
    dropBound: Date,
): Promise<{ partitionsDropped: number; partitionsSkippedOnLock: number }> {
    const toDrop = partitions.filter((p) => p.start.getTime() < dropBound.getTime());
    let partitionsDropped = 0;
    let partitionsSkippedOnLock = 0;
    for (const partition of toDrop) {
        try {
            await db.transaction(async (tx) => {
                await tx.execute(sql`set local lock_timeout = '2s'`);
                // Always schema-qualify to public: the discovery query only returns public children, so an
                // unqualified drop that resolved against a same-named relation in another schema (via
                // search_path) would delete the wrong table. Matches probePartitionDdl's public creation.
                await tx.execute(sql.raw(`drop table if exists public."${partition.name}"`));
            });
            partitionsDropped += 1;
        } catch (err: unknown) {
            if (isLockTimeoutError(err)) {
                partitionsSkippedOnLock += 1;
                break;
            }
            throw err;
        }
    }
    return { partitionsDropped, partitionsSkippedOnLock };
}

// Private row builders and merge rules
//
/**
 * Parse the aligned hour start from a node_probe partition's `FOR VALUES FROM ('...') TO ('...')` bound.
 * node_probe partitions on a timestamp, so this reads a timestamp literal (not the integer ledger bound
 * that compaction.ts parses).
 */
function probePartitionStartFromBound(bound: string): Date {
    const match = /FROM \('([^']+)'\)/.exec(bound);
    if (match === null) {
        throw new Error(`unparseable node_probe partition bound: ${bound}`);
    }
    return parseTimestampBound(match[1]!);
}

/** Parse a Postgres timestamptz partition-bound literal like `2026-07-07 13:00:00+00` into a Date. */
function parseTimestampBound(literal: string): Date {
    let normalized = literal.trim().replace(' ', 'T');
    const offset = /([+-]\d{2})(:?\d{2})?$/.exec(normalized);
    if (offset !== null && offset[2] === undefined) {
        normalized = `${normalized}:00`; // "+00" -> "+00:00" for a valid ISO offset
    }
    const parsed = new Date(normalized);
    if (Number.isNaN(parsed.getTime())) {
        throw new Error(`unparseable timestamp partition bound: ${literal}`);
    }
    return parsed;
}
