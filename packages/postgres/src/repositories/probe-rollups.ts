import { sql } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { probePartitionStart, retainedRawLowerBound } from '../probe-partitioning.ts';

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
        const res = await tx.execute(
            sql`select c.relname as name, pg_get_expr(c.relpartbound, c.oid) as bound
                from pg_inherits i
                join pg_class c on c.oid = i.inhrelid
                join pg_class p on p.oid = i.inhparent
                where p.relname = 'node_probe'`,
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
                sum_rtt_ms, success_count, timeout_count, connect_failed_count, handshake_failed_count, identity_mismatch_count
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
                count(*) filter (where result = 'success')::int,
                count(*) filter (where result = 'timeout')::int,
                count(*) filter (where result = 'connect_failed')::int,
                count(*) filter (where result = 'handshake_failed')::int,
                count(*) filter (where result = 'identity_mismatch')::int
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
                success_count = excluded.success_count,
                timeout_count = excluded.timeout_count,
                connect_failed_count = excluded.connect_failed_count,
                handshake_failed_count = excluded.handshake_failed_count,
                identity_mismatch_count = excluded.identity_mismatch_count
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
                sum_rtt_ms, success_count, timeout_count, connect_failed_count, handshake_failed_count, identity_mismatch_count
            )
            select
                h.node_public_key,
                to_timestamp(floor(extract(epoch from h.hour_start) / ${DAY_BUCKET_SECONDS}) * ${DAY_BUCKET_SECONDS}) as day_start,
                sum(h.rtt_lt_10ms)::int, sum(h.rtt_lt_25ms)::int, sum(h.rtt_lt_50ms)::int, sum(h.rtt_lt_100ms)::int,
                sum(h.rtt_lt_250ms)::int, sum(h.rtt_lt_500ms)::int, sum(h.rtt_lt_1s)::int, sum(h.rtt_gte_1s)::int,
                sum(h.sum_rtt_ms)::bigint, sum(h.success_count)::int, sum(h.timeout_count)::int,
                sum(h.connect_failed_count)::int, sum(h.handshake_failed_count)::int, sum(h.identity_mismatch_count)::int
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
                success_count = excluded.success_count,
                timeout_count = excluded.timeout_count,
                connect_failed_count = excluded.connect_failed_count,
                handshake_failed_count = excluded.handshake_failed_count,
                identity_mismatch_count = excluded.identity_mismatch_count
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
                await tx.execute(sql.raw(`drop table if exists "${partition.name}"`));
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

function isLockTimeoutError(err: unknown): boolean {
    let cursor: unknown = err;
    while (cursor != null && typeof cursor === 'object') {
        if ((cursor as { code?: unknown }).code === '55P03') return true;
        cursor = (cursor as { cause?: unknown }).cause;
    }
    return false;
}

function distinctCount(rows: readonly unknown[], key: string): number {
    const seen = new Set<string>();
    for (const row of rows) {
        seen.add(String((row as Record<string, unknown>)[key]));
    }
    return seen.size;
}
