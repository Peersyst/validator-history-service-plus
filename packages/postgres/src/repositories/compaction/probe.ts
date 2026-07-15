import { sql } from 'drizzle-orm';
import type { Db } from '../../db.ts';
import { probePartitionStart, retainedRawLowerBound } from '../../probe-partitioning.ts';
import { probeResultRollupColumnByResult, probeResults } from '../../schema/nodes.ts';
import { isLockTimeoutError } from './lock-timeout.ts';
import { distinctCount } from './rollup-count.ts';
import { DAY_BUCKET_SECONDS, HOUR_BUCKET_SECONDS, loadPartitionLayout } from '../partitions.ts';

// Row and operation types
//
/** Outcome of one probe-compaction run, shaped for a single structured log line. */
export interface ProbeCompactionSummary {
    /** Distinct hours whose per-node rollup rows were recomputed this run. */
    readonly hoursRecomputed: number;
    /** Distinct UTC days whose rollup rows were recomputed this run. */
    readonly daysRecomputed: number;
    /** Complete raw partitions dropped this run. */
    readonly partitionsDropped: number;
    /** Complete raw partitions left in place because DROP could not take its lock in time. */
    readonly partitionsSkippedOnLock: number;
}

interface ProbePartition {
    readonly name: string;
    readonly start: Date;
}

/** Process-local probe rollup progress and dirtied raw hours, owned by one Postgres store. */
export interface ProbeRollupRuntimeState {
    readonly dirtyHourVersions: Map<number, number>;
    lastAggregateUpperMs: number | null;
    lastCompleteDayUpperMs: number | null;
}

interface ProbeRollupSelection {
    readonly hours: readonly Date[];
    readonly days: readonly Date[];
    readonly dirtyVersions: ReadonlyMap<number, number>;
}

const MILLIS_PER_DAY = DAY_BUCKET_SECONDS * 1000;

// Result-count classification, derived once from the exhaustive ProbeResult -> rollup-column mapping so a
// new probe result cannot be stored in raw node_probe rows yet omitted from any stage of the
// raw -> hourly -> daily rollup path: adding a result to the domain union forces a mapping entry
// (satisfies Record<ProbeResult, string>), which then flows into the inserted column lists, the hourly
// counting filters, the daily sum expressions, and every conflict-update assignment below. These are
// always the trailing columns of each rollup, after the success-only RTT histogram and sum_rtt_ms, which
// are not one-per-result and are derived from their own source array below. The mapping order fixes the
// emitted column order and matches `probeResults`, so the insert column list, the select expressions, and
// the update assignments align.
const resultCountColumns = probeResults.map((result) => probeResultRollupColumnByResult[result]);

// The count columns are interpolated as raw SQL identifiers below. They come from a trusted in-repo mapping,
// but validate the identifier shape at module load so a malformed mapping entry fails loudly here instead of
// emitting broken or unsafe SQL.
for (const column of resultCountColumns) {
    if (!/^[a-z_][a-z0-9_]*$/.test(column)) {
        throw new Error(`unsafe probe rollup count column identifier: ${column}`);
    }
}

const probeResultCountColumnList = sql.raw(resultCountColumns.join(', '));
const probeResultCountFilters = sql.raw(
    probeResults.map((result) => `count(*) filter (where result = '${result}')::int`).join(',\n                '),
);
const probeResultCountDailySums = sql.raw(resultCountColumns.map((column) => `sum(h.${column})::int`).join(', '));
const probeResultCountConflictAssignments = sql.raw(
    resultCountColumns.map((column) => `${column} = excluded.${column}`).join(',\n                '),
);

// Success-only RTT histogram buckets plus sum_rtt_ms, in persisted column order. One source array derives
// the insert column lists, the daily sums, and the conflict assignments, so a bucket add or rename cannot
// silently write counts into the wrong column. The hourly `count(*) filter (... rtt_ms ...)` selects stay
// hand-written below because the bucket bounds are real logic worth keeping visible.
const rttHistogramColumns = [
    'rtt_lt_10ms',
    'rtt_lt_25ms',
    'rtt_lt_50ms',
    'rtt_lt_100ms',
    'rtt_lt_250ms',
    'rtt_lt_500ms',
    'rtt_lt_1s',
    'rtt_gte_1s',
    'sum_rtt_ms',
] as const;

const rttHistogramColumnList = sql.raw(rttHistogramColumns.join(', '));
const rttHistogramDailySums = sql.raw(
    rttHistogramColumns.map((column) => `sum(h.${column})::${column === 'sum_rtt_ms' ? 'bigint' : 'int'}`).join(', '),
);
const rttHistogramConflictAssignments = sql.raw(
    rttHistogramColumns.map((column) => `${column} = excluded.${column}`).join(',\n                '),
);

// Write workflows and state transitions
//
/**
 * Recompute the per-node hourly and daily probe rollups from still-present raw partitions, then drop
 * complete partitions beyond the retained-raw boundary. Time-based twin of runValidationCompaction:
 * node_probe partitions on wall-clock `observed_at`, so hours date themselves (no ledger coverage
 * anchoring needed).
 *
 * Aggregate covers hours fully beyond the hot window (`hour_end <= now - hotWindowMs`). The first run
 * discovers actual raw partition starts, so an observer that starts at 10:29 still rolls the 10:00 hour
 * instead of beginning at 11:00. Store-backed runs then rebuild only newly completed or dirtied hours.
 * Direct repository calls without runtime state retain the full recompute behavior. Every write is a full
 * recompute-and-replace upsert, so a crash between the upsert and a DROP lets the re-run recompute from raw
 * and overwrite (never `onConflictDoNothing` loss). Raw retention keeps PROBE_RAW_BUFFER_PARTITIONS complete,
 * immutable partitions behind the writable frontier before dropping older ones. Normal persistence cannot
 * target those buffer partitions, so the buffer separates in-flight writes from the drop boundary.
 */
export async function runProbeCompaction(
    db: Db,
    opts: {
        readonly hotWindowMs: number;
        readonly now: Date;
        readonly confirmedPartitions?: Set<string> | undefined;
        readonly runtimeState?: ProbeRollupRuntimeState | undefined;
    },
): Promise<ProbeCompactionSummary> {
    const partitions = await loadProbePartitionLayout(db);
    if (partitions.length === 0) {
        return { hoursRecomputed: 0, daysRecomputed: 0, partitionsDropped: 0, partitionsSkippedOnLock: 0 };
    }

    const aggregateCutoff = new Date(opts.now.getTime() - opts.hotWindowMs);
    // Exclusive upper hour: hours with start < this are complete AND fully beyond the hot window.
    const aggregateUpper = probePartitionStart(aggregateCutoff);
    const completeDayUpper = new Date(Math.floor(aggregateCutoff.getTime() / MILLIS_PER_DAY) * MILLIS_PER_DAY);
    const selection = selectProbeRollups(partitions, aggregateUpper, completeDayUpper, opts.runtimeState);

    let hoursRecomputed = 0;
    let daysRecomputed = 0;
    if (selection.hours.length > 0 || selection.days.length > 0) {
        const rolled = await db.transaction(async (tx) => {
            const hours = selection.hours.length === 0 ? 0 : await upsertProbeHourlyRollups(tx, selection.hours);
            const days = selection.days.length === 0 ? 0 : await upsertProbeDailyRollups(tx, selection.days);
            return { hours, days };
        });
        hoursRecomputed = rolled.hours;
        daysRecomputed = rolled.days;
    }

    const drop = await dropExpiredProbePartitions(
        db,
        partitions,
        retainedRawLowerBound(opts.now, opts.hotWindowMs),
        opts.confirmedPartitions,
        opts.runtimeState?.dirtyHourVersions,
    );
    if (opts.runtimeState !== undefined) {
        opts.runtimeState.lastAggregateUpperMs = aggregateUpper.getTime();
        opts.runtimeState.lastCompleteDayUpperMs = completeDayUpper.getTime();
        for (const [start, version] of selection.dirtyVersions) {
            if (opts.runtimeState.dirtyHourVersions.get(start) === version) {
                opts.runtimeState.dirtyHourVersions.delete(start);
            }
        }
    }
    return { hoursRecomputed, daysRecomputed, ...drop };
}

// Private DB helpers
//
/**
 * Read the live node_probe partition layout from the catalog, oldest start first. The bound is parsed
 * by its own timestamp parser, not the integer ledger-bound parser compaction.ts uses.
 */
async function loadProbePartitionLayout(db: Db): Promise<readonly ProbePartition[]> {
    const partitions = await loadPartitionLayout(db, 'node_probe', probePartitionStartFromBound);
    return [...partitions].sort((a, b) => a.start.getTime() - b.start.getTime());
}

function selectProbeRollups(
    partitions: readonly ProbePartition[],
    aggregateUpper: Date,
    completeDayUpper: Date,
    runtimeState: ProbeRollupRuntimeState | undefined,
): ProbeRollupSelection {
    const aggregateUpperMs = aggregateUpper.getTime();
    const completeDayUpperMs = completeDayUpper.getTime();
    if (runtimeState === undefined || runtimeState.lastAggregateUpperMs === null) {
        const hours = partitions.flatMap((partition) =>
            partition.start.getTime() < aggregateUpperMs ? [partition.start] : [],
        );
        const selectedStarts = new Set(hours.map((hour) => hour.getTime()));
        const dirtyVersions = new Map<number, number>();
        for (const [start, version] of runtimeState?.dirtyHourVersions ?? []) {
            if (selectedStarts.has(start)) dirtyVersions.set(start, version);
        }
        return {
            hours,
            days: daysForHours(hours, completeDayUpperMs),
            dirtyVersions,
        };
    }

    const presentStarts = new Set(partitions.map((partition) => partition.start.getTime()));
    const targetStarts = new Set<number>();
    const dirtyVersions = new Map<number, number>();
    if (aggregateUpperMs < runtimeState.lastAggregateUpperMs) {
        for (const start of presentStarts) {
            if (start < aggregateUpperMs) targetStarts.add(start);
        }
    } else {
        for (const start of presentStarts) {
            if (start >= runtimeState.lastAggregateUpperMs && start < aggregateUpperMs) targetStarts.add(start);
        }
    }
    for (const [start, version] of runtimeState.dirtyHourVersions) {
        if (start < aggregateUpperMs && presentStarts.has(start)) {
            targetStarts.add(start);
            dirtyVersions.set(start, version);
        }
    }
    const hours = [...targetStarts].sort((a, b) => a - b).map((start) => new Date(start));
    const dayStarts = new Set(daysForHours(hours, completeDayUpperMs).map((day) => day.getTime()));
    if (runtimeState.lastCompleteDayUpperMs !== null && completeDayUpperMs >= runtimeState.lastCompleteDayUpperMs) {
        for (let start = runtimeState.lastCompleteDayUpperMs; start < completeDayUpperMs; start += MILLIS_PER_DAY) {
            dayStarts.add(start);
        }
    }
    return {
        hours,
        days: [...dayStarts].sort((a, b) => a - b).map((start) => new Date(start)),
        dirtyVersions,
    };
}

function daysForHours(hours: readonly Date[], completeDayUpperMs: number): Date[] {
    const starts = new Set<number>();
    for (const hour of hours) {
        const start = Math.floor(hour.getTime() / MILLIS_PER_DAY) * MILLIS_PER_DAY;
        if (start < completeDayUpperMs) starts.add(start);
    }
    return [...starts].sort((a, b) => a - b).map((start) => new Date(start));
}

/** Replacement upsert of the per-node hourly rollup for the selected raw hours. */
async function upsertProbeHourlyRollups(db: Db, hourStarts: readonly Date[]): Promise<number> {
    const targetHours = sql.join(
        hourStarts.map((hourStart) => sql`(${hourStart}::timestamptz)`),
        sql`, `,
    );
    const res = await db.execute(
        sql`with target_hours(hour_start) as (values ${targetHours})
            insert into node_probe_rollup_hourly (
                node_public_key, hour_start,
                ${rttHistogramColumnList}, ${probeResultCountColumnList}
            )
            select
                p.node_public_key,
                t.hour_start,
                count(*) filter (where p.result = 'success' and p.rtt_ms < 10)::int,
                count(*) filter (where p.result = 'success' and p.rtt_ms >= 10 and p.rtt_ms < 25)::int,
                count(*) filter (where p.result = 'success' and p.rtt_ms >= 25 and p.rtt_ms < 50)::int,
                count(*) filter (where p.result = 'success' and p.rtt_ms >= 50 and p.rtt_ms < 100)::int,
                count(*) filter (where p.result = 'success' and p.rtt_ms >= 100 and p.rtt_ms < 250)::int,
                count(*) filter (where p.result = 'success' and p.rtt_ms >= 250 and p.rtt_ms < 500)::int,
                count(*) filter (where p.result = 'success' and p.rtt_ms >= 500 and p.rtt_ms < 1000)::int,
                count(*) filter (where p.result = 'success' and p.rtt_ms >= 1000)::int,
                coalesce(sum(p.rtt_ms) filter (where p.result = 'success'), 0)::bigint,
                ${probeResultCountFilters}
            from target_hours t
            join node_probe p
                on p.observed_at >= t.hour_start
                and p.observed_at < t.hour_start + make_interval(secs => ${HOUR_BUCKET_SECONDS})
            group by p.node_public_key, t.hour_start
            on conflict (node_public_key, hour_start) do update set
                ${rttHistogramConflictAssignments},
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
async function upsertProbeDailyRollups(db: Db, dayStarts: readonly Date[]): Promise<number> {
    const targetDays = sql.join(
        dayStarts.map((dayStart) => sql`(${dayStart}::timestamptz)`),
        sql`, `,
    );
    const res = await db.execute(
        sql`with target_days(day_start) as (values ${targetDays})
            insert into node_probe_rollup_daily (
                node_public_key, day_start,
                ${rttHistogramColumnList}, ${probeResultCountColumnList}
            )
            select
                h.node_public_key,
                td.day_start,
                ${rttHistogramDailySums}, ${probeResultCountDailySums}
            from node_probe_rollup_hourly h
            join target_days td
                on h.hour_start >= td.day_start
                and h.hour_start < td.day_start + make_interval(secs => ${DAY_BUCKET_SECONDS})
            group by h.node_public_key, td.day_start
            on conflict (node_public_key, day_start) do update set
                ${rttHistogramConflictAssignments},
                ${probeResultCountConflictAssignments}
            returning day_start`,
    );
    return distinctCount(res.rows, 'day_start');
}

/**
 * Drop complete partitions whose start is strictly older than the retained-raw boundary, oldest first.
 * Each DROP runs in its own transaction with a short lock_timeout, since DROP briefly takes ACCESS
 * EXCLUSIVE on the parent. On a lock timeout the skip is counted and the loop stops, because dropping out
 * of oldest-first order could strand a still-needed partition behind a dropped newer one. The next run retries.
 */
async function dropExpiredProbePartitions(
    db: Db,
    partitions: readonly ProbePartition[],
    dropBound: Date,
    confirmedPartitions: Set<string> | undefined,
    dirtyHourVersions: Map<number, number> | undefined,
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
                await tx.execute(
                    sql`drop table if exists ${sql.identifier('public')}.${sql.identifier(partition.name)}`,
                );
            });
            confirmedPartitions?.delete(partition.name);
            dirtyHourVersions?.delete(partition.start.getTime());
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
    const timestampLiteral = match?.[1];
    if (timestampLiteral === undefined) {
        throw new Error(`unparseable node_probe partition bound: ${bound}`);
    }
    return parseTimestampBound(timestampLiteral);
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
