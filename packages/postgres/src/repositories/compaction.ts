import { and, eq, gte, lt, max, min, sql, type SQL } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { VALIDATION_PARTITION_LEDGERS, validationPartitionEnd } from '../partitioning.ts';
import {
    collectorEvent,
    ledger,
    nodeProbeRollupDaily,
    nodeProbeRollupHourly,
    observerStatus,
    validationRollupDaily,
    validationRollupHourly,
} from '../schema/index.ts';

// Row and operation types
//
/** Outcome of one validation-compaction run, shaped for a single structured log line. */
export interface ValidationCompactionSummary {
    /** Distinct hours whose per-validator rollup rows were recomputed this run. */
    readonly hoursRecomputed: number;
    /** Distinct UTC days whose rollup rows were recomputed this run. */
    readonly daysRecomputed: number;
    /** Complete partitions dropped this run. */
    readonly partitionsDropped: number;
    /** Complete partitions left in place because DROP could not take its lock in time. */
    readonly partitionsSkippedOnLock: number;
    /** True when the recompute stage was skipped because the newest covered hour is already stored. */
    readonly recomputeSkipped: boolean;
    /**
     * True when partition drops were withheld this run because no ledger row anchors the oldest
     * partition, so no hour could be aggregated. Raw is retained (disk grows) rather than dropping
     * un-aggregated history, and it clears once the ledger-close stream recovers and coverage anchors again.
     */
    readonly dropsWithheldNoCoverage: boolean;
}

/** Row counts deleted by one ops-pruning run. */
export interface OpsPruneSummary {
    readonly collectorEventsDeleted: number;
    readonly observerStatusDeleted: number;
    readonly hourlyRollupsDeleted: number;
    readonly dailyRollupsDeleted: number;
    readonly probeHourlyRollupsDeleted: number;
    readonly probeDailyRollupsDeleted: number;
}

interface PartitionLayout {
    readonly name: string;
    readonly start: number;
}

interface Coverage {
    // Upper close-time frontier: hours with hourEnd <= this are fully covered. The hour containing it
    // is always excluded because that frontier hour is still being written.
    readonly upper: Date;
    // Lower close-time frontier: min close of the oldest present partition. The hour straddling it is
    // excluded because its earliest raw may already have been dropped.
    readonly lower: Date;
}

// Rollup grain. Fixed product decisions, never config: mixed-grain rows in one table would make
// history incomparable across time and deployments. Buckets are epoch-floored, which is identical to
// date_trunc over UTC hours and days while staying independent of the session timezone, and it lets a
// smoke test scale the whole clock down by editing these two values. Production values: 3600 and 86400.
const HOUR_BUCKET_SECONDS = 3600;
const DAY_BUCKET_SECONDS = 86400;

const MILLIS_PER_HOUR = HOUR_BUCKET_SECONDS * 1000;

// Write workflows and state transitions
//
/**
 * Recompute the per-validator hourly and daily validation rollups from still-present raw partitions,
 * then drop complete partitions beyond the retention window. Every stage is a replacement upsert or an
 * idempotent DROP, so re-running after a crash converges to the same state.
 *
 * Retention is counted in whole partitions. With P = {@link VALIDATION_PARTITION_LEDGERS} and
 * W = hotWindowLedgers, the newest partition is the active one being written and the rest are complete.
 * We keep the newest 2*(W/P) complete partitions, so raw retention oscillates between W and 2W ledgers,
 * which guarantees an hour is rolled up well before its partition can drop.
 *
 * That guarantee only holds while ledger close times anchor the coverage window. If the ledger-close
 * stream is down while the validations stream keeps writing, the oldest partition has raw rows but no
 * ledger row to date them, so no hour can be aggregated. Dropping on that tick would delete raw that was
 * never rolled up, so instead we withhold every drop and return early: partitions accumulate (disk grows
 * for the length of the ledger-stream outage) until the stream recovers, the recompute anchors timestamps
 * again, and normal dropping resumes. Un-aggregated history is never traded away to reclaim disk.
 */
export async function runValidationCompaction(
    db: Db,
    opts: { readonly hotWindowLedgers: number },
): Promise<ValidationCompactionSummary> {
    const partitions = await loadPartitionLayout(db);

    // Fewer than two partitions means nothing is complete yet: the sole partition is still active.
    if (partitions.length < 2) {
        return {
            hoursRecomputed: 0,
            daysRecomputed: 0,
            partitionsDropped: 0,
            partitionsSkippedOnLock: 0,
            recomputeSkipped: false,
            dropsWithheldNoCoverage: false,
        };
    }

    const oldestPresentStart = partitions[0]!.start;
    const activeStart = partitions[partitions.length - 1]!.start;

    const coverage = await loadCoverage(db, oldestPresentStart, activeStart);
    // No ledger row dates the oldest partition, so no hour can be aggregated this tick (the ledger-close
    // stream was down while validations kept writing). Withhold every drop and return before
    // dropExpiredPartitions: dropping now would delete raw that was never rolled up. Partitions accumulate
    // until the stream recovers and the recompute can anchor timestamps again, then normal dropping resumes.
    if (coverage === null) {
        return {
            hoursRecomputed: 0,
            daysRecomputed: 0,
            partitionsDropped: 0,
            partitionsSkippedOnLock: 0,
            recomputeSkipped: false,
            dropsWithheldNoCoverage: true,
        };
    }

    const recompute = await recomputeRollups(db, coverage, oldestPresentStart, activeStart);
    const drop = await dropExpiredPartitions(db, partitions, opts.hotWindowLedgers);

    return { ...recompute, ...drop, dropsWithheldNoCoverage: false };
}

/**
 * Bounded retention DELETEs for the small ops and rollup tables. Each is a single statement over the
 * table's BRIN time index; at 90-day scale these tables are small enough that no batching loop is
 * needed. dailyRetentionDays of 0 keeps the daily rollup forever, since it is the coarsest surviving
 * record of validator behavior.
 */
export async function pruneOps(
    db: Db,
    opts: {
        readonly opsRetentionDays: number;
        readonly hourlyRetentionDays: number;
        readonly dailyRetentionDays: number;
    },
): Promise<OpsPruneSummary> {
    const collectorEvents = await db
        .delete(collectorEvent)
        .where(lt(collectorEvent.observedAt, retentionCutoff(opts.opsRetentionDays)));
    const observerStatuses = await db
        .delete(observerStatus)
        .where(lt(observerStatus.observedAt, retentionCutoff(opts.opsRetentionDays)));
    const hourlyRollups = await db
        .delete(validationRollupHourly)
        .where(lt(validationRollupHourly.hourStart, retentionCutoff(opts.hourlyRetentionDays)));
    // Probe rollups reuse the existing hourly/daily retention knobs: nothing else deletes them, and the
    // 2-day hourly floor guarantees a day rolls to daily before its hourly rows prune.
    const probeHourlyRollups = await db
        .delete(nodeProbeRollupHourly)
        .where(lt(nodeProbeRollupHourly.hourStart, retentionCutoff(opts.hourlyRetentionDays)));

    // dailyRetentionDays of 0 keeps the daily rollup forever, so skip the delete entirely: a cutoff of
    // "older than now()" would otherwise wipe the whole table instead of keeping it.
    const dailyRollupsDeleted =
        opts.dailyRetentionDays > 0
            ? (
                  await db
                      .delete(validationRollupDaily)
                      .where(lt(validationRollupDaily.dayStart, retentionCutoff(opts.dailyRetentionDays)))
              ).rowCount ?? 0
            : 0;
    const probeDailyRollupsDeleted =
        opts.dailyRetentionDays > 0
            ? (
                  await db
                      .delete(nodeProbeRollupDaily)
                      .where(lt(nodeProbeRollupDaily.dayStart, retentionCutoff(opts.dailyRetentionDays)))
              ).rowCount ?? 0
            : 0;

    return {
        collectorEventsDeleted: collectorEvents.rowCount ?? 0,
        observerStatusDeleted: observerStatuses.rowCount ?? 0,
        hourlyRollupsDeleted: hourlyRollups.rowCount ?? 0,
        dailyRollupsDeleted,
        probeHourlyRollupsDeleted: probeHourlyRollups.rowCount ?? 0,
        probeDailyRollupsDeleted,
    };
}

// Private DB helpers
//
/**
 * Read the live partition layout from the catalog. The aligned start is parsed from the partition
 * bound expression rather than the name, so the layout stays correct even if a name were ever renamed.
 */
async function loadPartitionLayout(db: Db): Promise<readonly PartitionLayout[]> {
    const res = await db.execute(
        sql`select c.relname as name, pg_get_expr(c.relpartbound, c.oid) as bound
            from pg_inherits i
            join pg_class c on c.oid = i.inhrelid
            join pg_class p on p.oid = i.inhparent
            where p.relname = 'validation'`,
    );
    const rows = res.rows as unknown as ReadonlyArray<{ name: string; bound: string }>;
    return rows
        .map((row) => ({ name: row.name, start: partitionStartFromBound(row.bound) }))
        .sort((a, b) => a.start - b.start);
}

/**
 * Establish the covered close-time window. coverageUpper is the min close of the active partition: the
 * frontier where writing is still happening. When the active partition holds no ledger rows yet, the
 * frontier collapses to the newest complete close; the hour containing that close is still excluded by
 * the hourEnd <= coverageUpper test, so no partial hour leaks in. coverageLower is the min close of the
 * oldest present partition. Returns null when there are no ledger rows to anchor either frontier.
 */
async function loadCoverage(db: Db, oldestPresentStart: number, activeStart: number): Promise<Coverage | null> {
    const activeEnd = validationPartitionEnd(activeStart);
    const oldestEnd = validationPartitionEnd(oldestPresentStart);

    const activeMin = await boundedCloseTime(db, activeStart, activeEnd, min);
    const completeMax = await boundedCloseTime(db, oldestPresentStart, activeStart, max);
    const oldestMin = await boundedCloseTime(db, oldestPresentStart, oldestEnd, min);

    const upper = activeMin ?? completeMax;
    if (upper === null || oldestMin === null) return null;

    return { upper, lower: oldestMin };
}

// close_time is a mode:'date' timestamptz column, so drizzle's min/max decode through the column and
// return a Date (or null over an empty index range), matching the frontier the Coverage window needs.
async function boundedCloseTime(
    db: Db,
    fromLedgerIndex: number,
    toLedgerIndex: number,
    aggregate: typeof min | typeof max,
): Promise<Date | null> {
    const [row] = await db
        .select({ value: aggregate(ledger.closeTime) })
        .from(ledger)
        .where(and(gte(ledger.ledgerIndex, fromLedgerIndex), lt(ledger.ledgerIndex, toLedgerIndex)));
    return row?.value ?? null;
}

/**
 * Recompute every fully covered hour and every complete day within one transaction so a crash never
 * leaves the daily rollup out of step with the hourly rollup it is derived from.
 *
 * Buckets are epoch-floored on both sides (SQL and JS), so the boundaries agree regardless of the
 * session timezone.
 */
async function recomputeRollups(
    db: Db,
    coverage: Coverage,
    oldestPresentStart: number,
    activeStart: number,
): Promise<{ hoursRecomputed: number; daysRecomputed: number; recomputeSkipped: boolean }> {
    const firstCoveredHour = ceilToHourUtc(coverage.lower);
    const lastCoveredHour = new Date(floorToHourUtc(coverage.upper).getTime() - MILLIS_PER_HOUR);

    // No whole hour fits between the frontiers yet (e.g. the observer's first sliver): nothing to do.
    if (firstCoveredHour.getTime() > lastCoveredHour.getTime()) {
        return { hoursRecomputed: 0, daysRecomputed: 0, recomputeSkipped: false };
    }

    // Cheap idle-tick skip. Coverage only advances when a partition completes (roughly every half hour),
    // but the scheduler ticks every five minutes. If the newest covered hour already has a row, no new
    // hour has been covered since the last recompute, so skip the whole aggregate scan. Late raw landing
    // in a still-present partition is picked up on the next coverage advance, before its partition drops.
    if (await hourAlreadyStored(db, lastCoveredHour)) {
        return { hoursRecomputed: 0, daysRecomputed: 0, recomputeSkipped: true };
    }

    const coveredEnd = new Date(lastCoveredHour.getTime() + MILLIS_PER_HOUR);

    return db.transaction(async (tx) => {
        const hoursRecomputed = await upsertHourlyRollups(tx, {
            oldestPresentStart,
            activeStart,
            firstCoveredHour,
            lastCoveredHour,
            coveredEnd,
        });
        const daysRecomputed = await upsertDailyRollups(tx, {
            firstCoveredHour,
            lastCoveredHour,
            coverageUpper: coverage.upper,
        });
        return { hoursRecomputed, daysRecomputed, recomputeSkipped: false };
    });
}

async function hourAlreadyStored(db: Db, hourStart: Date): Promise<boolean> {
    const rows = await db
        .select({ hourStart: validationRollupHourly.hourStart })
        .from(validationRollupHourly)
        .where(eq(validationRollupHourly.hourStart, hourStart))
        .limit(1);
    return rows.length > 0;
}

/**
 * Replacement upsert of the per-validator hourly rollup. The raw scan is bounded to ledger indexes below
 * the active partition and to the covered hour range, so it never reads the partition still being written.
 * Arrival deltas are only meaningful for full validations with a matched ledger; a full validation with
 * no matching ledger row counts as arr_unknown. ledgers_observed is the per-hour ledger count denormalized
 * onto every validator row of that hour.
 */
async function upsertHourlyRollups(
    db: Db,
    args: {
        readonly oldestPresentStart: number;
        readonly activeStart: number;
        readonly firstCoveredHour: Date;
        readonly lastCoveredHour: Date;
        readonly coveredEnd: Date;
    },
): Promise<number> {
    const res = await db.execute(
        sql`insert into validation_rollup_hourly (
                validator_master_key, hour_start,
                signed_full, signed_partial, divergent, ledgers_observed,
                arr_lt_500ms, arr_lt_1s, arr_lt_2s, arr_lt_4s, arr_lt_8s, arr_lt_30s, arr_gte_30s, arr_unknown
            )
            with per_hour_ledgers as (
                select to_timestamp(floor(extract(epoch from close_time) / ${HOUR_BUCKET_SECONDS}) * ${HOUR_BUCKET_SECONDS}) as hour_start,
                    count(*)::int as ledgers_observed
                from ledger
                where ledger_index < ${args.activeStart}
                    and close_time >= ${args.firstCoveredHour} and close_time < ${args.coveredEnd}
                group by 1
            ),
            per_validator as (
                select
                    v.validator_master_key as validator_master_key,
                    to_timestamp(floor(extract(epoch from coalesce(l.close_time, v.arrival_time)) / ${HOUR_BUCKET_SECONDS}) * ${HOUR_BUCKET_SECONDS}) as hour_start,
                    count(*) filter (where v.status = 'full')::int as signed_full,
                    count(*) filter (where v.status = 'partial')::int as signed_partial,
                    count(*) filter (where l.close_time is not null and v.ledger_hash <> l.ledger_hash)::int as divergent,
                    count(*) filter (where v.status = 'full' and l.close_time is not null
                        and extract(epoch from (v.arrival_time - l.close_time)) < 0.5)::int as arr_lt_500ms,
                    count(*) filter (where v.status = 'full' and l.close_time is not null
                        and extract(epoch from (v.arrival_time - l.close_time)) >= 0.5
                        and extract(epoch from (v.arrival_time - l.close_time)) < 1)::int as arr_lt_1s,
                    count(*) filter (where v.status = 'full' and l.close_time is not null
                        and extract(epoch from (v.arrival_time - l.close_time)) >= 1
                        and extract(epoch from (v.arrival_time - l.close_time)) < 2)::int as arr_lt_2s,
                    count(*) filter (where v.status = 'full' and l.close_time is not null
                        and extract(epoch from (v.arrival_time - l.close_time)) >= 2
                        and extract(epoch from (v.arrival_time - l.close_time)) < 4)::int as arr_lt_4s,
                    count(*) filter (where v.status = 'full' and l.close_time is not null
                        and extract(epoch from (v.arrival_time - l.close_time)) >= 4
                        and extract(epoch from (v.arrival_time - l.close_time)) < 8)::int as arr_lt_8s,
                    count(*) filter (where v.status = 'full' and l.close_time is not null
                        and extract(epoch from (v.arrival_time - l.close_time)) >= 8
                        and extract(epoch from (v.arrival_time - l.close_time)) < 30)::int as arr_lt_30s,
                    count(*) filter (where v.status = 'full' and l.close_time is not null
                        and extract(epoch from (v.arrival_time - l.close_time)) >= 30)::int as arr_gte_30s,
                    count(*) filter (where v.status = 'full' and l.close_time is null)::int as arr_unknown
                from validation v
                left join ledger l on l.ledger_index = v.ledger_index
                where v.ledger_index >= ${args.oldestPresentStart} and v.ledger_index < ${args.activeStart}
                    and coalesce(l.close_time, v.arrival_time) >= ${args.firstCoveredHour}
                    and coalesce(l.close_time, v.arrival_time) < ${args.coveredEnd}
                group by 1, 2
            )
            select
                pv.validator_master_key, pv.hour_start,
                pv.signed_full, pv.signed_partial, pv.divergent, coalesce(phl.ledgers_observed, 0),
                pv.arr_lt_500ms, pv.arr_lt_1s, pv.arr_lt_2s, pv.arr_lt_4s, pv.arr_lt_8s, pv.arr_lt_30s, pv.arr_gte_30s, pv.arr_unknown
            from per_validator pv
            left join per_hour_ledgers phl on phl.hour_start = pv.hour_start
            on conflict (validator_master_key, hour_start) do update set
                signed_full = excluded.signed_full,
                signed_partial = excluded.signed_partial,
                divergent = excluded.divergent,
                ledgers_observed = excluded.ledgers_observed,
                arr_lt_500ms = excluded.arr_lt_500ms,
                arr_lt_1s = excluded.arr_lt_1s,
                arr_lt_2s = excluded.arr_lt_2s,
                arr_lt_4s = excluded.arr_lt_4s,
                arr_lt_8s = excluded.arr_lt_8s,
                arr_lt_30s = excluded.arr_lt_30s,
                arr_gte_30s = excluded.arr_gte_30s,
                arr_unknown = excluded.arr_unknown
            returning hour_start`,
    );
    return distinctCount(res.rows, 'hour_start');
}

/**
 * Replacement upsert of the daily rollup, summed from the hourly rollup rather than raw. Hourly outlives
 * raw, so a day stays recomputable long after its partitions drop. Only whole UTC days whose end is at or
 * below coverageUpper are written, so an in-progress day never produces a premature row.
 */
async function upsertDailyRollups(
    db: Db,
    args: { readonly firstCoveredHour: Date; readonly lastCoveredHour: Date; readonly coverageUpper: Date },
): Promise<number> {
    const res = await db.execute(
        sql`with target_days as (
                select distinct to_timestamp(floor(extract(epoch from gs) / ${DAY_BUCKET_SECONDS}) * ${DAY_BUCKET_SECONDS}) as day_start
                from generate_series(${args.firstCoveredHour}::timestamptz, ${args.lastCoveredHour}::timestamptz, make_interval(secs => ${HOUR_BUCKET_SECONDS})) as gs
            )
            insert into validation_rollup_daily (
                validator_master_key, day_start,
                signed_full, signed_partial, divergent, ledgers_observed,
                arr_lt_500ms, arr_lt_1s, arr_lt_2s, arr_lt_4s, arr_lt_8s, arr_lt_30s, arr_gte_30s, arr_unknown
            )
            select
                h.validator_master_key,
                to_timestamp(floor(extract(epoch from h.hour_start) / ${DAY_BUCKET_SECONDS}) * ${DAY_BUCKET_SECONDS}) as day_start,
                sum(h.signed_full)::int, sum(h.signed_partial)::int, sum(h.divergent)::int, sum(h.ledgers_observed)::int,
                sum(h.arr_lt_500ms)::int, sum(h.arr_lt_1s)::int, sum(h.arr_lt_2s)::int, sum(h.arr_lt_4s)::int,
                sum(h.arr_lt_8s)::int, sum(h.arr_lt_30s)::int, sum(h.arr_gte_30s)::int, sum(h.arr_unknown)::int
            from validation_rollup_hourly h
            join target_days td
                on to_timestamp(floor(extract(epoch from h.hour_start) / ${DAY_BUCKET_SECONDS}) * ${DAY_BUCKET_SECONDS}) = td.day_start
            where td.day_start + make_interval(secs => ${DAY_BUCKET_SECONDS}) <= ${args.coverageUpper}
            group by h.validator_master_key, 2
            on conflict (validator_master_key, day_start) do update set
                signed_full = excluded.signed_full,
                signed_partial = excluded.signed_partial,
                divergent = excluded.divergent,
                ledgers_observed = excluded.ledgers_observed,
                arr_lt_500ms = excluded.arr_lt_500ms,
                arr_lt_1s = excluded.arr_lt_1s,
                arr_lt_2s = excluded.arr_lt_2s,
                arr_lt_4s = excluded.arr_lt_4s,
                arr_lt_8s = excluded.arr_lt_8s,
                arr_lt_30s = excluded.arr_lt_30s,
                arr_gte_30s = excluded.arr_gte_30s,
                arr_unknown = excluded.arr_unknown
            returning day_start`,
    );
    return distinctCount(res.rows, 'day_start');
}

/**
 * Drop complete partitions beyond keepCount = 2*(W/P), oldest first. Each DROP runs in its own
 * transaction with a short lock_timeout: DROP briefly takes ACCESS EXCLUSIVE on the parent, which stalls
 * concurrent inserts for a moment, and lock_timeout bounds that stall so a busy writer cannot make the
 * scheduler tick hang. On a lock timeout we count the skip and stop, because dropping out of oldest-first
 * order could strand a still-needed partition behind a dropped newer one; the next run retries.
 */
async function dropExpiredPartitions(
    db: Db,
    partitions: readonly PartitionLayout[],
    hotWindowLedgers: number,
): Promise<{ partitionsDropped: number; partitionsSkippedOnLock: number }> {
    const keepCount = 2 * (hotWindowLedgers / VALIDATION_PARTITION_LEDGERS);
    // The newest partition is active; the rest are complete. Keep the newest keepCount complete ones.
    const completeCount = partitions.length - 1;
    const dropCount = completeCount - keepCount;
    if (dropCount <= 0) return { partitionsDropped: 0, partitionsSkippedOnLock: 0 };

    let partitionsDropped = 0;
    let partitionsSkippedOnLock = 0;
    for (const partition of partitions.slice(0, dropCount)) {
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
// Retention boundary evaluated against the DB clock (now()), not the app clock, so pruning stays correct
// regardless of app/DB skew. The days count is the only bound value; the rest is a fixed fragment.
function retentionCutoff(days: number): SQL {
    return sql`now() - make_interval(days => ${days})`;
}

/** Parse the aligned start ledger index from a partition's `FOR VALUES FROM (...) TO (...)` bound. */
function partitionStartFromBound(bound: string): number {
    const match = /FROM \('?(-?\d+)'?\)/.exec(bound);
    if (match === null) {
        throw new Error(`unparseable validation partition bound: ${bound}`);
    }
    return Number(match[1]);
}

/** Smallest hour-bucket boundary at or after the given instant. */
function ceilToHourUtc(d: Date): Date {
    const floor = floorToHourUtc(d);
    return floor.getTime() < d.getTime() ? new Date(floor.getTime() + MILLIS_PER_HOUR) : floor;
}

/** Largest hour-bucket boundary at or before the given instant, epoch-floored to match the SQL side. */
function floorToHourUtc(d: Date): Date {
    return new Date(Math.floor(d.getTime() / MILLIS_PER_HOUR) * MILLIS_PER_HOUR);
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
