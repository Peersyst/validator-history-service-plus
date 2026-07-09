import { Result, parseLedgerIndex, type LedgerIndex } from '@vhs-plus/domain';
import { and, gte, lt, max, min, sql } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { distinctCount, isLockTimeoutError } from './compaction-helpers.ts';
import { VALIDATION_PARTITION_LEDGERS, validationPartitionEnd } from '../partitioning.ts';
import { ledger, validation, validationRollupDaily, validationRollupHourly } from '../schema/index.ts';
import {
    acquireValidationRetentionExclusiveLock,
    advanceValidationRawFloor,
    loadValidationRawFloor,
} from './validation-retention.ts';

// Row and operation types
//
interface ValidationCompactionCounters {
    /** Distinct hours whose per-validator rollup rows were recomputed this run. */
    readonly hoursRecomputed: number;
    /** Distinct UTC days whose rollup rows were recomputed this run. */
    readonly daysRecomputed: number;
    /** Complete partitions dropped this run. */
    readonly partitionsDropped: number;
    /** Complete partitions left in place because DROP could not take its lock in time. */
    readonly partitionsSkippedOnLock: number;
    /**
     * True when partition drops were withheld because the oldest complete partition has no raw or
     * canonical-ledger fact from which exact missing indexes can be enumerated safely.
     */
    readonly dropsWithheldNoCoverage: boolean;
}

/** Outcome of one validation-compaction run, including bounded exact gaps when backfill is required. */
export type ValidationCompactionSummary =
    | (ValidationCompactionCounters & { readonly kind: 'complete' })
    | (ValidationCompactionCounters & { readonly kind: 'unl_coverage_required' })
    | (ValidationCompactionCounters & {
          readonly kind: 'ledger_backfill_required';
          readonly missingLedgerIndexCount: number;
          readonly missingLedgerIndexes: readonly LedgerIndex[];
      });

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

interface CoveredHourRange {
    readonly first: Date;
    readonly end: Date;
}

// Rollup grain. Fixed product decisions, never config: mixed-grain rows in one table would make
// history incomparable across time and deployments. Buckets are epoch-floored, which is identical to
// date_trunc over UTC hours and days while staying independent of the session timezone, and it lets a
// smoke test scale the whole clock down by editing these two values. Production values: 3600 and 86400.
const HOUR_BUCKET_SECONDS = 3600;
const DAY_BUCKET_SECONDS = 86400;

const MILLIS_PER_HOUR = HOUR_BUCKET_SECONDS * 1000;
const MILLIS_PER_DAY = DAY_BUCKET_SECONDS * 1000;
const MAX_REPORTED_MISSING_LEDGER_INDEXES = 100;

// Write workflows and state transitions
//
/**
 * Recompute the per-validator hourly and daily validation rollups from still-present raw partitions,
 * then drop complete partitions beyond the retention window. Every stage is a replacement rebuild or an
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
    return db.transaction(async (tx) => {
        await acquireValidationRetentionExclusiveLock(tx);
        // READ COMMITTED takes a fresh snapshot after the advisory fence has waited for prior validation
        // writers. SHARE locks then freeze every external evidence table until rollup, DROP, and floor commit.
        await tx.execute(sql`lock table
            public.ledger,
            public.unl_list,
            public.unl_list_entry,
            public.negative_unl
            in share mode`);
        const rawFloorLedgerIndex = await loadValidationRawFloor(tx);
        const partitions = await loadPartitionLayout(tx);

        // Fewer than two partitions means nothing is complete yet: the sole partition is still active.
        if (partitions.length < 2) {
            return emptyCompleteSummary(false);
        }

        const [oldestPartition] = partitions;
        const activePartition = partitions.at(-1);
        if (oldestPartition === undefined || activePartition === undefined) {
            throw new Error('validation partition layout unexpectedly empty after length check');
        }
        const oldestPresentStart = oldestPartition.start;
        const activeStart = activePartition.start;

        const ledgerGaps = await findMissingCanonicalLedgerIndexes(tx, oldestPresentStart, activeStart);
        if (ledgerGaps.kind === 'unanchored') {
            return emptyCompleteSummary(true);
        }
        if (ledgerGaps.kind === 'missing') {
            return {
                kind: 'ledger_backfill_required',
                missingLedgerIndexCount: ledgerGaps.total,
                missingLedgerIndexes: ledgerGaps.indexes,
                hoursRecomputed: 0,
                daysRecomputed: 0,
                partitionsDropped: 0,
                partitionsSkippedOnLock: 0,
                dropsWithheldNoCoverage: false,
            };
        }

        const coverage = await loadCoverage(tx, oldestPresentStart, activeStart);
        // No ledger row dates the oldest partition, so no hour can be aggregated this tick (the ledger-close
        // stream was down while validations kept writing). Withhold every drop and return before
        // dropExpiredPartitions: dropping now would delete raw that was never rolled up. Partitions accumulate
        // until the stream recovers and the recompute can anchor timestamps again, then normal dropping resumes.
        if (coverage === null) {
            return emptyCompleteSummary(true);
        }

        const coveredHours = coveredHourRange(coverage);
        if (
            coveredHours !== null &&
            !(await hasUnlCoverageForEveryLedger(tx, coveredHours, oldestPresentStart, activeStart))
        ) {
            return {
                kind: 'unl_coverage_required',
                hoursRecomputed: 0,
                daysRecomputed: 0,
                partitionsDropped: 0,
                partitionsSkippedOnLock: 0,
                dropsWithheldNoCoverage: false,
            };
        }

        const recompute = await recomputeRollups(tx, coveredHours, oldestPresentStart, activeStart);
        const initialRawFloorLedgerIndex =
            rawFloorLedgerIndex === 0 ? Math.max(0, oldestPresentStart) : rawFloorLedgerIndex;
        const drop = await dropExpiredPartitions(tx, partitions, opts.hotWindowLedgers, initialRawFloorLedgerIndex);
        if (drop.rawFloorLedgerIndex > rawFloorLedgerIndex) {
            await advanceValidationRawFloor(tx, drop.rawFloorLedgerIndex);
        }

        return {
            kind: 'complete',
            hoursRecomputed: recompute.hoursRecomputed,
            daysRecomputed: recompute.daysRecomputed,
            partitionsDropped: drop.partitionsDropped,
            partitionsSkippedOnLock: drop.partitionsSkippedOnLock,
            dropsWithheldNoCoverage: false,
        };
    });
}

// Private DB helpers
//
function emptyCompleteSummary(dropsWithheldNoCoverage: boolean): ValidationCompactionSummary {
    return {
        kind: 'complete',
        hoursRecomputed: 0,
        daysRecomputed: 0,
        partitionsDropped: 0,
        partitionsSkippedOnLock: 0,
        dropsWithheldNoCoverage,
    };
}

type LedgerGapCheck =
    | { readonly kind: 'complete' }
    | { readonly kind: 'unanchored' }
    | {
          readonly kind: 'missing';
          readonly total: number;
          readonly indexes: readonly LedgerIndex[];
      };

/**
 * Find exact canonical-ledger gaps from the first observed fact in the oldest complete partition to
 * the active partition boundary. The caller holds SHARE locks on every external evidence table so this
 * result remains consistent with later rollup reads while the validation advisory lock fences raw writers.
 */
async function findMissingCanonicalLedgerIndexes(
    db: Db,
    oldestPresentStart: number,
    activeStart: number,
): Promise<LedgerGapCheck> {
    const oldestPresentEnd = validationPartitionEnd(oldestPresentStart);
    const [validationAnchor] = await db
        .select({ value: min(validation.ledgerIndex) })
        .from(validation)
        .where(and(gte(validation.ledgerIndex, oldestPresentStart), lt(validation.ledgerIndex, oldestPresentEnd)));
    const [ledgerAnchor] = await db
        .select({ value: min(ledger.ledgerIndex) })
        .from(ledger)
        .where(and(gte(ledger.ledgerIndex, oldestPresentStart), lt(ledger.ledgerIndex, oldestPresentEnd)));
    const anchors = [validationAnchor?.value, ledgerAnchor?.value].flatMap((value) =>
        value === null || value === undefined ? [] : [value],
    );
    if (anchors.length === 0) {
        return { kind: 'unanchored' };
    }
    const lowerLedgerIndex = Math.min(...anchors);
    const res = await db.execute(sql`
        select
            candidate.ledger_index::float8 as ledger_index,
            count(*) over ()::float8 as total
        from generate_series(${lowerLedgerIndex}::bigint, ${activeStart - 1}::bigint) candidate(ledger_index)
        left join public.ledger l on l.ledger_index = candidate.ledger_index
        where l.ledger_index is null
        order by candidate.ledger_index
        limit ${MAX_REPORTED_MISSING_LEDGER_INDEXES}
    `);
    if (res.rows.length === 0) {
        return { kind: 'complete' };
    }

    const indexes: LedgerIndex[] = [];
    let total: number | null = null;
    for (const row of res.rows) {
        if (typeof row !== 'object' || row === null || !('ledger_index' in row) || !('total' in row)) {
            throw new Error('canonical ledger gap query returned an invalid row');
        }
        const ledgerIndexResult = parseLedgerIndex(row.ledger_index);
        if (Result.isError(ledgerIndexResult)) {
            throw new Error('canonical ledger gap query returned an invalid ledger index');
        }
        if (typeof row.total !== 'number' || !Number.isSafeInteger(row.total) || row.total <= 0) {
            throw new Error('canonical ledger gap query returned an invalid total');
        }
        if (total !== null && total !== row.total) {
            throw new Error('canonical ledger gap query returned inconsistent totals');
        }
        total = row.total;
        indexes.push(ledgerIndexResult.value);
    }
    if (total === null) {
        throw new Error('canonical ledger gap query returned rows without a total');
    }
    return { kind: 'missing', total, indexes };
}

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
            join pg_namespace n on n.oid = p.relnamespace
            where n.nspname = 'public' and p.relname = 'validation'`,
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

/** Every canonical ledger in the fully covered range needs at least one eligible publisher list. */
async function hasUnlCoverageForEveryLedger(
    db: Db,
    range: CoveredHourRange,
    oldestPresentStart: number,
    activeStart: number,
): Promise<boolean> {
    const [row] = await db
        .select({
            missing: sql<boolean>`coalesce(bool_or(not exists (
                select 1
                from unl_list ul
                where coalesce(ul.effective_time, ul.accepted_at) <= ${ledger.closeTime}
                    and ${ledger.closeTime} < ul.expiration_time
            )), false)`,
        })
        .from(ledger)
        .where(
            and(
                gte(ledger.ledgerIndex, oldestPresentStart),
                lt(ledger.ledgerIndex, activeStart),
                gte(ledger.closeTime, range.first),
                lt(ledger.closeTime, range.end),
            ),
        );
    return row?.missing === false;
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
    coveredHours: CoveredHourRange | null,
    oldestPresentStart: number,
    activeStart: number,
): Promise<{ hoursRecomputed: number; daysRecomputed: number }> {
    if (coveredHours === null) {
        return { hoursRecomputed: 0, daysRecomputed: 0 };
    }

    await db
        .delete(validationRollupHourly)
        .where(
            and(
                gte(validationRollupHourly.hourStart, coveredHours.first),
                lt(validationRollupHourly.hourStart, coveredHours.end),
            ),
        );
    const hoursRecomputed = await insertHourlyRollups(db, {
        oldestPresentStart,
        activeStart,
        firstCoveredHour: coveredHours.first,
        coveredEnd: coveredHours.end,
    });
    const daysRecomputed = await replaceDailyRollups(db, {
        firstCoveredHour: coveredHours.first,
        coveredEnd: coveredHours.end,
    });
    return { hoursRecomputed, daysRecomputed };
}

/**
 * Build one classification per expected validator and canonical ledger, then sum those opportunities by
 * hour. The expected set is the union of each publisher's highest-sequence eligible list, minus NegativeUNL.
 */
async function insertHourlyRollups(
    db: Db,
    args: {
        readonly oldestPresentStart: number;
        readonly activeStart: number;
        readonly firstCoveredHour: Date;
        readonly coveredEnd: Date;
    },
): Promise<number> {
    const res = await db.execute(
        sql`insert into validation_rollup_hourly (
                validator_master_key, hour_start,
                opportunity_count, signed_in_window, late_full_only, partial_only,
                canonical_full_observed, canonical_partial_only_observed, divergent,
                arr_lt_500ms, arr_lt_1s, arr_lt_2s, arr_lt_4s, arr_lt_8s, arr_lt_30s, arr_gte_30s
            )
            with covered_ledgers as (
                select
                    l.ledger_index,
                    l.ledger_hash,
                    l.close_time,
                    to_timestamp(floor(extract(epoch from l.close_time) / ${HOUR_BUCKET_SECONDS}) * ${HOUR_BUCKET_SECONDS}) as hour_start
                from ledger l
                where l.ledger_index >= ${args.oldestPresentStart}
                    and l.ledger_index < ${args.activeStart}
                    and l.close_time >= ${args.firstCoveredHour}
                    and l.close_time < ${args.coveredEnd}
            ),
            eligible_lists as (
                select
                    cl.ledger_index,
                    ul.publisher_id,
                    max(ul.list_sequence) as list_sequence
                from covered_ledgers cl
                join unl_list ul
                    on coalesce(ul.effective_time, ul.accepted_at) <= cl.close_time
                    and cl.close_time < ul.expiration_time
                group by cl.ledger_index, ul.publisher_id
            ),
            opportunities as (
                select distinct
                    cl.ledger_index,
                    cl.ledger_hash,
                    cl.close_time,
                    cl.hour_start,
                    ule.validator_master_key
                from covered_ledgers cl
                join eligible_lists el on el.ledger_index = cl.ledger_index
                join unl_list_entry ule
                    on ule.publisher_id = el.publisher_id
                    and ule.list_sequence = el.list_sequence
                where not exists (
                    select 1
                    from negative_unl nu
                    where nu.validator_master_key = ule.validator_master_key
                        and nu.disabled_from_index <= cl.ledger_index
                        and (nu.disabled_to_index is null or cl.ledger_index < nu.disabled_to_index)
                )
            ),
            evidence as (
                select
                    o.ledger_index,
                    o.close_time,
                    o.hour_start,
                    o.validator_master_key,
                    coalesce(bool_or(v.status = 'full'), false) as any_full,
                    coalesce(bool_or(v.status = 'partial'), false) as any_partial,
                    coalesce(bool_or(v.status = 'full' and v.ledger_hash = o.ledger_hash), false) as canonical_full,
                    coalesce(bool_or(v.status = 'partial' and v.ledger_hash = o.ledger_hash), false) as canonical_partial,
                    coalesce(bool_or(v.ledger_hash <> o.ledger_hash), false) as divergent,
                    min(v.arrival_time) filter (
                        where v.status = 'full' and v.ledger_hash = o.ledger_hash
                    ) as first_canonical_full
                from opportunities o
                left join validation v
                    on v.validator_master_key = o.validator_master_key
                    and v.ledger_index = o.ledger_index
                group by o.ledger_index, o.ledger_hash, o.close_time, o.hour_start, o.validator_master_key
            ),
            classified as (
                select
                    validator_master_key,
                    hour_start,
                    1 as opportunity_count,
                    (canonical_full and first_canonical_full <= close_time + make_interval(secs => 8))::int as signed_in_window,
                    (canonical_full and first_canonical_full > close_time + make_interval(secs => 8))::int as late_full_only,
                    ((not any_full) and any_partial)::int as partial_only,
                    canonical_full::int as canonical_full_observed,
                    (canonical_partial and not canonical_full)::int as canonical_partial_only_observed,
                    divergent::int as divergent,
                    (canonical_full and extract(epoch from (first_canonical_full - close_time)) < 0.5)::int as arr_lt_500ms,
                    (canonical_full and extract(epoch from (first_canonical_full - close_time)) >= 0.5
                        and extract(epoch from (first_canonical_full - close_time)) < 1)::int as arr_lt_1s,
                    (canonical_full and extract(epoch from (first_canonical_full - close_time)) >= 1
                        and extract(epoch from (first_canonical_full - close_time)) < 2)::int as arr_lt_2s,
                    (canonical_full and extract(epoch from (first_canonical_full - close_time)) >= 2
                        and extract(epoch from (first_canonical_full - close_time)) < 4)::int as arr_lt_4s,
                    (canonical_full and extract(epoch from (first_canonical_full - close_time)) >= 4
                        and extract(epoch from (first_canonical_full - close_time)) < 8)::int as arr_lt_8s,
                    (canonical_full and extract(epoch from (first_canonical_full - close_time)) >= 8
                        and extract(epoch from (first_canonical_full - close_time)) < 30)::int as arr_lt_30s,
                    (canonical_full and extract(epoch from (first_canonical_full - close_time)) >= 30)::int as arr_gte_30s
                from evidence
            )
            select
                validator_master_key,
                hour_start,
                sum(opportunity_count)::int,
                sum(signed_in_window)::int,
                sum(late_full_only)::int,
                sum(partial_only)::int,
                sum(canonical_full_observed)::int,
                sum(canonical_partial_only_observed)::int,
                sum(divergent)::int,
                sum(arr_lt_500ms)::int,
                sum(arr_lt_1s)::int,
                sum(arr_lt_2s)::int,
                sum(arr_lt_4s)::int,
                sum(arr_lt_8s)::int,
                sum(arr_lt_30s)::int,
                sum(arr_gte_30s)::int
            from classified
            group by validator_master_key, hour_start
            returning hour_start`,
    );
    return distinctCount(res.rows, 'hour_start');
}

/** Replace complete UTC days by summing the hourly decomposable counters. */
async function replaceDailyRollups(
    db: Db,
    args: { readonly firstCoveredHour: Date; readonly coveredEnd: Date },
): Promise<number> {
    const firstCompleteDay = ceilToDayUtc(args.firstCoveredHour);
    const lastCompleteDay = new Date(floorToDayUtc(args.coveredEnd).getTime() - MILLIS_PER_DAY);
    if (firstCompleteDay.getTime() > lastCompleteDay.getTime()) {
        return 0;
    }
    const completeDaysEnd = new Date(lastCompleteDay.getTime() + MILLIS_PER_DAY);

    await db
        .delete(validationRollupDaily)
        .where(
            and(
                gte(validationRollupDaily.dayStart, firstCompleteDay),
                lt(validationRollupDaily.dayStart, completeDaysEnd),
            ),
        );
    const res = await db.execute(
        sql`insert into validation_rollup_daily (
                validator_master_key, day_start,
                opportunity_count, signed_in_window, late_full_only, partial_only,
                canonical_full_observed, canonical_partial_only_observed, divergent,
                arr_lt_500ms, arr_lt_1s, arr_lt_2s, arr_lt_4s, arr_lt_8s, arr_lt_30s, arr_gte_30s
            )
            select
                h.validator_master_key,
                to_timestamp(floor(extract(epoch from h.hour_start) / ${DAY_BUCKET_SECONDS}) * ${DAY_BUCKET_SECONDS}) as day_start,
                sum(h.opportunity_count)::int,
                sum(h.signed_in_window)::int,
                sum(h.late_full_only)::int,
                sum(h.partial_only)::int,
                sum(h.canonical_full_observed)::int,
                sum(h.canonical_partial_only_observed)::int,
                sum(h.divergent)::int,
                sum(h.arr_lt_500ms)::int,
                sum(h.arr_lt_1s)::int,
                sum(h.arr_lt_2s)::int,
                sum(h.arr_lt_4s)::int,
                sum(h.arr_lt_8s)::int,
                sum(h.arr_lt_30s)::int,
                sum(h.arr_gte_30s)::int
            from validation_rollup_hourly h
            where h.hour_start >= ${firstCompleteDay}
                and h.hour_start < ${completeDaysEnd}
            group by h.validator_master_key, 2
            returning day_start`,
    );
    return distinctCount(res.rows, 'day_start');
}

/**
 * Drop complete partitions beyond keepCount = 2*(W/P), oldest first. Each DROP runs behind a savepoint
 * inside the compaction transaction, with a short lock_timeout: DROP briefly takes ACCESS EXCLUSIVE on
 * the parent, and the savepoint recovers the outer transaction after an expected timeout. On timeout we
 * stop, so the committed raw floor never advances past the last contiguous successful DROP.
 */
async function dropExpiredPartitions(
    db: Db,
    partitions: readonly PartitionLayout[],
    hotWindowLedgers: number,
    initialRawFloorLedgerIndex: number,
): Promise<{ partitionsDropped: number; partitionsSkippedOnLock: number; rawFloorLedgerIndex: number }> {
    const keepCount = 2 * (hotWindowLedgers / VALIDATION_PARTITION_LEDGERS);
    // The newest partition is active; the rest are complete. Keep the newest keepCount complete ones.
    const completeCount = partitions.length - 1;
    const dropCount = completeCount - keepCount;
    if (dropCount <= 0) {
        return {
            partitionsDropped: 0,
            partitionsSkippedOnLock: 0,
            rawFloorLedgerIndex: initialRawFloorLedgerIndex,
        };
    }

    let partitionsDropped = 0;
    let partitionsSkippedOnLock = 0;
    let rawFloorLedgerIndex = initialRawFloorLedgerIndex;
    await db.execute(sql`set local lock_timeout = '2s'`);
    for (const partition of partitions.slice(0, dropCount)) {
        try {
            await db.transaction(async (savepoint) => {
                await savepoint.execute(sql`drop table ${sql.identifier('public')}.${sql.identifier(partition.name)}`);
            });
            partitionsDropped += 1;
            rawFloorLedgerIndex = validationPartitionEnd(partition.start);
        } catch (err: unknown) {
            if (isLockTimeoutError(err)) {
                partitionsSkippedOnLock += 1;
                break;
            }
            throw err;
        }
    }
    return { partitionsDropped, partitionsSkippedOnLock, rawFloorLedgerIndex };
}

// Private row builders and merge rules
//
/** Parse the aligned start ledger index from a partition's `FOR VALUES FROM (...) TO (...)` bound. */
function partitionStartFromBound(bound: string): number {
    const match = /FROM \('?(-?\d+)'?\)/.exec(bound);
    if (match === null) {
        throw new Error(`unparseable validation partition bound: ${bound}`);
    }
    return Number(match[1]);
}

/** Fully covered UTC-hour range between the lower and upper ledger-close frontiers. */
function coveredHourRange(coverage: Coverage): CoveredHourRange | null {
    const first = ceilToHourUtc(coverage.lower);
    const end = floorToHourUtc(coverage.upper);
    return first.getTime() < end.getTime() ? { first, end } : null;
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

/** Smallest UTC day boundary at or after the given instant. */
function ceilToDayUtc(d: Date): Date {
    const floor = floorToDayUtc(d);
    return floor.getTime() < d.getTime() ? new Date(floor.getTime() + MILLIS_PER_DAY) : floor;
}

/** Largest UTC day boundary at or before the given instant. */
function floorToDayUtc(d: Date): Date {
    return new Date(Math.floor(d.getTime() / MILLIS_PER_DAY) * MILLIS_PER_DAY);
}
