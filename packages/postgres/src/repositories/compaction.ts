import {
    Result,
    parseLedgerIndex,
    publisherMasterPublicKeyToString,
    type LedgerIndex,
    type PublisherMasterPublicKey,
} from '@vhs-plus/domain';
import { and, gte, lt, min, sql } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { distinctCount, isLockTimeoutError } from './compaction-helpers.ts';
import { VALIDATION_PARTITION_LEDGERS, validationPartitionEnd } from '../partitioning.ts';
import {
    ledgerBranch,
    ledgerForkValidation,
    validation,
    validationRollupDaily,
    validationRollupHourly,
} from '../schema/index.ts';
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
     * corroborated-ledger fact from which exact missing indexes can be enumerated safely.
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
    opts: {
        readonly hotWindowLedgers: number;
        readonly configuredPublisherMasterKeys: readonly PublisherMasterPublicKey[];
    },
): Promise<ValidationCompactionSummary> {
    if (opts.configuredPublisherMasterKeys.length === 0) {
        return unlCoverageRequiredSummary();
    }
    return db.transaction(async (tx) => {
        await acquireValidationRetentionExclusiveLock(tx);
        // READ COMMITTED takes a fresh snapshot after the advisory fence has waited for prior validation
        // writers. SHARE locks then freeze every external evidence table until rollup, DROP, and floor commit.
        await tx.execute(sql`lock table
            public.ledger_branch,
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

        const ledgerGaps = await findMissingLedgerIndexes(tx, oldestPresentStart, activeStart);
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
            !(await hasUnlCoverageForEveryBranch(
                tx,
                coveredHours,
                oldestPresentStart,
                activeStart,
                opts.configuredPublisherMasterKeys,
            ))
        ) {
            return unlCoverageRequiredSummary();
        }

        const recompute = await recomputeRollups(
            tx,
            coveredHours,
            oldestPresentStart,
            activeStart,
            opts.configuredPublisherMasterKeys,
        );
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

function unlCoverageRequiredSummary(): ValidationCompactionSummary {
    return {
        kind: 'unl_coverage_required',
        hoursRecomputed: 0,
        daysRecomputed: 0,
        partitionsDropped: 0,
        partitionsSkippedOnLock: 0,
        dropsWithheldNoCoverage: false,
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
 * Find exact corroborated-ledger gaps from the first observed fact in the oldest complete partition to
 * the active partition boundary. The caller holds SHARE locks on every external evidence table so this
 * result remains consistent with later rollup reads while the validation advisory lock fences raw writers.
 */
async function findMissingLedgerIndexes(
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
        .select({ value: min(ledgerBranch.ledgerIndex) })
        .from(ledgerBranch)
        .where(and(gte(ledgerBranch.ledgerIndex, oldestPresentStart), lt(ledgerBranch.ledgerIndex, oldestPresentEnd)));
    const anchors = [validationAnchor?.value, ledgerAnchor?.value].flatMap((value) =>
        value === null || value === undefined ? [] : [value],
    );
    if (anchors.length === 0) {
        return { kind: 'unanchored' };
    }
    const lowerLedgerIndex = Math.min(...anchors);
    const res = await db.execute(sql`
        with corroborated as (
            select ledger_index
            from public.ledger_branch
            where ledger_index >= ${lowerLedgerIndex}
                and ledger_index < ${activeStart}
            group by ledger_index
        ), boundaries as (
            select ledger_index
            from corroborated
            union all
            select ${activeStart}::bigint
        ), candidate_gaps as (
            select
                lag(ledger_index, 1, ${lowerLedgerIndex - 1}::bigint)
                    over (order by ledger_index) + 1 as gap_start,
                ledger_index - 1 as gap_end
            from boundaries
        ), gaps as (
            select gap_start, gap_end
            from candidate_gaps
            where gap_start <= gap_end
        )
        select
            gap_start::float8 as gap_start,
            gap_end::float8 as gap_end,
            sum(gap_end - gap_start + 1) over ()::float8 as total
        from gaps
        order by gap_start
        limit ${MAX_REPORTED_MISSING_LEDGER_INDEXES}
    `);
    if (res.rows.length === 0) {
        return { kind: 'complete' };
    }

    const indexes: LedgerIndex[] = [];
    let total: number | null = null;
    for (const row of res.rows) {
        if (
            typeof row !== 'object' ||
            row === null ||
            !('gap_start' in row) ||
            !('gap_end' in row) ||
            !('total' in row)
        ) {
            throw new Error('corroborated ledger gap-range query returned an invalid row');
        }
        const gapStartResult = parseLedgerIndex(row.gap_start);
        const gapEndResult = parseLedgerIndex(row.gap_end);
        if (Result.isError(gapStartResult) || Result.isError(gapEndResult)) {
            throw new Error('corroborated ledger gap-range query returned an invalid range');
        }
        if (gapEndResult.value < gapStartResult.value) {
            throw new Error('corroborated ledger gap-range query returned a reversed range');
        }
        if (typeof row.total !== 'number' || !Number.isSafeInteger(row.total) || row.total <= 0) {
            throw new Error('corroborated ledger gap-range query returned an invalid total');
        }
        if (total !== null && total !== row.total) {
            throw new Error('corroborated ledger gap-range query returned inconsistent totals');
        }
        total = row.total;
        for (
            let ledgerIndexNumber: number = gapStartResult.value;
            ledgerIndexNumber <= gapEndResult.value && indexes.length < MAX_REPORTED_MISSING_LEDGER_INDEXES;
            ledgerIndexNumber += 1
        ) {
            const ledgerIndexResult = parseLedgerIndex(ledgerIndexNumber);
            if (Result.isError(ledgerIndexResult)) {
                throw new Error('corroborated ledger gap range contained an invalid ledger index');
            }
            indexes.push(ledgerIndexResult.value);
        }
    }
    if (total === null) {
        throw new Error('corroborated ledger gap-range query returned rows without a total');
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
 * Establish the covered close-time window from one deterministic anchor per ledger index. The anchor is
 * the earliest corroborated branch close time, which is commutative and never chooses a winning hash.
 * coverageUpper is the minimum anchor in the active partition, where writing is still happening. When
 * the active partition has no ledger index yet, the frontier collapses to the newest complete anchor;
 * the hour containing it remains excluded. coverageLower is the minimum anchor in the oldest partition.
 */
async function loadCoverage(db: Db, oldestPresentStart: number, activeStart: number): Promise<Coverage | null> {
    const activeEnd = validationPartitionEnd(activeStart);
    const oldestEnd = validationPartitionEnd(oldestPresentStart);

    const activeMin = await boundedOpportunityTime(db, activeStart, activeEnd, 'min');
    const completeMax = await boundedOpportunityTime(db, oldestPresentStart, activeStart, 'max');
    const oldestMin = await boundedOpportunityTime(db, oldestPresentStart, oldestEnd, 'min');

    const upper = activeMin ?? completeMax;
    if (upper === null || oldestMin === null) return null;

    return { upper, lower: oldestMin };
}

async function boundedOpportunityTime(
    db: Db,
    fromLedgerIndex: number,
    toLedgerIndex: number,
    aggregate: 'min' | 'max',
): Promise<Date | null> {
    const aggregateExpression = aggregate === 'min' ? sql`min(anchor.close_time)` : sql`max(anchor.close_time)`;
    const result = await db.execute(sql`
        select ${aggregateExpression} as value
        from (
            select min(branch.close_time) as close_time
            from public.ledger_branch branch
            where branch.ledger_index >= ${fromLedgerIndex}
                and branch.ledger_index < ${toLedgerIndex}
            group by branch.ledger_index
        ) anchor
    `);
    const row = result.rows[0];
    if (typeof row !== 'object' || row === null || !('value' in row)) {
        throw new Error('ledger opportunity-time aggregate returned an invalid row');
    }
    if (row.value === null) {
        return null;
    }
    const value = row.value instanceof Date ? row.value : typeof row.value === 'string' ? new Date(row.value) : null;
    if (value === null || !Number.isFinite(value.getTime())) {
        throw new Error('ledger opportunity-time aggregate returned an invalid timestamp');
    }
    return value;
}

/** Every branch of each covered index needs an eligible publisher list at that branch's close time. */
async function hasUnlCoverageForEveryBranch(
    db: Db,
    range: CoveredHourRange,
    oldestPresentStart: number,
    activeStart: number,
    configuredPublisherMasterKeys: readonly PublisherMasterPublicKey[],
): Promise<boolean> {
    const configuredPublisherRows = toConfiguredPublisherRows(configuredPublisherMasterKeys);
    const result = await db.execute(sql`
        with configured_publishers(publisher_id) as (
            select distinct publisher_id
            from (values ${configuredPublisherRows}) configured(publisher_id)
        ),
        covered_indexes as (
            select branch.ledger_index
            from public.ledger_branch branch
            where branch.ledger_index >= ${oldestPresentStart}
                and branch.ledger_index < ${activeStart}
            group by branch.ledger_index
            having min(branch.close_time) >= ${range.first}
                and min(branch.close_time) < ${range.end}
        ),
        covered_branches as (
            select branch.ledger_index, branch.ledger_hash, branch.close_time
            from covered_indexes covered
            join public.ledger_branch branch on branch.ledger_index = covered.ledger_index
        ),
        selected_lists as (
            select branch.ledger_index, branch.ledger_hash, configured.publisher_id, selected.list_sequence
            from covered_branches branch
            cross join configured_publishers configured
            left join lateral (
                select ul.list_sequence
                from public.unl_list ul
                where ul.publisher_id = configured.publisher_id
                    and coalesce(ul.effective_time, ul.accepted_at) <= branch.close_time
                    and branch.close_time < ul.expiration_time
                order by ul.list_sequence desc
                limit 1
            ) selected on true
        )
        select coalesce(bool_and(selected_lists.list_sequence is not null), true) as complete
        from selected_lists
    `);
    const row = result.rows[0];
    if (typeof row !== 'object' || row === null || !('complete' in row) || typeof row.complete !== 'boolean') {
        throw new Error('branch UNL coverage query returned an invalid row');
    }
    return row.complete;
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
    configuredPublisherMasterKeys: readonly PublisherMasterPublicKey[],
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
        configuredPublisherMasterKeys,
    });
    const daysRecomputed = await replaceDailyRollups(db, {
        firstCoveredHour: coveredHours.first,
        coveredEnd: coveredHours.end,
    });
    return { hoursRecomputed, daysRecomputed };
}

/**
 * Build one classification per candidate validator and ledger index, then sum by hour. Candidates are the
 * union of configured-publisher membership and raw observations. Membership alone controls opportunities;
 * observed classifications cover every candidate. The earliest branch close anchors the time bucket, while
 * validation latency stays relative to its matching branch and never selects a winning hash.
 */
async function insertHourlyRollups(
    db: Db,
    args: {
        readonly oldestPresentStart: number;
        readonly activeStart: number;
        readonly firstCoveredHour: Date;
        readonly coveredEnd: Date;
        readonly configuredPublisherMasterKeys: readonly PublisherMasterPublicKey[];
    },
): Promise<number> {
    const configuredPublisherRows = toConfiguredPublisherRows(args.configuredPublisherMasterKeys);
    const res = await db.execute(
        sql`insert into validation_rollup_hourly (
                validator_master_key, hour_start,
                opportunity_count, signed_in_window, full_in_window_observed, late_full_only, partial_only,
                confirmed_full_observed, unconfirmed_full_observed, validation_observed,
                arr_lt_500ms, arr_lt_1s, arr_lt_2s, arr_lt_4s, arr_lt_8s, arr_lt_30s, arr_gte_30s
            )
            with configured_publishers(publisher_id) as (
                select distinct publisher_id
                from (values ${configuredPublisherRows}) configured(publisher_id)
            ),
            ledger_indexes as (
                select
                    branch.ledger_index,
                    to_timestamp(
                        floor(extract(epoch from min(branch.close_time)) / ${HOUR_BUCKET_SECONDS})
                            * ${HOUR_BUCKET_SECONDS}
                    ) as hour_start
                from public.ledger_branch branch
                where branch.ledger_index >= ${args.oldestPresentStart}
                    and branch.ledger_index < ${args.activeStart}
                group by branch.ledger_index
                having min(branch.close_time) >= ${args.firstCoveredHour}
                    and min(branch.close_time) < ${args.coveredEnd}
            ),
            corroborated_branches as (
                select branch.ledger_index, branch.ledger_hash, branch.close_time
                from public.ledger_branch branch
                join ledger_indexes ledger_index on ledger_index.ledger_index = branch.ledger_index
            ),
            selected_lists as (
                select
                    branch.ledger_index,
                    branch.ledger_hash,
                    configured.publisher_id,
                    selected.list_sequence
                from corroborated_branches branch
                cross join configured_publishers configured
                join lateral (
                    select ul.list_sequence
                    from public.unl_list ul
                    where ul.publisher_id = configured.publisher_id
                        and coalesce(ul.effective_time, ul.accepted_at) <= branch.close_time
                        and branch.close_time < ul.expiration_time
                    order by ul.list_sequence desc
                    limit 1
                ) selected on true
            ),
            expected_membership as (
                select distinct
                    ledger_index.ledger_index,
                    ule.validator_master_key
                from ledger_indexes ledger_index
                join selected_lists selected on selected.ledger_index = ledger_index.ledger_index
                join unl_list_entry ule
                    on ule.publisher_id = selected.publisher_id
                    and ule.list_sequence = selected.list_sequence
                where not exists (
                    select 1
                    from negative_unl nu
                    where nu.validator_master_key = ule.validator_master_key
                        and nu.disabled_from_index <= ledger_index.ledger_index
                        and (nu.disabled_to_index is null or ledger_index.ledger_index < nu.disabled_to_index)
                )
            ),
            observed_validators as (
                select distinct raw_validation.ledger_index, raw_validation.validator_master_key
                from validation raw_validation
                join ledger_indexes ledger_index on ledger_index.ledger_index = raw_validation.ledger_index
                where raw_validation.ledger_index >= ${args.oldestPresentStart}
                    and raw_validation.ledger_index < ${args.activeStart}
            ),
            candidates as (
                select expected.ledger_index, expected.validator_master_key
                from expected_membership expected
                union
                select observed.ledger_index, observed.validator_master_key
                from observed_validators observed
            ),
            evidence as (
                select
                    candidate.ledger_index,
                    ledger_index.hour_start,
                    candidate.validator_master_key,
                    (expected.validator_master_key is not null) as expected,
                    coalesce(bool_or(v.status = 'full'), false) as any_full,
                    coalesce(bool_or(v.status = 'partial'), false) as any_partial,
                    coalesce(bool_or(v.status = 'full' and matching_branch.ledger_hash is not null), false)
                        as confirmed_full,
                    coalesce(bool_or(v.status = 'full' and matching_branch.ledger_hash is null), false)
                        as unconfirmed_full,
                    coalesce(bool_or(v.status in ('full', 'partial')), false) as validation_observed,
                    coalesce(bool_or(
                        v.status = 'full'
                        and matching_branch.ledger_hash is not null
                        and v.arrival_time <= matching_branch.close_time + make_interval(secs => 8)
                    ), false) as full_in_window,
                    min(extract(epoch from (v.arrival_time - matching_branch.close_time))) filter (
                        where v.status = 'full' and matching_branch.ledger_hash is not null
                    ) as confirmed_full_latency_seconds
                from candidates candidate
                join ledger_indexes ledger_index on ledger_index.ledger_index = candidate.ledger_index
                left join expected_membership expected
                    on expected.ledger_index = candidate.ledger_index
                    and expected.validator_master_key = candidate.validator_master_key
                left join validation v
                    on v.validator_master_key = candidate.validator_master_key
                    and v.ledger_index = candidate.ledger_index
                    and v.ledger_index >= ${args.oldestPresentStart}
                    and v.ledger_index < ${args.activeStart}
                left join public.ledger_branch matching_branch
                    on matching_branch.ledger_index = v.ledger_index
                    and matching_branch.ledger_hash = v.ledger_hash
                group by
                    candidate.ledger_index,
                    ledger_index.hour_start,
                    candidate.validator_master_key,
                    expected.validator_master_key
            ),
            classified as (
                select
                    validator_master_key,
                    hour_start,
                    expected::int as opportunity_count,
                    (expected and full_in_window)::int as signed_in_window,
                    full_in_window::int as full_in_window_observed,
                    (confirmed_full and not full_in_window)::int as late_full_only,
                    ((not any_full) and any_partial)::int as partial_only,
                    confirmed_full::int as confirmed_full_observed,
                    unconfirmed_full::int as unconfirmed_full_observed,
                    validation_observed::int as validation_observed,
                    (confirmed_full and confirmed_full_latency_seconds < 0.5)::int as arr_lt_500ms,
                    (confirmed_full and confirmed_full_latency_seconds >= 0.5
                        and confirmed_full_latency_seconds < 1)::int as arr_lt_1s,
                    (confirmed_full and confirmed_full_latency_seconds >= 1
                        and confirmed_full_latency_seconds < 2)::int as arr_lt_2s,
                    (confirmed_full and confirmed_full_latency_seconds >= 2
                        and confirmed_full_latency_seconds < 4)::int as arr_lt_4s,
                    (confirmed_full and confirmed_full_latency_seconds >= 4
                        and confirmed_full_latency_seconds < 8)::int as arr_lt_8s,
                    (confirmed_full and confirmed_full_latency_seconds >= 8
                        and confirmed_full_latency_seconds < 30)::int as arr_lt_30s,
                    (confirmed_full and confirmed_full_latency_seconds >= 30)::int as arr_gte_30s
                from evidence
            )
            select
                validator_master_key,
                hour_start,
                sum(opportunity_count)::int,
                sum(signed_in_window)::int,
                sum(full_in_window_observed)::int,
                sum(late_full_only)::int,
                sum(partial_only)::int,
                sum(confirmed_full_observed)::int,
                sum(unconfirmed_full_observed)::int,
                sum(validation_observed)::int,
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

/**
 * Replace every UTC day closed by the upper coverage frontier by summing persisted hourly counters.
 *
 * Hourly rows are the carry-forward state between sub-day compaction runs. A run commits each covered
 * hour before any source partition can drop, and runtime config keeps hourly rows for at least two days.
 * Therefore, when the upper frontier crosses midnight, hours written by earlier runs are still present.
 * Starting at the day containing firstCoveredHour deliberately includes those rows. On the observer's
 * first partial day there are no earlier observer-relative facts, so the same sum remains exact.
 */
async function replaceDailyRollups(
    db: Db,
    args: { readonly firstCoveredHour: Date; readonly coveredEnd: Date },
): Promise<number> {
    const firstDayToRebuild = floorToDayUtc(args.firstCoveredHour);
    const completeDaysEnd = floorToDayUtc(args.coveredEnd);
    if (firstDayToRebuild.getTime() >= completeDaysEnd.getTime()) {
        return 0;
    }

    await db
        .delete(validationRollupDaily)
        .where(
            and(
                gte(validationRollupDaily.dayStart, firstDayToRebuild),
                lt(validationRollupDaily.dayStart, completeDaysEnd),
            ),
        );
    const res = await db.execute(
        sql`insert into validation_rollup_daily (
                validator_master_key, day_start,
                opportunity_count, signed_in_window, full_in_window_observed, late_full_only, partial_only,
                confirmed_full_observed, unconfirmed_full_observed, validation_observed,
                arr_lt_500ms, arr_lt_1s, arr_lt_2s, arr_lt_4s, arr_lt_8s, arr_lt_30s, arr_gte_30s
            )
            select
                h.validator_master_key,
                to_timestamp(floor(extract(epoch from h.hour_start) / ${DAY_BUCKET_SECONDS}) * ${DAY_BUCKET_SECONDS}) as day_start,
                sum(h.opportunity_count)::int,
                sum(h.signed_in_window)::int,
                sum(h.full_in_window_observed)::int,
                sum(h.late_full_only)::int,
                sum(h.partial_only)::int,
                sum(h.confirmed_full_observed)::int,
                sum(h.unconfirmed_full_observed)::int,
                sum(h.validation_observed)::int,
                sum(h.arr_lt_500ms)::int,
                sum(h.arr_lt_1s)::int,
                sum(h.arr_lt_2s)::int,
                sum(h.arr_lt_4s)::int,
                sum(h.arr_lt_8s)::int,
                sum(h.arr_lt_30s)::int,
                sum(h.arr_gte_30s)::int
            from validation_rollup_hourly h
            where h.hour_start >= ${firstDayToRebuild}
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
                await archiveForkValidations(savepoint, partition.start, validationPartitionEnd(partition.start));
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

/**
 * Preserve every raw validation at a forked index before its partition is dropped. The source row has
 * already passed the raw table's full-beats-partial merge. The matching conflict rule makes this copy
 * idempotent and still promotes an archived partial if a later full reached the raw row before DROP.
 */
async function archiveForkValidations(db: Db, fromLedgerIndex: number, toLedgerIndex: number): Promise<void> {
    await db.execute(sql`
        insert into ${ledgerForkValidation} (
            validator_master_key,
            ledger_index,
            ledger_hash,
            status,
            signing_time,
            arrival_time
        )
        select
            raw_validation.validator_master_key,
            raw_validation.ledger_index,
            raw_validation.ledger_hash,
            raw_validation.status,
            raw_validation.signing_time,
            raw_validation.arrival_time
        from ${validation} raw_validation
        where raw_validation.ledger_index >= ${fromLedgerIndex}
            and raw_validation.ledger_index < ${toLedgerIndex}
            and exists (
                select 1
                from ${ledgerBranch} branch
                where branch.ledger_index = raw_validation.ledger_index
                group by branch.ledger_index
                having count(*) > 1
            )
        on conflict (validator_master_key, ledger_index, ledger_hash) do update
        set
            status = case
                when ${ledgerForkValidation.status} = 'full' or excluded.status = 'full' then 'full'
                else ${ledgerForkValidation.status}
            end,
            signing_time = case
                when ${ledgerForkValidation.status} = 'partial' and excluded.status = 'full'
                    then excluded.signing_time
                else ${ledgerForkValidation.signingTime}
            end,
            arrival_time = case
                when ${ledgerForkValidation.status} = 'partial' and excluded.status = 'full'
                    then excluded.arrival_time
                else ${ledgerForkValidation.arrivalTime}
            end
    `);
}

// Private row builders and merge rules
//
function toConfiguredPublisherRows(configuredPublisherMasterKeys: readonly PublisherMasterPublicKey[]) {
    if (configuredPublisherMasterKeys.length === 0) {
        throw new Error('configured publisher rows require at least one publisher');
    }
    return sql.join(
        configuredPublisherMasterKeys.map(
            (publisherMasterKey) => sql`(${publisherMasterPublicKeyToString(publisherMasterKey)})`,
        ),
        sql`, `,
    );
}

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

/** Largest UTC day boundary at or before the given instant. */
function floorToDayUtc(d: Date): Date {
    return new Date(Math.floor(d.getTime() / MILLIS_PER_DAY) * MILLIS_PER_DAY);
}
