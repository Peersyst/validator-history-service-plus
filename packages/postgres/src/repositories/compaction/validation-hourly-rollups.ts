import {
    parseLedgerIndex,
    publisherMasterPublicKeyToString,
    Result,
    type LedgerIndex,
    type PublisherMasterPublicKey,
} from '@vhs-plus/domain';
import { and, eq, gte, lt, sql, type SQL } from 'drizzle-orm';
import type { Db } from '../../db.ts';
import { validationPartitionRollupHourly, validationRollupHourly } from '../../schema/index.ts';
import { HOUR_BUCKET_SECONDS, MILLIS_PER_HOUR } from '../partitions.ts';
import { floorToHourUtc } from './validation-rollup-coverage.ts';

// Row and operation types
//
export interface ValidationPartitionClassificationDiagnostics {
    readonly excludedInitialUnlLedgerIndexCount: number;
    readonly excludedInitialUnlFirstIndex: LedgerIndex | null;
    readonly excludedInitialUnlLastIndex: LedgerIndex | null;
    readonly excludedInternalUnlLedgerIndexCount: number;
    readonly excludedInternalUnlFirstIndex: LedgerIndex | null;
    readonly excludedInternalUnlLastIndex: LedgerIndex | null;
    readonly cutoverSkippedLedgerIndexCount: number;
    readonly anomalousBelowCursorLedgerIndexCount: number;
    readonly anomalousBelowCursorFirstIndex: LedgerIndex | null;
    readonly anomalousBelowCursorLastIndex: LedgerIndex | null;
}

/** Exact rows produced while classifying one raw partition, before any same-transaction finalization. */
export interface ValidationContributionSummary {
    readonly rowCount: number;
    readonly distinctValidatorCount: number;
    readonly hourStart: Date | null;
    readonly hourEndExclusive: Date | null;
}

/** Contribution and exclusion details returned by one raw-partition classification. */
export interface ValidationPartitionClassification {
    readonly contributions: ValidationContributionSummary;
    readonly diagnostics: ValidationPartitionClassificationDiagnostics;
}

/** Exact finalized range and published rollup output returned to the compaction workflow. */
export interface ValidationHourFinalization {
    readonly hoursFinalized: number;
    readonly nextRollupHourStart: Date;
    readonly rollupRowCount: number;
    readonly distinctValidatorCount: number;
}

interface UnlQualificationDiagnostics {
    readonly excludedInitialLedgerIndexCount: number;
    readonly excludedInitialFirstIndex: LedgerIndex | null;
    readonly excludedInitialLastIndex: LedgerIndex | null;
    readonly excludedInternalLedgerIndexCount: number;
    readonly excludedInternalFirstIndex: LedgerIndex | null;
    readonly excludedInternalLastIndex: LedgerIndex | null;
}

interface BelowCursorDiagnostics {
    readonly cutoverSkippedLedgerIndexCount: number;
    readonly anomalousBelowCursorLedgerIndexCount: number;
    readonly anomalousBelowCursorFirstIndex: LedgerIndex | null;
    readonly anomalousBelowCursorLastIndex: LedgerIndex | null;
}

interface ValidationPartitionContributionArgs {
    readonly partitionStart: number;
    readonly partitionEnd: number;
    readonly nextRollupHourStart: Date;
    readonly configuredPublisherMasterKeys: readonly PublisherMasterPublicKey[];
}

const VALIDATION_ARRIVAL_WINDOW_SECONDS = 8;

// Write workflows and state transitions
//
/**
 * Classify one exact raw partition into durable per-hour contributions. A defensive delete makes a
 * savepoint or manually repaired replay idempotent, while the surrounding transaction keeps floor
 * advancement atomic with the replacement.
 */
export async function classifyValidationPartition(
    db: Db,
    args: {
        readonly partitionStart: number;
        readonly partitionEnd: number;
        readonly nextRollupHourStart: Date | null;
        readonly initialRollupHourStart: Date | null;
        readonly configuredPublisherMasterKeys: readonly PublisherMasterPublicKey[];
    },
): Promise<ValidationPartitionClassification> {
    const belowCursor = await loadBelowCursorDiagnostics(db, args);
    const qualification = await loadUnlQualification(db, args);

    await db
        .delete(validationPartitionRollupHourly)
        .where(eq(validationPartitionRollupHourly.partitionStart, args.partitionStart));
    let contributions = emptyContributionSummary();
    if (args.nextRollupHourStart !== null) {
        contributions = await insertPartitionContributions(db, {
            partitionStart: args.partitionStart,
            partitionEnd: args.partitionEnd,
            nextRollupHourStart: args.nextRollupHourStart,
            configuredPublisherMasterKeys: args.configuredPublisherMasterKeys,
        });
    }

    return {
        contributions,
        diagnostics: {
            excludedInitialUnlLedgerIndexCount: qualification.excludedInitialLedgerIndexCount,
            excludedInitialUnlFirstIndex: qualification.excludedInitialFirstIndex,
            excludedInitialUnlLastIndex: qualification.excludedInitialLastIndex,
            excludedInternalUnlLedgerIndexCount: qualification.excludedInternalLedgerIndexCount,
            excludedInternalUnlFirstIndex: qualification.excludedInternalFirstIndex,
            excludedInternalUnlLastIndex: qualification.excludedInternalLastIndex,
            ...belowCursor,
        },
    };
}

/** Publish and consume every contiguous contribution hour proven complete by the frontier. */
export async function finalizeValidationHours(
    db: Db,
    nextRollupHourStart: Date,
    frontier: Date,
): Promise<ValidationHourFinalization> {
    const finalizedEnd = floorToHourUtc(frontier);
    if (finalizedEnd.getTime() <= nextRollupHourStart.getTime()) {
        return { hoursFinalized: 0, nextRollupHourStart, rollupRowCount: 0, distinctValidatorCount: 0 };
    }

    await db
        .delete(validationRollupHourly)
        .where(
            and(
                gte(validationRollupHourly.hourStart, nextRollupHourStart),
                lt(validationRollupHourly.hourStart, finalizedEnd),
            ),
        );
    const published = await publishValidationHours(db, nextRollupHourStart, finalizedEnd);
    await db
        .delete(validationPartitionRollupHourly)
        .where(
            and(
                gte(validationPartitionRollupHourly.hourStart, nextRollupHourStart),
                lt(validationPartitionRollupHourly.hourStart, finalizedEnd),
            ),
        );

    return {
        hoursFinalized: (finalizedEnd.getTime() - nextRollupHourStart.getTime()) / MILLIS_PER_HOUR,
        nextRollupHourStart: finalizedEnd,
        rollupRowCount: published.rowCount,
        distinctValidatorCount: published.distinctValidatorCount,
    };
}

/** Internal query seam used to verify that the production contribution statement prunes partitions. */
export function buildValidationPartitionContributionQuery(args: ValidationPartitionContributionArgs): SQL {
    return validationPartitionContributionQuery(args);
}

// Private DB helpers
//
async function loadUnlQualification(
    db: Db,
    args: {
        readonly partitionStart: number;
        readonly partitionEnd: number;
        readonly nextRollupHourStart: Date | null;
        readonly configuredPublisherMasterKeys: readonly PublisherMasterPublicKey[];
    },
): Promise<UnlQualificationDiagnostics> {
    const configuredPublisherRows = toConfiguredPublisherRows(args.configuredPublisherMasterKeys);
    const afterCursor =
        args.nextRollupHourStart === null ? sql`true` : sql`anchor.close_time >= ${args.nextRollupHourStart}`;
    const result = await db.execute(sql`
        with configured_publishers(publisher_id) as (
            select distinct publisher_id
            from (values ${configuredPublisherRows}) configured(publisher_id)
        ),
        initial_eligibility as (
            select min(coalesce(ul.effective_time, ul.accepted_at)) as eligibility_time
            from public.unl_list ul
            join configured_publishers configured on configured.publisher_id = ul.publisher_id
            where coalesce(ul.effective_time, ul.accepted_at) < ul.expiration_time
        ),
        anchors as (
            select branch.ledger_index, min(branch.close_time) as close_time
            from public.ledger_branch branch
            where branch.ledger_index >= ${args.partitionStart}
                and branch.ledger_index < ${args.partitionEnd}
            group by branch.ledger_index
        ),
        partition_indexes as (
            select anchor.ledger_index
            from anchors anchor
            where ${afterCursor}
        ),
        branch_qualification as (
            select
                branch.ledger_index,
                branch.close_time,
                initial_eligibility.eligibility_time,
                exists (
                    select 1
                    from configured_publishers configured
                    where exists (
                        select 1
                        from public.unl_list ul
                        where ul.publisher_id = configured.publisher_id
                            and coalesce(ul.effective_time, ul.accepted_at) <= branch.close_time
                            and branch.close_time < ul.expiration_time
                    )
                ) as qualified
            from public.ledger_branch branch
            join partition_indexes partition_index on partition_index.ledger_index = branch.ledger_index
            cross join initial_eligibility
        ),
        index_qualification as (
            select
                ledger_index,
                bool_and(qualified) as qualified,
                bool_or(
                    not qualified
                    and (eligibility_time is null or close_time < eligibility_time)
                ) as before_initial_eligibility
            from branch_qualification
            group by ledger_index
        )
        select
            count(*) filter (
                where not qualified and before_initial_eligibility
            )::float8 as excluded_initial_count,
            min(ledger_index) filter (
                where not qualified and before_initial_eligibility
            )::float8 as excluded_initial_first_index,
            max(ledger_index) filter (
                where not qualified and before_initial_eligibility
            )::float8 as excluded_initial_last_index,
            count(*) filter (
                where not qualified and not before_initial_eligibility
            )::float8 as excluded_internal_count,
            min(ledger_index) filter (
                where not qualified and not before_initial_eligibility
            )::float8 as excluded_internal_first_index,
            max(ledger_index) filter (
                where not qualified and not before_initial_eligibility
            )::float8 as excluded_internal_last_index
        from index_qualification
    `);
    const row = result.rows[0];
    return {
        excludedInitialLedgerIndexCount: diagnosticCount(row, 'excluded_initial_count'),
        excludedInitialFirstIndex: parseNullableLedgerIndex(diagnosticValue(row, 'excluded_initial_first_index')),
        excludedInitialLastIndex: parseNullableLedgerIndex(diagnosticValue(row, 'excluded_initial_last_index')),
        excludedInternalLedgerIndexCount: diagnosticCount(row, 'excluded_internal_count'),
        excludedInternalFirstIndex: parseNullableLedgerIndex(diagnosticValue(row, 'excluded_internal_first_index')),
        excludedInternalLastIndex: parseNullableLedgerIndex(diagnosticValue(row, 'excluded_internal_last_index')),
    };
}

async function loadBelowCursorDiagnostics(
    db: Db,
    args: {
        readonly partitionStart: number;
        readonly partitionEnd: number;
        readonly nextRollupHourStart: Date | null;
        readonly initialRollupHourStart: Date | null;
    },
): Promise<BelowCursorDiagnostics> {
    if (args.nextRollupHourStart === null || args.initialRollupHourStart === null) {
        return emptyBelowCursorDiagnostics();
    }
    const result = await db.execute(sql`
        with anchors as (
            select branch.ledger_index, min(branch.close_time) as close_time
            from public.ledger_branch branch
            where branch.ledger_index >= ${args.partitionStart}
                and branch.ledger_index < ${args.partitionEnd}
            group by branch.ledger_index
        )
        select
            count(*) filter (where close_time < ${args.initialRollupHourStart})::float8 as cutover_count,
            count(*) filter (
                where close_time >= ${args.initialRollupHourStart}
                    and close_time < ${args.nextRollupHourStart}
            )::float8 as anomalous_count,
            min(ledger_index) filter (
                where close_time >= ${args.initialRollupHourStart}
                    and close_time < ${args.nextRollupHourStart}
            )::float8 as anomalous_first_index,
            max(ledger_index) filter (
                where close_time >= ${args.initialRollupHourStart}
                    and close_time < ${args.nextRollupHourStart}
            )::float8 as anomalous_last_index
        from anchors
    `);
    const row = result.rows[0];
    return {
        cutoverSkippedLedgerIndexCount: diagnosticCount(row, 'cutover_count'),
        anomalousBelowCursorLedgerIndexCount: diagnosticCount(row, 'anomalous_count'),
        anomalousBelowCursorFirstIndex: parseNullableLedgerIndex(diagnosticValue(row, 'anomalous_first_index')),
        anomalousBelowCursorLastIndex: parseNullableLedgerIndex(diagnosticValue(row, 'anomalous_last_index')),
    };
}

async function insertPartitionContributions(
    db: Db,
    args: ValidationPartitionContributionArgs,
): Promise<ValidationContributionSummary> {
    const result = await db.execute(buildValidationPartitionContributionQuery(args));
    return parseContributionSummary(result.rows[0]);
}

function validationPartitionContributionQuery(args: ValidationPartitionContributionArgs): SQL {
    const configuredPublisherRows = toConfiguredPublisherRows(args.configuredPublisherMasterKeys);
    return sql`with inserted as (
        insert into public.validation_partition_rollup_hourly (
            partition_start, validator_master_key, hour_start,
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
            where branch.ledger_index >= ${args.partitionStart}
                and branch.ledger_index < ${args.partitionEnd}
            group by branch.ledger_index
            having min(branch.close_time) >= ${args.nextRollupHourStart}
                and not exists (
                    select 1
                    from public.ledger_branch candidate_branch
                    where candidate_branch.ledger_index = branch.ledger_index
                        and not exists (
                            select 1
                            from configured_publishers configured
                            where exists (
                                select 1
                                from public.unl_list ul
                                where ul.publisher_id = configured.publisher_id
                                    and coalesce(ul.effective_time, ul.accepted_at) <= candidate_branch.close_time
                                    and candidate_branch.close_time < ul.expiration_time
                            )
                        )
                )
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
            select distinct selected.ledger_index, ule.validator_master_key
            from selected_lists selected
            join public.unl_list_entry ule
                on ule.publisher_id = selected.publisher_id
                and ule.list_sequence = selected.list_sequence
            where not exists (
                select 1
                from public.negative_unl nu
                where nu.validator_master_key = ule.validator_master_key
                    and nu.disabled_from_index <= selected.ledger_index
                    and (nu.disabled_to_index is null or selected.ledger_index < nu.disabled_to_index)
            )
        ),
        observed_validators as (
            select distinct raw_validation.ledger_index, raw_validation.validator_master_key
            from public.validation raw_validation
            join ledger_indexes ledger_index on ledger_index.ledger_index = raw_validation.ledger_index
            where raw_validation.ledger_index >= ${args.partitionStart}
                and raw_validation.ledger_index < ${args.partitionEnd}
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
                    and v.arrival_time <= matching_branch.close_time
                        + make_interval(secs => ${VALIDATION_ARRIVAL_WINDOW_SECONDS})
                ), false) as full_in_window,
                min(extract(epoch from (v.arrival_time - matching_branch.close_time))) filter (
                    where v.status = 'full' and matching_branch.ledger_hash is not null
                ) as confirmed_full_latency_seconds
            from candidates candidate
            join ledger_indexes ledger_index on ledger_index.ledger_index = candidate.ledger_index
            left join expected_membership expected
                on expected.ledger_index = candidate.ledger_index
                and expected.validator_master_key = candidate.validator_master_key
            left join public.validation v
                on v.validator_master_key = candidate.validator_master_key
                and v.ledger_index = candidate.ledger_index
                and v.ledger_index >= ${args.partitionStart}
                and v.ledger_index < ${args.partitionEnd}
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
            ${args.partitionStart},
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
        returning validator_master_key, hour_start
    )
    select
        count(*)::float8 as row_count,
        count(distinct validator_master_key)::float8 as distinct_validator_count,
        min(hour_start) as hour_start,
        max(hour_start) + make_interval(secs => ${HOUR_BUCKET_SECONDS}) as hour_end_exclusive
    from inserted`;
}

async function publishValidationHours(
    db: Db,
    hourStart: Date,
    hourEndExclusive: Date,
): Promise<{ readonly rowCount: number; readonly distinctValidatorCount: number }> {
    const result = await db.execute(sql`
        with published as (
            insert into public.validation_rollup_hourly (
                validator_master_key, hour_start,
                opportunity_count, signed_in_window, full_in_window_observed, late_full_only, partial_only,
                confirmed_full_observed, unconfirmed_full_observed, validation_observed,
                arr_lt_500ms, arr_lt_1s, arr_lt_2s, arr_lt_4s, arr_lt_8s, arr_lt_30s, arr_gte_30s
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
            from public.validation_partition_rollup_hourly
            where hour_start >= ${hourStart}
                and hour_start < ${hourEndExclusive}
            group by validator_master_key, hour_start
            returning validator_master_key
        )
        select
            count(*)::float8 as row_count,
            count(distinct validator_master_key)::float8 as distinct_validator_count
        from published
    `);
    return {
        rowCount: finalizationCount(result.rows[0], 'row_count'),
        distinctValidatorCount: finalizationCount(result.rows[0], 'distinct_validator_count'),
    };
}

function finalizationCount(row: unknown, field: string): number {
    const value = diagnosticValue(row, field);
    if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0) {
        throw new Error('validation finalization query returned an invalid count');
    }
    return value;
}

function emptyBelowCursorDiagnostics(): BelowCursorDiagnostics {
    return {
        cutoverSkippedLedgerIndexCount: 0,
        anomalousBelowCursorLedgerIndexCount: 0,
        anomalousBelowCursorFirstIndex: null,
        anomalousBelowCursorLastIndex: null,
    };
}

function emptyContributionSummary(): ValidationContributionSummary {
    return {
        rowCount: 0,
        distinctValidatorCount: 0,
        hourStart: null,
        hourEndExclusive: null,
    };
}

function parseContributionSummary(row: unknown): ValidationContributionSummary {
    const summary = {
        rowCount: contributionSummaryCount(row, 'row_count'),
        distinctValidatorCount: contributionSummaryCount(row, 'distinct_validator_count'),
        hourStart: contributionSummaryTimestamp(row, 'hour_start'),
        hourEndExclusive: contributionSummaryTimestamp(row, 'hour_end_exclusive'),
    };
    const hasAnyHourBound = summary.hourStart !== null || summary.hourEndExclusive !== null;
    const hasHourRange = summary.hourStart !== null && summary.hourEndExclusive !== null;
    if (
        (summary.rowCount === 0 && hasAnyHourBound) ||
        (summary.rowCount > 0 && !hasHourRange) ||
        summary.distinctValidatorCount > summary.rowCount
    ) {
        throw new Error('validation contribution query returned an inconsistent summary');
    }
    return summary;
}

function contributionSummaryCount(row: unknown, field: string): number {
    const value = diagnosticValue(row, field);
    if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0) {
        throw new Error('validation contribution query returned an invalid count');
    }
    return value;
}

function contributionSummaryTimestamp(row: unknown, field: string): Date | null {
    const value = diagnosticValue(row, field);
    if (value === null) return null;
    if (value instanceof Date && Number.isFinite(value.getTime())) return value;
    if (typeof value === 'string') {
        const parsed = new Date(value);
        if (Number.isFinite(parsed.getTime())) return parsed;
    }
    throw new Error('validation contribution query returned an invalid hour range');
}

function diagnosticCount(row: unknown, field: string): number {
    const value = diagnosticValue(row, field);
    if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0) {
        throw new Error('validation classification diagnostic query returned an invalid count');
    }
    return value;
}

function diagnosticValue(row: unknown, field: string): unknown {
    if (typeof row !== 'object' || row === null || !(field in row)) {
        throw new Error('validation classification diagnostic query returned an invalid row');
    }
    return (row as Record<string, unknown>)[field];
}

function parseNullableLedgerIndex(value: unknown): LedgerIndex | null {
    if (value === null) return null;
    const parsed = parseLedgerIndex(value);
    if (Result.isError(parsed)) throw new Error('validation classification query returned an invalid ledger index');
    return parsed.value;
}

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
