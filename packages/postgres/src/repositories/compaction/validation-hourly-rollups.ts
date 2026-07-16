import {
    parseLedgerIndex,
    publisherMasterPublicKeyToString,
    Result,
    type LedgerIndex,
    type PublisherMasterPublicKey,
} from '@vhs-plus/domain';
import { and, gte, lt, sql } from 'drizzle-orm';
import type { Db } from '../../db.ts';
import { validationRollupHourly } from '../../schema/index.ts';
import { HOUR_BUCKET_SECONDS } from '../partitions.ts';
import { distinctCount } from './rollup-count.ts';
import type { CoveredHourRange } from './validation-rollup-coverage.ts';

interface ValidationHourlyRollupResult {
    readonly kind: 'complete';
    readonly hoursRecomputed: number;
    readonly excludedInitialUnlLedgerIndexCount: number;
    readonly excludedInitialUnlFirstIndex: LedgerIndex | null;
    readonly excludedInitialUnlLastIndex: LedgerIndex | null;
    readonly excludedInternalUnlLedgerIndexCount: number;
    readonly excludedInternalUnlFirstIndex: LedgerIndex | null;
    readonly excludedInternalUnlLastIndex: LedgerIndex | null;
}

interface UnlQualification {
    readonly firstQualifiedLedgerIndex: LedgerIndex | null;
    readonly excludedInitialLedgerIndexCount: number;
    readonly excludedInitialFirstIndex: LedgerIndex | null;
    readonly excludedInitialLastIndex: LedgerIndex | null;
    readonly excludedInternalLedgerIndexCount: number;
    readonly excludedInternalFirstIndex: LedgerIndex | null;
    readonly excludedInternalLastIndex: LedgerIndex | null;
}

const VALIDATION_ARRIVAL_WINDOW_SECONDS = 8;

/**
 * Qualify the covered branches against configured publisher history, then replace all covered hourly rows.
 * Keeping qualification and classification in one module makes their eligible-list semantics change together.
 */
export async function rebuildValidationHourlyRollups(
    db: Db,
    args: {
        readonly coveredHours: CoveredHourRange | null;
        readonly oldestPresentStart: number;
        readonly activeStart: number;
        readonly configuredPublisherMasterKeys: readonly PublisherMasterPublicKey[];
    },
): Promise<ValidationHourlyRollupResult> {
    if (args.coveredHours === null) {
        return completeResult(0, emptyUnlQualification());
    }
    const qualification = await loadUnlQualification(
        db,
        args.coveredHours,
        args.oldestPresentStart,
        args.activeStart,
        args.configuredPublisherMasterKeys,
    );

    await db
        .delete(validationRollupHourly)
        .where(
            and(
                gte(validationRollupHourly.hourStart, args.coveredHours.first),
                lt(validationRollupHourly.hourStart, args.coveredHours.end),
            ),
        );
    const hoursRecomputed = await insertHourlyRollups(db, {
        oldestPresentStart: args.oldestPresentStart,
        activeStart: args.activeStart,
        firstQualifiedLedgerIndex: qualification.firstQualifiedLedgerIndex,
        firstCoveredHour: args.coveredHours.first,
        coveredEnd: args.coveredHours.end,
        configuredPublisherMasterKeys: args.configuredPublisherMasterKeys,
    });
    return completeResult(hoursRecomputed, qualification);
}

/** Classify indexes without an eligible configured publisher as pre-eligibility or later coverage gaps. */
async function loadUnlQualification(
    db: Db,
    range: CoveredHourRange,
    oldestPresentStart: number,
    activeStart: number,
    configuredPublisherMasterKeys: readonly PublisherMasterPublicKey[],
): Promise<UnlQualification> {
    const configuredPublisherRows = toConfiguredPublisherRows(configuredPublisherMasterKeys);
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
        covered_indexes as (
            select branch.ledger_index
            from public.ledger_branch branch
            where branch.ledger_index >= ${oldestPresentStart}
                and branch.ledger_index < ${activeStart}
            group by branch.ledger_index
            having min(branch.close_time) >= ${range.first}
                and min(branch.close_time) < ${range.end}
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
            join covered_indexes covered on covered.ledger_index = branch.ledger_index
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
        ),
        frontier as (
            select min(ledger_index) filter (where qualified) as first_qualified_ledger_index
            from index_qualification
        )
        select
            count(index_qualification.ledger_index)::float8 as total,
            frontier.first_qualified_ledger_index::float8 as first_qualified_ledger_index,
            count(index_qualification.ledger_index) filter (
                where not index_qualification.qualified and index_qualification.before_initial_eligibility
            )::float8 as excluded_initial_count,
            min(index_qualification.ledger_index) filter (
                where not index_qualification.qualified and index_qualification.before_initial_eligibility
            )::float8 as excluded_initial_first_index,
            max(index_qualification.ledger_index) filter (
                where not index_qualification.qualified and index_qualification.before_initial_eligibility
            )::float8 as excluded_initial_last_index,
            count(index_qualification.ledger_index) filter (
                where not index_qualification.qualified and not index_qualification.before_initial_eligibility
            )::float8 as excluded_internal_count,
            min(index_qualification.ledger_index) filter (
                where not index_qualification.qualified and not index_qualification.before_initial_eligibility
            )::float8 as excluded_internal_first_index,
            max(index_qualification.ledger_index) filter (
                where not index_qualification.qualified and not index_qualification.before_initial_eligibility
            )::float8 as excluded_internal_last_index
        from frontier
        left join index_qualification on true
        group by frontier.first_qualified_ledger_index
    `);
    const row = result.rows[0];
    if (
        typeof row !== 'object' ||
        row === null ||
        !('total' in row) ||
        !('first_qualified_ledger_index' in row) ||
        !('excluded_initial_count' in row) ||
        !('excluded_initial_first_index' in row) ||
        !('excluded_initial_last_index' in row) ||
        !('excluded_internal_count' in row) ||
        !('excluded_internal_first_index' in row) ||
        !('excluded_internal_last_index' in row) ||
        typeof row.total !== 'number' ||
        !Number.isSafeInteger(row.total) ||
        row.total < 0 ||
        typeof row.excluded_initial_count !== 'number' ||
        !Number.isSafeInteger(row.excluded_initial_count) ||
        row.excluded_initial_count < 0 ||
        typeof row.excluded_internal_count !== 'number' ||
        !Number.isSafeInteger(row.excluded_internal_count) ||
        row.excluded_internal_count < 0
    ) {
        throw new Error('branch UNL qualification query returned an invalid row');
    }
    return {
        firstQualifiedLedgerIndex: parseNullableLedgerIndex(row.first_qualified_ledger_index),
        excludedInitialLedgerIndexCount: row.excluded_initial_count,
        excludedInitialFirstIndex: parseNullableLedgerIndex(row.excluded_initial_first_index),
        excludedInitialLastIndex: parseNullableLedgerIndex(row.excluded_initial_last_index),
        excludedInternalLedgerIndexCount: row.excluded_internal_count,
        excludedInternalFirstIndex: parseNullableLedgerIndex(row.excluded_internal_first_index),
        excludedInternalLastIndex: parseNullableLedgerIndex(row.excluded_internal_last_index),
    };
}

/**
 * Build one classification per candidate validator and ledger index, then sum by hour. Candidates are the
 * union of configured-publisher membership and raw observations. Membership alone controls opportunities.
 * Observed classifications cover every candidate. The earliest branch close anchors the time bucket, while
 * validation latency stays relative to its matching branch and never selects a winning hash.
 */
async function insertHourlyRollups(
    db: Db,
    args: {
        readonly oldestPresentStart: number;
        readonly activeStart: number;
        readonly firstQualifiedLedgerIndex: LedgerIndex | null;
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
                    and branch.ledger_index >= ${args.firstQualifiedLedgerIndex ?? args.activeStart}
                    and branch.ledger_index < ${args.activeStart}
                group by branch.ledger_index
                having min(branch.close_time) >= ${args.firstCoveredHour}
                    and min(branch.close_time) < ${args.coveredEnd}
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
                                        and coalesce(ul.effective_time, ul.accepted_at)
                                            <= candidate_branch.close_time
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
            -- selected_lists already carries only ledger indexes from ledger_indexes, so membership must not
            -- re-join ledger_indexes: the planner estimates that CTE near one row (the HAVING over
            -- min(close_time) blinds it) while it really holds every in-hour ledger, and the extra join turns
            -- into a quadratic nested loop that re-runs the UNL list selection per pair.
            expected_membership as (
                select distinct
                    selected.ledger_index,
                    ule.validator_master_key
                from selected_lists selected
                join unl_list_entry ule
                    on ule.publisher_id = selected.publisher_id
                    and ule.list_sequence = selected.list_sequence
                where not exists (
                    select 1
                    from negative_unl nu
                    where nu.validator_master_key = ule.validator_master_key
                        and nu.disabled_from_index <= selected.ledger_index
                        and (nu.disabled_to_index is null or selected.ledger_index < nu.disabled_to_index)
                )
            ),
            -- This ledger_indexes join is safe to keep: unlike expected_membership there is no correlated
            -- lateral downstream to re-run per pair, the planner hashes the small CTE and probes it during
            -- one partition scan, and on incremental ticks (covered hours much narrower than the present
            -- window) it keeps out-of-hour pairs from inflating candidates before evidence drops them.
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

function completeResult(hoursRecomputed: number, qualification: UnlQualification): ValidationHourlyRollupResult {
    return {
        kind: 'complete',
        hoursRecomputed,
        excludedInitialUnlLedgerIndexCount: qualification.excludedInitialLedgerIndexCount,
        excludedInitialUnlFirstIndex: qualification.excludedInitialFirstIndex,
        excludedInitialUnlLastIndex: qualification.excludedInitialLastIndex,
        excludedInternalUnlLedgerIndexCount: qualification.excludedInternalLedgerIndexCount,
        excludedInternalUnlFirstIndex: qualification.excludedInternalFirstIndex,
        excludedInternalUnlLastIndex: qualification.excludedInternalLastIndex,
    };
}

function emptyUnlQualification(): UnlQualification {
    return {
        firstQualifiedLedgerIndex: null,
        excludedInitialLedgerIndexCount: 0,
        excludedInitialFirstIndex: null,
        excludedInitialLastIndex: null,
        excludedInternalLedgerIndexCount: 0,
        excludedInternalFirstIndex: null,
        excludedInternalLastIndex: null,
    };
}

function parseNullableLedgerIndex(value: unknown): LedgerIndex | null {
    if (value === null) return null;
    const parsed = parseLedgerIndex(value);
    if (Result.isError(parsed)) throw new Error('branch UNL qualification query returned an invalid ledger index');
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
