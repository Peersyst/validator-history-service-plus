import { publisherMasterPublicKeyToString, type PublisherMasterPublicKey } from '@vhs-plus/domain';
import { and, gte, lt, sql } from 'drizzle-orm';
import type { Db } from '../../db.ts';
import { validationRollupHourly } from '../../schema/index.ts';
import { HOUR_BUCKET_SECONDS } from '../partitions.ts';
import { distinctCount } from './rollup-count.ts';
import type { CoveredHourRange } from './validation-rollup-coverage.ts';

type ValidationHourlyRollupResult =
    | { readonly kind: 'complete'; readonly hoursRecomputed: number }
    | { readonly kind: 'unl_coverage_required' };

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
        return { kind: 'complete', hoursRecomputed: 0 };
    }
    if (
        !(await hasUnlCoverageForEveryBranch(
            db,
            args.coveredHours,
            args.oldestPresentStart,
            args.activeStart,
            args.configuredPublisherMasterKeys,
        ))
    ) {
        return { kind: 'unl_coverage_required' };
    }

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
        firstCoveredHour: args.coveredHours.first,
        coveredEnd: args.coveredHours.end,
        configuredPublisherMasterKeys: args.configuredPublisherMasterKeys,
    });
    return { kind: 'complete', hoursRecomputed };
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
