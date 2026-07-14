import { and, gte, lt, sql } from 'drizzle-orm';
import type { Db } from '../../db.ts';
import { validationRollupDaily } from '../../schema/index.ts';
import { DAY_BUCKET_SECONDS } from '../partitions.ts';
import { distinctCount } from './rollup-count.ts';
import type { CoveredHourRange } from './validation-rollup-coverage.ts';

const MILLIS_PER_DAY = DAY_BUCKET_SECONDS * 1000;

/**
 * Replace every UTC day closed by the upper coverage frontier by summing persisted hourly counters.
 *
 * Hourly rows are the carry-forward state between sub-day compaction runs. A run commits each covered
 * hour before any source partition can drop, and runtime config keeps hourly rows for at least two days.
 * Therefore, when the upper frontier crosses midnight, hours written by earlier runs are still present.
 * Starting at the day containing firstCoveredHour deliberately includes those rows. On the observer's
 * first partial day there are no earlier observer-relative facts, so the same sum remains exact.
 */
export async function rebuildValidationDailyRollups(db: Db, coveredHours: CoveredHourRange | null): Promise<number> {
    if (coveredHours === null) return 0;

    const firstDayToRebuild = floorToDayUtc(coveredHours.first);
    const completeDaysEnd = floorToDayUtc(coveredHours.end);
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

/** Largest UTC day boundary at or before the given instant. */
function floorToDayUtc(d: Date): Date {
    return new Date(Math.floor(d.getTime() / MILLIS_PER_DAY) * MILLIS_PER_DAY);
}
