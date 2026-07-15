import { and, gte, lt, sql } from 'drizzle-orm';
import type { Db } from '../../db.ts';
import { validationRollupDaily, validationRollupHourly } from '../../schema/index.ts';
import { DAY_BUCKET_SECONDS } from '../partitions.ts';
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
    const dayStartExpression = sql<Date>`to_timestamp(
        floor(extract(epoch from ${validationRollupHourly.hourStart}) / ${DAY_BUCKET_SECONDS}) * ${DAY_BUCKET_SECONDS}
    )`;
    const rows = await db
        .insert(validationRollupDaily)
        .select(
            db
                .select({
                    validatorMasterKey: validationRollupHourly.validatorMasterKey,
                    dayStart: dayStartExpression.as('day_start'),
                    opportunityCount: sql<number>`sum(${validationRollupHourly.opportunityCount})::int`.as(
                        'opportunity_count',
                    ),
                    signedInWindow: sql<number>`sum(${validationRollupHourly.signedInWindow})::int`.as(
                        'signed_in_window',
                    ),
                    fullInWindowObserved: sql<number>`sum(${validationRollupHourly.fullInWindowObserved})::int`.as(
                        'full_in_window_observed',
                    ),
                    lateFullOnly: sql<number>`sum(${validationRollupHourly.lateFullOnly})::int`.as('late_full_only'),
                    partialOnly: sql<number>`sum(${validationRollupHourly.partialOnly})::int`.as('partial_only'),
                    confirmedFullObserved: sql<number>`sum(${validationRollupHourly.confirmedFullObserved})::int`.as(
                        'confirmed_full_observed',
                    ),
                    unconfirmedFullObserved:
                        sql<number>`sum(${validationRollupHourly.unconfirmedFullObserved})::int`.as(
                            'unconfirmed_full_observed',
                        ),
                    validationObserved: sql<number>`sum(${validationRollupHourly.validationObserved})::int`.as(
                        'validation_observed',
                    ),
                    arrLt500ms: sql<number>`sum(${validationRollupHourly.arrLt500ms})::int`.as('arr_lt_500ms'),
                    arrLt1s: sql<number>`sum(${validationRollupHourly.arrLt1s})::int`.as('arr_lt_1s'),
                    arrLt2s: sql<number>`sum(${validationRollupHourly.arrLt2s})::int`.as('arr_lt_2s'),
                    arrLt4s: sql<number>`sum(${validationRollupHourly.arrLt4s})::int`.as('arr_lt_4s'),
                    arrLt8s: sql<number>`sum(${validationRollupHourly.arrLt8s})::int`.as('arr_lt_8s'),
                    arrLt30s: sql<number>`sum(${validationRollupHourly.arrLt30s})::int`.as('arr_lt_30s'),
                    arrGte30s: sql<number>`sum(${validationRollupHourly.arrGte30s})::int`.as('arr_gte_30s'),
                })
                .from(validationRollupHourly)
                .where(
                    and(
                        gte(validationRollupHourly.hourStart, firstDayToRebuild),
                        lt(validationRollupHourly.hourStart, completeDaysEnd),
                    ),
                )
                .groupBy(validationRollupHourly.validatorMasterKey, sql`2`),
        )
        .returning({ dayStart: validationRollupDaily.dayStart });
    return new Set(rows.map((row) => row.dayStart.getTime())).size;
}

/** Largest UTC day boundary at or before the given instant. */
function floorToDayUtc(d: Date): Date {
    return new Date(Math.floor(d.getTime() / MILLIS_PER_DAY) * MILLIS_PER_DAY);
}
