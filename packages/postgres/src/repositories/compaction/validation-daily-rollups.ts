import { and, gte, lt, sql } from 'drizzle-orm';
import type { Db } from '../../db.ts';
import { validationRollupDaily, validationRollupHourly } from '../../schema/index.ts';
import { DAY_BUCKET_SECONDS } from '../partitions.ts';

const MILLIS_PER_DAY = DAY_BUCKET_SECONDS * 1000;

// Write workflows and state transitions
//
/** Rebuild only UTC days that became complete while the immutable hourly cursor advanced. */
export async function rebuildFinalizedValidationDays(
    db: Db,
    previousRollupHourStart: Date,
    nextRollupHourStart: Date,
): Promise<void> {
    const firstDay = floorToDayUtc(previousRollupHourStart);
    const completeDaysEnd = floorToDayUtc(nextRollupHourStart);
    if (firstDay.getTime() >= completeDaysEnd.getTime()) return;

    await db
        .delete(validationRollupDaily)
        .where(and(gte(validationRollupDaily.dayStart, firstDay), lt(validationRollupDaily.dayStart, completeDaysEnd)));
    const dayStartExpression = sql<Date>`to_timestamp(
        floor(extract(epoch from ${validationRollupHourly.hourStart}) / ${DAY_BUCKET_SECONDS}) * ${DAY_BUCKET_SECONDS}
    )`;
    await db.insert(validationRollupDaily).select(
        db
            .select({
                validatorMasterKey: validationRollupHourly.validatorMasterKey,
                dayStart: dayStartExpression.as('day_start'),
                opportunityCount: sumInt(validationRollupHourly.opportunityCount).as('opportunity_count'),
                signedInWindow: sumInt(validationRollupHourly.signedInWindow).as('signed_in_window'),
                fullInWindowObserved: sumInt(validationRollupHourly.fullInWindowObserved).as('full_in_window_observed'),
                lateFullOnly: sumInt(validationRollupHourly.lateFullOnly).as('late_full_only'),
                partialOnly: sumInt(validationRollupHourly.partialOnly).as('partial_only'),
                confirmedFullObserved: sumInt(validationRollupHourly.confirmedFullObserved).as(
                    'confirmed_full_observed',
                ),
                unconfirmedFullObserved: sumInt(validationRollupHourly.unconfirmedFullObserved).as(
                    'unconfirmed_full_observed',
                ),
                validationObserved: sumInt(validationRollupHourly.validationObserved).as('validation_observed'),
                arrLt500ms: sumInt(validationRollupHourly.arrLt500ms).as('arr_lt_500ms'),
                arrLt1s: sumInt(validationRollupHourly.arrLt1s).as('arr_lt_1s'),
                arrLt2s: sumInt(validationRollupHourly.arrLt2s).as('arr_lt_2s'),
                arrLt4s: sumInt(validationRollupHourly.arrLt4s).as('arr_lt_4s'),
                arrLt8s: sumInt(validationRollupHourly.arrLt8s).as('arr_lt_8s'),
                arrLt30s: sumInt(validationRollupHourly.arrLt30s).as('arr_lt_30s'),
                arrGte30s: sumInt(validationRollupHourly.arrGte30s).as('arr_gte_30s'),
            })
            .from(validationRollupHourly)
            .where(
                and(
                    gte(validationRollupHourly.hourStart, firstDay),
                    lt(validationRollupHourly.hourStart, completeDaysEnd),
                ),
            )
            .groupBy(validationRollupHourly.validatorMasterKey, sql`2`),
    );
}

// Private row builders and merge rules
//
function floorToDayUtc(d: Date): Date {
    return new Date(Math.floor(d.getTime() / MILLIS_PER_DAY) * MILLIS_PER_DAY);
}

function sumInt(column: unknown) {
    return sql<number>`sum(${column})::int`;
}
