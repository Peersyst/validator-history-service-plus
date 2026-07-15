import { sql } from 'drizzle-orm';
import type { Db } from '../../db.ts';
import { validationPartitionEnd } from '../../validation-partitioning.ts';
import { MILLIS_PER_HOUR } from '../partitions.ts';

interface ValidationRollupCoverage {
    // Upper close-time frontier: hours with hourEnd <= this are fully covered. The hour containing it
    // is always excluded because that frontier hour is still being written.
    readonly upper: Date;
    // Lower close-time frontier: min close of the oldest present partition. Its hour is included only
    // while the zero raw-floor sentinel proves that no earlier partition has been dropped.
    readonly lower: Date;
}

export interface CoveredHourRange {
    readonly first: Date;
    readonly end: Date;
}

type CoverageLowerBoundary = 'observer_start' | 'retention_floor';

/**
 * Establish the covered close-time window from one deterministic anchor per ledger index. The anchor is
 * the earliest corroborated branch close time, which is commutative and never chooses a winning hash.
 * coverageUpper is the minimum anchor in the active partition, where writing is still happening. When
 * the active partition has no ledger index yet, the frontier collapses to the newest complete anchor.
 * The hour containing it remains excluded. coverageLower is the first live branch anchor anywhere in
 * the complete range, so an unanchored old partition cannot hide later UNL safety checks.
 */
export async function loadValidationRollupCoverage(
    db: Db,
    oldestPresentStart: number,
    activeStart: number,
): Promise<ValidationRollupCoverage | null> {
    const activeEnd = validationPartitionEnd(activeStart);

    const activeMin = await boundedOpportunityTime(db, activeStart, activeEnd, 'min');
    const completeMax = await boundedOpportunityTime(db, oldestPresentStart, activeStart, 'max');
    const completeMin = await boundedOpportunityTime(db, oldestPresentStart, activeStart, 'min');

    const upper = activeMin ?? completeMax;
    if (upper === null || completeMin === null) return null;

    return { upper, lower: completeMin };
}

/** Fully covered UTC-hour range between the lower and upper ledger-close frontiers. */
export function coveredHourRange(
    coverage: ValidationRollupCoverage,
    lowerBoundary: CoverageLowerBoundary,
): CoveredHourRange | null {
    const first = lowerBoundary === 'observer_start' ? floorToHourUtc(coverage.lower) : ceilToHourUtc(coverage.lower);
    const end = floorToHourUtc(coverage.upper);
    return first.getTime() < end.getTime() ? { first, end } : null;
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
    let value: Date | null = null;
    if (row.value instanceof Date) {
        value = row.value;
    } else if (typeof row.value === 'string') {
        value = new Date(row.value);
    }
    if (value === null || !Number.isFinite(value.getTime())) {
        throw new Error('ledger opportunity-time aggregate returned an invalid timestamp');
    }
    return value;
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
