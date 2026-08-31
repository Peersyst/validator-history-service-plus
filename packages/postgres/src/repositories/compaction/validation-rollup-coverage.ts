import { and, gte, lt, min, sql } from 'drizzle-orm';
import type { Db } from '../../db.ts';
import { ledgerBranch } from '../../schema/index.ts';
import { MILLIS_PER_HOUR } from '../partitions.ts';

// Public reads
//
/** Oldest observer anchor still present in the retained ledger range. */
export async function loadOldestValidationAnchor(
    db: Db,
    fromLedgerIndex: number,
    toLedgerIndex: number,
): Promise<Date | null> {
    return boundedOpportunityTime(db, fromLedgerIndex, toLedgerIndex);
}

/**
 * Minimum observer anchor over the entire unclassified ledger range. Missing anchors do not enter
 * the aggregate and therefore cannot stall the contiguous hour frontier.
 */
export async function loadValidationFinalizationFrontier(
    db: Db,
    classifiedFloorLedgerIndex: number,
    activePartitionEnd: number,
): Promise<Date | null> {
    if (classifiedFloorLedgerIndex >= activePartitionEnd) return null;
    return boundedOpportunityTime(db, classifiedFloorLedgerIndex, activePartitionEnd);
}

/** Smallest hour-bucket boundary at or after the given instant. */
export function ceilToHourUtc(d: Date): Date {
    const floor = floorToHourUtc(d);
    return floor.getTime() < d.getTime() ? new Date(floor.getTime() + MILLIS_PER_HOUR) : floor;
}

/** Largest hour-bucket boundary at or before the given instant, epoch-floored to match SQL. */
export function floorToHourUtc(d: Date): Date {
    return new Date(Math.floor(d.getTime() / MILLIS_PER_HOUR) * MILLIS_PER_HOUR);
}

// Private DB helpers
//
async function boundedOpportunityTime(db: Db, fromLedgerIndex: number, toLedgerIndex: number): Promise<Date | null> {
    const anchors = db
        .select({ closeTime: min(ledgerBranch.closeTime).as('close_time') })
        .from(ledgerBranch)
        .where(and(gte(ledgerBranch.ledgerIndex, fromLedgerIndex), lt(ledgerBranch.ledgerIndex, toLedgerIndex)))
        .groupBy(ledgerBranch.ledgerIndex)
        .as('anchor');
    const [row] = await db.select({ value: sql<Date | null>`min(${anchors.closeTime})` }).from(anchors);
    if (row === undefined) {
        throw new Error('ledger opportunity-time aggregate returned an invalid row');
    }
    return parseNullableTimestamp(row.value);
}

function parseNullableTimestamp(value: unknown): Date | null {
    if (value === null) return null;
    if (value instanceof Date && Number.isFinite(value.getTime())) return value;
    if (typeof value === 'string') {
        const parsed = new Date(value);
        if (Number.isFinite(parsed.getTime())) return parsed;
    }
    throw new Error('ledger opportunity-time aggregate returned an invalid timestamp');
}
