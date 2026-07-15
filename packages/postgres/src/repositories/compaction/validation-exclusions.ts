import { parseLedgerIndex, Result, type LedgerIndex } from '@vhs-plus/domain';
import { sql } from 'drizzle-orm';
import type { Db } from '../../db.ts';

export interface ValidationMissingLedgerExclusions {
    readonly count: number;
    readonly firstLedgerIndex: LedgerIndex | null;
    readonly lastLedgerIndex: LedgerIndex | null;
}

/** Count validation-bearing indexes that cannot be rolled up because no live ledger branch was recorded. */
export async function loadValidationMissingLedgerExclusions(
    db: Db,
    oldestPresentStart: number,
    activeStart: number,
): Promise<ValidationMissingLedgerExclusions> {
    const result = await db.execute(sql`
        select
            count(distinct raw_validation.ledger_index)::float8 as count,
            min(raw_validation.ledger_index)::float8 as first_ledger_index,
            max(raw_validation.ledger_index)::float8 as last_ledger_index
        from public.validation raw_validation
        where raw_validation.ledger_index >= ${oldestPresentStart}
            and raw_validation.ledger_index < ${activeStart}
            and not exists (
                select 1
                from public.ledger_branch branch
                where branch.ledger_index = raw_validation.ledger_index
            )
    `);
    const row = result.rows[0];
    if (
        typeof row !== 'object' ||
        row === null ||
        !('count' in row) ||
        !('first_ledger_index' in row) ||
        !('last_ledger_index' in row) ||
        typeof row.count !== 'number' ||
        !Number.isSafeInteger(row.count) ||
        row.count < 0
    ) {
        throw new Error('validation missing-ledger exclusion query returned an invalid row');
    }
    return {
        count: row.count,
        firstLedgerIndex: parseNullableLedgerIndex(row.first_ledger_index),
        lastLedgerIndex: parseNullableLedgerIndex(row.last_ledger_index),
    };
}

function parseNullableLedgerIndex(value: unknown): LedgerIndex | null {
    if (value === null) return null;
    const parsed = parseLedgerIndex(value);
    if (Result.isError(parsed)) throw new Error('validation missing-ledger exclusion query returned an invalid index');
    return parsed.value;
}
