import { parseLedgerIndex, Result, type LedgerIndex } from '@vhs-plus/domain';
import { and, countDistinct, eq, gte, lt, max, min, notExists } from 'drizzle-orm';
import type { Db } from '../../db.ts';
import { ledgerBranch, validation } from '../../schema/index.ts';

// Row and operation types
//
export interface ValidationMissingLedgerExclusions {
    readonly count: number;
    readonly firstLedgerIndex: LedgerIndex | null;
    readonly lastLedgerIndex: LedgerIndex | null;
}

// Public reads
//
/** Count validation-bearing indexes in one selected partition that have no recorded ledger branch. */
export async function loadValidationMissingLedgerExclusions(
    db: Db,
    partitionStart: number,
    partitionEnd: number,
): Promise<ValidationMissingLedgerExclusions> {
    const [row] = await db
        .select({
            count: countDistinct(validation.ledgerIndex),
            firstLedgerIndex: min(validation.ledgerIndex),
            lastLedgerIndex: max(validation.ledgerIndex),
        })
        .from(validation)
        .where(
            and(
                gte(validation.ledgerIndex, partitionStart),
                lt(validation.ledgerIndex, partitionEnd),
                notExists(
                    db
                        .select({ ledgerIndex: ledgerBranch.ledgerIndex })
                        .from(ledgerBranch)
                        .where(eq(ledgerBranch.ledgerIndex, validation.ledgerIndex)),
                ),
            ),
        );
    if (row === undefined || !Number.isSafeInteger(row.count) || row.count < 0) {
        throw new Error('validation missing-ledger exclusion query returned an invalid row');
    }
    return {
        count: row.count,
        firstLedgerIndex: parseNullableLedgerIndex(row.firstLedgerIndex),
        lastLedgerIndex: parseNullableLedgerIndex(row.lastLedgerIndex),
    };
}

// Private row builders and merge rules
//
function parseNullableLedgerIndex(value: unknown): LedgerIndex | null {
    if (value === null) return null;
    const parsed = parseLedgerIndex(value);
    if (Result.isError(parsed)) throw new Error('validation missing-ledger exclusion query returned an invalid index');
    return parsed.value;
}
