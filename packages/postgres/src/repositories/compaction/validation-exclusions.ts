import { parseLedgerIndex, Result, type LedgerIndex } from '@vhs-plus/domain';
import { and, countDistinct, eq, gte, lt, max, min, notExists } from 'drizzle-orm';
import type { Db } from '../../db.ts';
import { ledgerBranch, validation } from '../../schema/index.ts';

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
    const [row] = await db
        .select({
            count: countDistinct(validation.ledgerIndex),
            firstLedgerIndex: min(validation.ledgerIndex),
            lastLedgerIndex: max(validation.ledgerIndex),
        })
        .from(validation)
        .where(
            and(
                gte(validation.ledgerIndex, oldestPresentStart),
                lt(validation.ledgerIndex, activeStart),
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

function parseNullableLedgerIndex(value: unknown): LedgerIndex | null {
    if (value === null) return null;
    const parsed = parseLedgerIndex(value);
    if (Result.isError(parsed)) throw new Error('validation missing-ledger exclusion query returned an invalid index');
    return parsed.value;
}
