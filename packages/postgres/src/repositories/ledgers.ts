import { ledgerHashToString, ledgerIndexToNumber, type CorroboratedLedgerBranch } from '@vhs-plus/domain';
import { sql } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { ledgerBranch } from '../schema/index.ts';

// Row and operation types
//
/** Insert shape for the physical corroborated ledger branch table. */
export type LedgerBranchInsert = typeof ledgerBranch.$inferInsert;

// Persistence projections
//
/** Persistence projection from a corroborated branch to its immutable branch-history row. */
export function toLedgerBranchRow(branch: CorroboratedLedgerBranch): LedgerBranchInsert {
    return {
        ledgerIndex: ledgerIndexToNumber(branch.ledgerIndex),
        ledgerHash: ledgerHashToString(branch.ledgerHash),
        closeTime: branch.closeTime,
        txnCount: branch.txnCount,
        firstCorroboratedAt: branch.firstCorroboratedAt,
    };
}

// Write workflows and state transitions
//
/**
 * Retain each independently corroborated ledger branch once. Branch metadata is immutable after the
 * first insert, while replay may move `first_corroborated_at` earlier when older evidence arrives later.
 */
export async function recordCorroboratedLedgerBranches(
    db: Db,
    branches: readonly CorroboratedLedgerBranch[],
): Promise<void> {
    const projected = branches.map(toLedgerBranchRow);
    const rows = mergeLedgerBranches(projected);
    if (rows.length === 0) return;
    await db
        .insert(ledgerBranch)
        .values(rows)
        .onConflictDoUpdate({
            target: [ledgerBranch.ledgerIndex, ledgerBranch.ledgerHash],
            set: {
                firstCorroboratedAt: sql`least(${ledgerBranch.firstCorroboratedAt}, excluded.first_corroborated_at)`,
            },
        });
}

// Private row builders and merge rules
//
function ledgerBranchKey(ledgerIndex: number, ledgerHash: string): string {
    return `${ledgerIndex}\0${ledgerHash}`;
}

function mergeLedgerBranches(rows: readonly LedgerBranchInsert[]): LedgerBranchInsert[] {
    const merged = new Map<string, LedgerBranchInsert>();
    for (const row of rows) {
        const key = ledgerBranchKey(row.ledgerIndex, row.ledgerHash);
        const existing = merged.get(key);
        if (existing === undefined) {
            merged.set(key, row);
            continue;
        }
        merged.set(key, {
            ...existing,
            firstCorroboratedAt:
                row.firstCorroboratedAt < existing.firstCorroboratedAt
                    ? row.firstCorroboratedAt
                    : existing.firstCorroboratedAt,
        });
    }
    return Array.from(merged.values());
}
