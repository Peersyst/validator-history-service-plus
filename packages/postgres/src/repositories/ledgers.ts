import { ledgerHashToString, ledgerIndexToNumber, type LedgerClose } from '@vhs-plus/domain';
import { sql } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { ledger, ledgerBranch } from '../schema/index.ts';

// Row and operation types
//
export type LedgerInsert = typeof ledger.$inferInsert;
export type LedgerBranchInsert = typeof ledgerBranch.$inferInsert;

// Persistence projections
//
/** Persistence projection from a confirmed branch to its canonical-ledger candidate row. */
export function toLedgerRow(close: LedgerClose): LedgerInsert {
    return {
        ledgerIndex: ledgerIndexToNumber(close.ledgerIndex),
        ledgerHash: ledgerHashToString(close.ledgerHash),
        closeTime: close.closeTime,
        txnCount: close.txnCount,
    };
}

/** Persistence projection from a confirmed branch to its immutable branch-history row. */
export function toLedgerBranchRow(close: LedgerClose): LedgerBranchInsert {
    return {
        ledgerIndex: ledgerIndexToNumber(close.ledgerIndex),
        ledgerHash: ledgerHashToString(close.ledgerHash),
        closeTime: close.closeTime,
        txnCount: close.txnCount,
    };
}

// Write workflows and state transitions
//
/**
 * Atomically retain confirmed ledger branches and establish the first branch per index as canonical.
 * Exact replay is idempotent. A distinct retained branch raises `fork_detected` monotonically.
 */
export async function recordLedgerCloses(db: Db, closes: readonly LedgerClose[]): Promise<void> {
    const branches = mergeLedgerBranches(closes.map(toLedgerBranchRow));
    if (branches.length === 0) return;

    await db.transaction(async (tx) => {
        const canonicalCandidates = firstCanonicalCandidateByIndex(branches);
        await tx.insert(ledger).values(canonicalCandidates).onConflictDoNothing({ target: ledger.ledgerIndex });
        await tx
            .insert(ledgerBranch)
            .values(branches)
            .onConflictDoNothing({ target: [ledgerBranch.ledgerIndex, ledgerBranch.ledgerHash] });

        const indexes = canonicalCandidates.map((row) => row.ledgerIndex);
        await tx.execute(sql`
            update ledger as canonical
            set fork_detected = true
            where canonical.ledger_index in (${sql.join(
                indexes.map((ledgerIndex) => sql`${ledgerIndex}`),
                sql`, `,
            )})
              and exists (
                  select 1
                  from ledger_branch as branch
                  where branch.ledger_index = canonical.ledger_index
                    and branch.ledger_hash is distinct from canonical.ledger_hash
              )
        `);
    });
}

// Private row builders and merge rules
//
function mergeLedgerBranches(rows: readonly LedgerBranchInsert[]): LedgerBranchInsert[] {
    const merged = new Map<string, LedgerBranchInsert>();
    for (const row of rows) {
        const key = `${row.ledgerIndex}\0${row.ledgerHash}`;
        if (!merged.has(key)) {
            merged.set(key, row);
        }
    }
    return Array.from(merged.values());
}

function firstCanonicalCandidateByIndex(branches: readonly LedgerBranchInsert[]): LedgerInsert[] {
    const canonicalByIndex = new Map<number, LedgerInsert>();
    for (const branch of branches) {
        if (!canonicalByIndex.has(branch.ledgerIndex)) {
            canonicalByIndex.set(branch.ledgerIndex, {
                ledgerIndex: branch.ledgerIndex,
                ledgerHash: branch.ledgerHash,
                closeTime: branch.closeTime,
                txnCount: branch.txnCount,
            });
        }
    }
    return Array.from(canonicalByIndex.values());
}
