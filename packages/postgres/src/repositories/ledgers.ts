import { ledgerHashToString, ledgerIndexToNumber, type LedgerClose } from '@vhs-plus/domain';
import { sql } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { ledger } from '../schema/index.ts';

// Row and operation types
//
export type LedgerInsert = typeof ledger.$inferInsert;

// Persistence projections
//
/** Persistence projection: a domain ledger close to its `ledger` insert row. */
export function toLedgerRow(c: LedgerClose): LedgerInsert {
    return {
        ledgerIndex: ledgerIndexToNumber(c.ledgerIndex),
        ledgerHash: ledgerHashToString(c.ledgerHash),
        closeTime: c.closeTime,
        txnCount: c.txnCount,
        forkDetected: c.forkDetected ?? false,
    };
}

// Primitive writes
//
export async function insertLedgers(db: Db, rows: LedgerInsert[]): Promise<void> {
    const deduped = mergeLedgers(rows);
    if (deduped.length === 0) return;
    await db
        .insert(ledger)
        .values(deduped)
        // Persisted-row half of the fork rule (mergeLedgers is the in-batch half): re-OR
        // fork_detected and flag a hash mismatch against the already-stored row.
        .onConflictDoUpdate({
            target: ledger.ledgerIndex,
            set: {
                forkDetected: sql`${ledger.forkDetected} or excluded.fork_detected or ${ledger.ledgerHash} is distinct from excluded.ledger_hash`,
            },
        });
}

// Write workflows and state transitions
//
export async function recordLedgerCloses(db: Db, closes: readonly LedgerClose[]): Promise<void> {
    await insertLedgers(db, closes.map(toLedgerRow));
}

// Private row builders and merge rules
//
// In-batch half of the fork rule (the onConflictDoUpdate in insertLedgers is the persisted-row half).
// TS is the source of truth: a fork is the same ledger_index with a different ledger_hash. In-batch
// fold and persisted-row merge are two scopes of one rule. The rule must remain a commutative,
// idempotent fold so two-stage application is order-independent. The generated SQL migration is not
// hand-edited. Pinned by the "in-batch conflicting hash" and "preserves the first canonical hash"
// repository tests.
function mergeLedgers(rows: LedgerInsert[]): LedgerInsert[] {
    const merged = new Map<number, LedgerInsert>();
    for (const row of rows) {
        const existing = merged.get(row.ledgerIndex);
        if (existing === undefined) {
            merged.set(row.ledgerIndex, { ...row });
            continue;
        }
        if (existing.ledgerHash !== row.ledgerHash) {
            existing.forkDetected = true;
        }
        if (row.forkDetected === true) {
            existing.forkDetected = true;
        }
    }
    return Array.from(merged.values());
}
