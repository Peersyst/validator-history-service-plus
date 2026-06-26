import { sql } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { ledger } from '../schema/index.ts';

export type LedgerInsert = typeof ledger.$inferInsert;

export async function insertLedgers(db: Db, rows: LedgerInsert[]): Promise<void> {
    const deduped = mergeLedgers(rows);
    if (deduped.length === 0) return;
    await db
        .insert(ledger)
        .values(deduped)
        .onConflictDoUpdate({
            target: ledger.ledgerIndex,
            set: {
                forkDetected: sql`${ledger.forkDetected} or excluded.fork_detected or ${ledger.ledgerHash} is distinct from excluded.ledger_hash`,
            },
        });
}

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
