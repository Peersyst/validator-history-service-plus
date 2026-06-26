// UNL entries reference an existing publisher and validators, so callers must prepare those anchors first.
import { and, eq, isNull } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { unlList, unlListEntry, negativeUnl } from '../schema/index.ts';

export type UnlListInsert = typeof unlList.$inferInsert;
export type UnlListEntryInsert = typeof unlListEntry.$inferInsert;
export type NegativeUnlInsert = typeof negativeUnl.$inferInsert;

export async function insertUnlSnapshot(db: Db, list: UnlListInsert, entries: UnlListEntryInsert[]): Promise<void> {
    await db.transaction(async (tx) => {
        await tx.insert(unlList).values(list).onConflictDoNothing();
        if (entries.length > 0) {
            await tx.insert(unlListEntry).values(entries).onConflictDoNothing();
        }
    });
}

// Exact replays are ignored. A second open interval fails, surfacing a missed close.
export async function openNegativeUnl(db: Db, rows: NegativeUnlInsert[]): Promise<void> {
    if (rows.length === 0) return;
    await db
        .insert(negativeUnl)
        .values(rows)
        .onConflictDoNothing({ target: [negativeUnl.validatorMasterKey, negativeUnl.disabledFromIndex] });
}

// Closes the validator's single open interval. The one-open invariant makes from_index unnecessary.
export async function closeNegativeUnl(
    db: Db,
    args: Pick<NegativeUnlInsert, 'validatorMasterKey'> & { disabledToIndex: number; disabledToTime: Date },
): Promise<void> {
    const closed = await db
        .update(negativeUnl)
        .set({ disabledToIndex: args.disabledToIndex, disabledToTime: args.disabledToTime })
        .where(and(eq(negativeUnl.validatorMasterKey, args.validatorMasterKey), isNull(negativeUnl.disabledToIndex)))
        .returning({ validatorMasterKey: negativeUnl.validatorMasterKey });
    if (closed.length !== 1) {
        throw new Error(`No open NegativeUNL interval for validator ${args.validatorMasterKey}`);
    }
}
