import {
    decideNegativeUnlTransitions,
    ledgerIndexToNumber,
    parseLedgerIndex,
    parseValidatorMasterPublicKey,
    validatorMasterPublicKeyToString,
    type NegativeUnlConflict,
    type NegativeUnlOpen,
    type NegativeUnlOpenInterval,
    type NegativeUnlSnapshotObservation,
} from '@vhs-plus/domain';
import { IdentityIngestionEventReason, identityIngestionRejection, type CollectorEvent } from '@vhs-plus/facts';
import { and, eq, isNull } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { negativeUnl } from '../schema/index.ts';
import { recordCollectorEvents } from './ops.ts';
import { unwrapOrThrow } from './unwrap.ts';
import { insertValidatorIdentities, toValidatorAnchors } from './validators.ts';

// Row and operation types
//
export type NegativeUnlInsert = typeof negativeUnl.$inferInsert;

// Primitive writes
//
// Restart replay is absorbed by the (validator_master_key, disabled_from_index) primary key.
// Chain semantics guarantee a genuine re-add carries a new FirstLedgerSequence, so a no-op here
// means the same open evidence was already persisted.
export async function openNegativeUnl(db: Db, rows: NegativeUnlInsert[]): Promise<void> {
    if (rows.length === 0) return;
    await db
        .insert(negativeUnl)
        .values(rows)
        .onConflictDoNothing({ target: [negativeUnl.validatorMasterKey, negativeUnl.disabledFromIndex] });
}

// Closes the validator's single open interval. The one-open rule makes from_index unnecessary.
export async function closeNegativeUnl(
    db: Db,
    args: Pick<NegativeUnlInsert, 'validatorMasterKey'> & { disabledToIndex: number; disabledToTime: Date | null },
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

// Write workflows and state transitions
//
/** Record one pinned NegativeUNL read in one transaction: anchor, load, decide, close-then-open, record conflicts. */
export async function recordNegativeUnlSnapshot(db: Db, snapshot: NegativeUnlSnapshotObservation): Promise<void> {
    await db.transaction(async (tx) => {
        await insertValidatorIdentities(
            tx,
            toValidatorAnchors(
                snapshot.entries.map((entry) => ({
                    validatorMasterKey: entry.validatorMasterKey,
                    observedAt: snapshot.observedAt,
                })),
            ),
        );
        const open = await loadOpenNegativeUnl(tx);
        const decision = decideNegativeUnlTransitions(snapshot, open);
        // Close-before-open is load-bearing for gap re-entry: the same validator closes and reopens,
        // and negative_unl_one_open rejects a second open row until the old interval is closed.
        for (const close of decision.closes) {
            await closeNegativeUnl(tx, close);
        }
        await openNegativeUnl(tx, decision.opens.map(toNegativeUnlOpenRow));
        await recordCollectorEvents(
            tx,
            decision.conflicts.map((conflict) => negativeUnlConflictEvent(conflict, snapshot.observedAt)),
        );
    });
}

// Private DB helpers
//
async function loadOpenNegativeUnl(db: Db): Promise<readonly NegativeUnlOpenInterval[]> {
    const rows = await db
        .select({
            validatorMasterKey: negativeUnl.validatorMasterKey,
            disabledFromIndex: negativeUnl.disabledFromIndex,
        })
        .from(negativeUnl)
        .where(isNull(negativeUnl.disabledToIndex));
    return rows.map((row) => ({
        validatorMasterKey: unwrapOrThrow(parseValidatorMasterPublicKey(row.validatorMasterKey)),
        disabledFromIndex: unwrapOrThrow(parseLedgerIndex(row.disabledFromIndex)),
    }));
}

// Private row builders and merge rules
//
function toNegativeUnlOpenRow(open: NegativeUnlOpen): NegativeUnlInsert {
    return {
        validatorMasterKey: validatorMasterPublicKeyToString(open.validatorMasterKey),
        disabledFromIndex: ledgerIndexToNumber(open.disabledFromIndex),
    };
}

function negativeUnlConflictEvent(conflict: NegativeUnlConflict, observedAt: Date): CollectorEvent {
    return identityIngestionRejection({
        observedAt,
        subject: conflict.validatorMasterKey,
        reason: IdentityIngestionEventReason.negativeUnlConflict,
    });
}
