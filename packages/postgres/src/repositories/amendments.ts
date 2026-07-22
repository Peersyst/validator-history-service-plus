import {
    amendmentIdToString,
    decideAmendmentStatusTransitions,
    decideAmendmentVoteSets,
    ledgerIndexToNumber,
    parseAmendmentId,
    parseLedgerIndex,
    parseValidatorMasterPublicKey,
    type AmendmentVoteSetConflict,
    type AmendmentVoteSetCurrent,
    type AmendmentVoteSetWrite,
    type AmendmentFeatureSnapshotObservation,
    type AmendmentId,
    type AmendmentStatusCurrent,
    type AmendmentStatusTransition,
    type AmendmentVoteSetObservation,
    type ValidatorMasterPublicKey,
    validatorMasterPublicKeyToString,
} from '@vhs-plus/domain';
import { IdentityIngestionEventReason, identityIngestionRejection, type CollectorEvent } from '@vhs-plus/facts';
import { and, desc, getTableColumns, inArray, sql } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { amendment, amendmentStatus, amendmentVote, amendmentVoteEntry, collectorEvent } from '../schema/index.ts';
import { recordCollectorEvents } from './ops.ts';
import { unwrapOrThrow } from './unwrap.ts';
import { insertValidatorIdentities, toValidatorAnchors } from './validators.ts';

// Row and operation types
//
export type AmendmentInsert = typeof amendment.$inferInsert;
export type AmendmentStatusInsert = typeof amendmentStatus.$inferInsert;
export type AmendmentVoteInsert = typeof amendmentVote.$inferInsert;
export type AmendmentVoteEntryInsert = typeof amendmentVoteEntry.$inferInsert;

const POSTGRES_PARAMETER_LIMIT = 65_535;
const amendmentRowsPerInsert = rowsPerInsert(amendment);
const amendmentVoteRowsPerInsert = rowsPerInsert(amendmentVote);
const amendmentVoteEntryRowsPerInsert = rowsPerInsert(amendmentVoteEntry);
const collectorEventRowsPerInsert = rowsPerInsert(collectorEvent);

// Primitive writes
//
export async function insertAmendmentIds(db: Db, amendmentIds: string[]): Promise<void> {
    const rows = Array.from(new Set(amendmentIds)).map((amendmentId) => ({ amendmentId }));
    for (const chunk of chunks(rows, amendmentRowsPerInsert)) {
        await db.insert(amendment).values(chunk).onConflictDoNothing();
    }
}

export async function upsertAmendments(db: Db, rows: AmendmentInsert[]): Promise<void> {
    const deduped = mergeAmendments(rows);
    if (deduped.length === 0) return;
    await db
        .insert(amendment)
        .values(deduped)
        .onConflictDoUpdate({
            target: amendment.amendmentId,
            set: { name: sql`coalesce(excluded.name, ${amendment.name})` },
        });
}

export async function appendAmendmentStatus(db: Db, rows: AmendmentStatusInsert[]): Promise<void> {
    if (rows.length === 0) return;
    await db.insert(amendmentStatus).values(rows).onConflictDoNothing();
}

// Write workflows and state transitions
//
/** Record one feature reply in one transaction: intern all amendments, append changed-only status rows. */
export async function recordFeatureSnapshot(db: Db, snapshot: AmendmentFeatureSnapshotObservation): Promise<void> {
    await db.transaction(async (tx) => {
        const amendmentRows = snapshot.amendments.map((entry) => ({
            amendmentId: amendmentIdToString(entry.amendmentId),
            name: entry.name,
        }));
        await upsertAmendments(tx, amendmentRows);
        const latest = await loadLatestAmendmentStatus(
            tx,
            amendmentRows.map((row) => row.amendmentId),
        );
        const transitions = decideAmendmentStatusTransitions(snapshot, latest);
        await appendAmendmentStatus(tx, transitions.map(toAmendmentStatusRow));
    });
}

/**
 * Apply one batch of observed complete amendment vote sets. The domain decides
 * ({@link decideAmendmentVoteSets}): the first vote set for a validator is stored even when empty,
 * every strictly newer accepted round writes one new header plus its complete yes entries, stale sets
 * are fenced, and same-flag contradictions come back as conflicts. This only executes the
 * verdict. The header and its entries commit together, so a failed entry chunk rolls the header back.
 * Chunking keeps every insert under the Postgres bind-parameter cap. Conflicting evidence is recorded
 * as a collector event instead of failing the batch: the writer retries a failed group forever, so a
 * thrown conflict would wedge amendment persistence.
 */
export async function recordAmendmentVoteObservations(
    db: Db,
    observations: readonly AmendmentVoteSetObservation[],
): Promise<void> {
    if (observations.length === 0) return;
    await db.transaction(async (tx) => {
        // Anchor validators and intern every observed yes amendment id before any vote-set write, so the
        // header and entry foreign keys are satisfied. Interning all observed ids (not only accepted
        // vote sets) is idempotent and keeps the amendment dimension complete.
        await insertValidatorIdentities(
            tx,
            toValidatorAnchors(
                observations.map((o) => ({ validatorMasterKey: o.validatorMasterKey, observedAt: o.changedAt })),
            ),
        );
        await insertAmendmentIds(
            tx,
            observations.flatMap((o) => o.amendmentIds.map((id) => amendmentIdToString(id))),
        );
        const latest = await loadLatestAmendmentVoteSets(tx, observations);
        const decision = decideAmendmentVoteSets(observations, latest);
        // Headers first, then entries: the entry composite foreign key requires its header row. The
        // domain emits every accepted new flag ledger, so onConflictDoNothing here just keeps a
        // replay idempotent and stops any conflicting insert from throwing and wedging the writer's
        // forever-retrying group. First observation wins, matching this table's first-evidence-wins
        // semantics. The same-flag contradictions the domain already surfaced become collector events.
        for (const headerChunk of chunks(decision.voteSets.map(toAmendmentVoteHeaderRow), amendmentVoteRowsPerInsert)) {
            await tx.insert(amendmentVote).values(headerChunk).onConflictDoNothing();
        }
        for (const entryChunk of chunks(
            decision.voteSets.flatMap(toAmendmentVoteEntryRows),
            amendmentVoteEntryRowsPerInsert,
        )) {
            await tx.insert(amendmentVoteEntry).values(entryChunk).onConflictDoNothing();
        }
        for (const conflictChunk of chunks(decision.conflicts.map(voteSetConflictEvent), collectorEventRowsPerInsert)) {
            await recordCollectorEvents(tx, conflictChunk);
        }
    });
}

// Private DB helpers
//
async function loadLatestAmendmentStatus(
    db: Db,
    amendmentIds: readonly string[],
): Promise<ReadonlyMap<AmendmentId, AmendmentStatusCurrent>> {
    const ids = [...new Set(amendmentIds)];
    if (ids.length === 0) {
        return new Map();
    }
    const rows = await db
        .selectDistinctOn([amendmentStatus.amendmentId], {
            amendmentId: amendmentStatus.amendmentId,
            enabled: amendmentStatus.enabled,
            majorityAt: amendmentStatus.majorityAt,
        })
        .from(amendmentStatus)
        .where(inArray(amendmentStatus.amendmentId, ids))
        .orderBy(amendmentStatus.amendmentId, desc(amendmentStatus.changedAt));
    return new Map(
        rows.map((row) => [
            unwrapOrThrow(parseAmendmentId(row.amendmentId)),
            { enabled: row.enabled, majorityAt: row.majorityAt },
        ]),
    );
}

/**
 * Latest complete vote set per validator in the batch: the header at each validator's highest flag
 * ledger, plus its yes entries. The pure decision compares whole sets, so both the header flag and its
 * entry ids are needed. A latest empty vote set resolves to an empty amendment set, which is a real
 * observed state, not an absent one.
 */
async function loadLatestAmendmentVoteSets(
    db: Db,
    observations: readonly AmendmentVoteSetObservation[],
): Promise<ReadonlyMap<ValidatorMasterPublicKey, AmendmentVoteSetCurrent>> {
    const validatorKeys = [...new Set(observations.map((o) => validatorMasterPublicKeyToString(o.validatorMasterKey)))];
    if (validatorKeys.length === 0) {
        return new Map();
    }
    const headerRows = await db
        .selectDistinctOn([amendmentVote.validatorMasterKey], {
            validatorMasterKey: amendmentVote.validatorMasterKey,
            flagLedgerIndex: amendmentVote.flagLedgerIndex,
        })
        .from(amendmentVote)
        .where(inArray(amendmentVote.validatorMasterKey, validatorKeys))
        .orderBy(amendmentVote.validatorMasterKey, desc(amendmentVote.flagLedgerIndex));
    if (headerRows.length === 0) {
        return new Map();
    }
    const latestFlagByValidator = new Map(headerRows.map((row) => [row.validatorMasterKey, row.flagLedgerIndex]));
    const flagLedgerIndexes = [...new Set(headerRows.map((row) => row.flagLedgerIndex))];
    const entryRows = await db
        .select({
            validatorMasterKey: amendmentVoteEntry.validatorMasterKey,
            flagLedgerIndex: amendmentVoteEntry.flagLedgerIndex,
            amendmentId: amendmentVoteEntry.amendmentId,
        })
        .from(amendmentVoteEntry)
        .where(
            and(
                inArray(amendmentVoteEntry.validatorMasterKey, validatorKeys),
                inArray(amendmentVoteEntry.flagLedgerIndex, flagLedgerIndexes),
            ),
        );
    const amendmentIdsByValidator = new Map<string, string[]>();
    for (const validatorKey of latestFlagByValidator.keys()) {
        amendmentIdsByValidator.set(validatorKey, []);
    }
    for (const row of entryRows) {
        // Keep only entries at each validator's latest flag: the flag filter above can over-fetch an
        // entry at a flag that is some other validator's latest ledger.
        if (latestFlagByValidator.get(row.validatorMasterKey) !== row.flagLedgerIndex) {
            continue;
        }
        amendmentIdsByValidator.get(row.validatorMasterKey)?.push(row.amendmentId);
    }
    const latest = new Map<ValidatorMasterPublicKey, AmendmentVoteSetCurrent>();
    for (const [validatorKey, flagLedgerIndex] of latestFlagByValidator) {
        latest.set(unwrapOrThrow(parseValidatorMasterPublicKey(validatorKey)), {
            flagLedgerIndex: unwrapOrThrow(parseLedgerIndex(flagLedgerIndex)),
            amendmentIds: (amendmentIdsByValidator.get(validatorKey) ?? []).map((amendmentId) =>
                unwrapOrThrow(parseAmendmentId(amendmentId)),
            ),
        });
    }
    return latest;
}

// Private row builders and merge rules
//
function toAmendmentStatusRow(transition: AmendmentStatusTransition): AmendmentStatusInsert {
    return {
        amendmentId: amendmentIdToString(transition.amendmentId),
        changedAt: transition.changedAt,
        enabled: transition.enabled,
        majorityAt: transition.majorityAt,
    };
}

/** Persistence projection: a complete vote set to its `amendment_vote` header row. */
function toAmendmentVoteHeaderRow(voteSet: AmendmentVoteSetWrite): AmendmentVoteInsert {
    return {
        validatorMasterKey: validatorMasterPublicKeyToString(voteSet.validatorMasterKey),
        flagLedgerIndex: ledgerIndexToNumber(voteSet.flagLedgerIndex),
        changedAt: voteSet.changedAt,
    };
}

/** Persistence projection: a complete vote set's yes votes to its `amendment_vote_entry` rows. */
function toAmendmentVoteEntryRows(voteSet: AmendmentVoteSetWrite): AmendmentVoteEntryInsert[] {
    return voteSet.amendmentIds.map((amendmentId) => ({
        validatorMasterKey: validatorMasterPublicKeyToString(voteSet.validatorMasterKey),
        flagLedgerIndex: ledgerIndexToNumber(voteSet.flagLedgerIndex),
        amendmentId: amendmentIdToString(amendmentId),
    }));
}

function voteSetConflictEvent(conflict: AmendmentVoteSetConflict): CollectorEvent {
    return identityIngestionRejection({
        observedAt: conflict.changedAt,
        subject: `${conflict.validatorMasterKey}#${conflict.flagLedgerIndex}`,
        reason: IdentityIngestionEventReason.amendmentVoteConflict,
    });
}

function rowsPerInsert(table: Parameters<typeof getTableColumns>[0]): number {
    return Math.floor(POSTGRES_PARAMETER_LIMIT / Object.keys(getTableColumns(table)).length);
}

function* chunks<T>(rows: readonly T[], size: number): Generator<T[]> {
    for (let start = 0; start < rows.length; start += size) {
        yield rows.slice(start, start + size);
    }
}

function mergeAmendments(rows: AmendmentInsert[]): AmendmentInsert[] {
    const merged = new Map<string, AmendmentInsert>();
    for (const row of rows) {
        const existing = merged.get(row.amendmentId);
        if (existing === undefined) {
            merged.set(row.amendmentId, { ...row });
            continue;
        }
        if (row.name != null) existing.name = row.name;
    }
    return Array.from(merged.values());
}
