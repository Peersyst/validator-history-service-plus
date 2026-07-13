import {
    Result,
    amendmentIdToString,
    decideAmendmentBallots,
    decideAmendmentStatusTransitions,
    ledgerIndexToNumber,
    parseAmendmentId,
    parseLedgerIndex,
    parseValidatorMasterPublicKey,
    type AmendmentBallotConflict,
    type AmendmentBallotCurrent,
    type AmendmentBallotWrite,
    type AmendmentFeatureSnapshotObservation,
    type AmendmentId,
    type AmendmentStatusCurrent,
    type AmendmentStatusTransition,
    type AmendmentVoteSetObservation,
    type LedgerIndex,
    type ValidatorMasterPublicKey,
    validatorMasterPublicKeyToString,
} from '@vhs-plus/domain';
import { IdentityIngestionEventReason, identityIngestionRejection, type CollectorEvent } from '@vhs-plus/facts';
import { and, desc, getTableColumns, inArray, sql } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { amendment, amendmentStatus, amendmentVote, amendmentVoteEntry, collectorEvent } from '../schema/index.ts';
import { recordCollectorEvents } from './ops.ts';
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
 * Apply one batch of observed complete amendment ballots. The domain decides
 * ({@link decideAmendmentBallots}): the first ballot for a validator is stored even when empty, an
 * unchanged later set writes nothing, a changed later set writes one new header plus its yes entries,
 * stale sets are fenced, and same-flag contradictions come back as conflicts. This only executes the
 * verdict. The header and its entries commit together, so a failed entry chunk rolls the header back;
 * chunking keeps every insert under the Postgres bind-parameter cap. Conflicting evidence is recorded
 * as a collector event instead of failing the batch: the writer retries a failed group forever, so a
 * thrown conflict would wedge amendment persistence.
 */
export async function recordAmendmentVoteObservations(
    db: Db,
    observations: readonly AmendmentVoteSetObservation[],
): Promise<void> {
    if (observations.length === 0) return;
    await db.transaction(async (tx) => {
        // Anchor validators and intern every observed yes amendment id before any ballot write, so the
        // header and entry foreign keys are satisfied. Interning all observed ids (not only accepted
        // ballots) is idempotent and keeps the amendment dimension complete.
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
        const latest = await loadLatestAmendmentBallots(tx, observations);
        const decision = decideAmendmentBallots(observations, latest);
        // Headers first, then entries: the entry composite foreign key requires its header row. The
        // domain only emits ballots at a new flag ledger, so onConflictDoNothing here just keeps a
        // replay idempotent and stops any conflicting insert from throwing and wedging the writer's
        // forever-retrying group. First observation wins, matching this table's first-evidence-wins
        // semantics; the same-flag contradictions the domain already surfaced become collector events.
        for (const headerChunk of chunks(decision.ballots.map(toAmendmentVoteHeaderRow), amendmentVoteRowsPerInsert)) {
            await tx.insert(amendmentVote).values(headerChunk).onConflictDoNothing();
        }
        for (const entryChunk of chunks(
            decision.ballots.flatMap(toAmendmentVoteEntryRows),
            amendmentVoteEntryRowsPerInsert,
        )) {
            await tx.insert(amendmentVoteEntry).values(entryChunk).onConflictDoNothing();
        }
        for (const conflictChunk of chunks(decision.conflicts.map(ballotConflictEvent), collectorEventRowsPerInsert)) {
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
        })
        .from(amendmentStatus)
        .where(inArray(amendmentStatus.amendmentId, ids))
        .orderBy(amendmentStatus.amendmentId, desc(amendmentStatus.changedAt));
    return new Map(rows.map((row) => [parseAmendmentIdOrThrow(row.amendmentId), { enabled: row.enabled }]));
}

/**
 * Latest complete ballot per validator in the batch: the header at each validator's highest flag
 * ledger, plus its yes entries. The pure decision compares whole sets, so both the header flag and its
 * entry ids are needed. A latest empty ballot resolves to an empty amendment set, which is a real
 * observed state, not an absent one.
 */
async function loadLatestAmendmentBallots(
    db: Db,
    observations: readonly AmendmentVoteSetObservation[],
): Promise<ReadonlyMap<ValidatorMasterPublicKey, AmendmentBallotCurrent>> {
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
    const latest = new Map<ValidatorMasterPublicKey, AmendmentBallotCurrent>();
    for (const [validatorKey, flagLedgerIndex] of latestFlagByValidator) {
        latest.set(parseValidatorMasterKeyOrThrow(validatorKey), {
            flagLedgerIndex: parseLedgerIndexOrThrow(flagLedgerIndex),
            amendmentIds: (amendmentIdsByValidator.get(validatorKey) ?? []).map(parseAmendmentIdOrThrow),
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
    };
}

/** Persistence projection: a complete ballot to its `amendment_vote` header row. */
function toAmendmentVoteHeaderRow(ballot: AmendmentBallotWrite): AmendmentVoteInsert {
    return {
        validatorMasterKey: validatorMasterPublicKeyToString(ballot.validatorMasterKey),
        flagLedgerIndex: ledgerIndexToNumber(ballot.flagLedgerIndex),
        changedAt: ballot.changedAt,
    };
}

/** Persistence projection: a complete ballot's yes votes to its `amendment_vote_entry` rows. */
function toAmendmentVoteEntryRows(ballot: AmendmentBallotWrite): AmendmentVoteEntryInsert[] {
    return ballot.amendmentIds.map((amendmentId) => ({
        validatorMasterKey: validatorMasterPublicKeyToString(ballot.validatorMasterKey),
        flagLedgerIndex: ledgerIndexToNumber(ballot.flagLedgerIndex),
        amendmentId: amendmentIdToString(amendmentId),
    }));
}

// Boundary parsers: persisted current-state strings and numbers become branded domain values before
// the fold sees them. An invalid persisted value is an impossible state the observer itself wrote, so
// it throws rather than silently degrading.
function parseAmendmentIdOrThrow(value: string): AmendmentId {
    const parsed = parseAmendmentId(value);
    if (Result.isError(parsed)) {
        throw parsed.error;
    }
    return parsed.value;
}

function parseValidatorMasterKeyOrThrow(value: string): ValidatorMasterPublicKey {
    const parsed = parseValidatorMasterPublicKey(value);
    if (Result.isError(parsed)) {
        throw parsed.error;
    }
    return parsed.value;
}

function parseLedgerIndexOrThrow(value: number): LedgerIndex {
    const parsed = parseLedgerIndex(value);
    if (Result.isError(parsed)) {
        throw parsed.error;
    }
    return parsed.value;
}

function ballotConflictEvent(conflict: AmendmentBallotConflict): CollectorEvent {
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
