import {
    amendmentIdToString,
    decideAmendmentStatusTransitions,
    decideAmendmentVoteTransitions,
    type AmendmentFeatureSnapshotObservation,
    type AmendmentStatusCurrent,
    type AmendmentStatusTransition,
    validatorMasterPublicKeyToString,
    type AmendmentVoteCurrent,
    type AmendmentVoteSetObservation,
    type AmendmentVoteTransition,
} from '@vhs-plus/domain';
import { IdentityIngestionEventReason, identityIngestionRejection, type CollectorEvent } from '@vhs-plus/facts';
import { and, desc, inArray, sql } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { amendment, amendmentStatus, amendmentVote } from '../schema/index.ts';
import { recordCollectorEvents } from './ops.ts';
import { insertValidatorIdentities, toValidatorAnchors } from './validators.ts';

// Row and operation types
//
export type AmendmentInsert = typeof amendment.$inferInsert;
export type AmendmentStatusInsert = typeof amendmentStatus.$inferInsert;
export type AmendmentVoteInsert = typeof amendmentVote.$inferInsert;

// Primitive writes
//
export async function insertAmendmentIds(db: Db, amendmentIds: string[]): Promise<void> {
    const rows = Array.from(new Set(amendmentIds)).map((amendmentId) => ({ amendmentId }));
    if (rows.length === 0) return;
    await db.insert(amendment).values(rows).onConflictDoNothing();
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
 * Apply one batch of observed amendment vote sets as a changed-only changelog. The domain decides
 * ({@link decideAmendmentVoteTransitions}): presence in an observed set is a yes, absence is a no,
 * stale sets are fenced, and same-flag contradictions come back as conflicts. This only executes
 * the verdict. Conflicting evidence is quarantined as a collector event instead of failing the
 * batch: the writer retries a failed group forever, so a thrown conflict would wedge amendment
 * persistence.
 */
export async function recordAmendmentVoteObservations(
    db: Db,
    observations: readonly AmendmentVoteSetObservation[],
): Promise<void> {
    if (observations.length === 0) return;
    await db.transaction(async (tx) => {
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
        const latest = await loadLatestAmendmentVotes(tx, observations);
        const decision = decideAmendmentVoteTransitions(observations, latest);
        const checked = await rejectConflictingAmendmentVoteRows(tx, decision.transitions.map(toAmendmentVoteRow));
        if (checked.rows.length > 0) {
            // The precheck quarantines observed contradictions; this targetless backstop covers both the
            // (validator_master_key, amendment_id, changed_at) primary key and the amendment_vote_one_per_flag
            // unique index, so the insert itself can never throw on a conflict and wedge the writer's
            // forever-retrying group. First observation wins, matching this table's first-evidence-wins semantics.
            await tx.insert(amendmentVote).values(checked.rows).onConflictDoNothing();
        }
        const conflicts = [...decision.conflicts.map(amendmentVoteConflictEvent), ...checked.conflicts];
        if (conflicts.length > 0) {
            await recordCollectorEvents(tx, conflicts);
        }
    });
}

// Private DB helpers
//
async function loadLatestAmendmentStatus(
    db: Db,
    amendmentIds: readonly string[],
): Promise<ReadonlyMap<string, AmendmentStatusCurrent>> {
    const ids = [...new Set(amendmentIds)];
    if (ids.length === 0) {
        return new Map();
    }
    const rows = await db
        .selectDistinctOn([amendmentStatus.amendmentId], {
            amendmentId: amendmentStatus.amendmentId,
            enabled: amendmentStatus.enabled,
            supported: amendmentStatus.supported,
        })
        .from(amendmentStatus)
        .where(inArray(amendmentStatus.amendmentId, ids))
        .orderBy(amendmentStatus.amendmentId, desc(amendmentStatus.changedAt));
    return new Map(rows.map((row) => [row.amendmentId, { enabled: row.enabled, supported: row.supported }]));
}

/**
 * Latest persisted vote per (validator, amendment) for every validator in the batch, across all
 * amendments: yes-to-no transitions are derived from amendments missing from an observed set, so
 * restricting this to the batch's amendment ids would hide exactly the rows that changed.
 */
async function loadLatestAmendmentVotes(
    db: Db,
    observations: readonly AmendmentVoteSetObservation[],
): Promise<ReadonlyMap<string, ReadonlyMap<string, AmendmentVoteCurrent>>> {
    const validatorKeys = [...new Set(observations.map((o) => validatorMasterPublicKeyToString(o.validatorMasterKey)))];
    if (validatorKeys.length === 0) {
        return new Map();
    }
    const rows = await db
        .selectDistinctOn([amendmentVote.validatorMasterKey, amendmentVote.amendmentId], {
            validatorMasterKey: amendmentVote.validatorMasterKey,
            amendmentId: amendmentVote.amendmentId,
            vote: amendmentVote.vote,
            flagLedgerIndex: amendmentVote.flagLedgerIndex,
        })
        .from(amendmentVote)
        .where(inArray(amendmentVote.validatorMasterKey, validatorKeys))
        .orderBy(amendmentVote.validatorMasterKey, amendmentVote.amendmentId, desc(amendmentVote.flagLedgerIndex));
    const byValidator = new Map<string, Map<string, AmendmentVoteCurrent>>();
    for (const row of rows) {
        const votes = byValidator.get(row.validatorMasterKey) ?? new Map<string, AmendmentVoteCurrent>();
        votes.set(row.amendmentId, { vote: row.vote, flagLedgerIndex: row.flagLedgerIndex });
        byValidator.set(row.validatorMasterKey, votes);
    }
    return byValidator;
}

/**
 * Observability backstop for same-flag contradictions the domain fold could not see: batch replays
 * across calls and concurrent-writer races. The domain owns the same-flag first-evidence-wins verdict
 * (it quarantines against persisted evidence too, since it owns batch memory); this only converts what
 * arrives too late for the fold into quarantine events instead of letting the insert throw.
 */
async function rejectConflictingAmendmentVoteRows(
    db: Db,
    rows: readonly AmendmentVoteInsert[],
): Promise<{ rows: AmendmentVoteInsert[]; conflicts: CollectorEvent[] }> {
    if (rows.length === 0) {
        return { rows: [], conflicts: [] };
    }
    const validatorKeys = [...new Set(rows.map((row) => row.validatorMasterKey))];
    const amendmentIds = [...new Set(rows.map((row) => row.amendmentId))];
    const flagLedgerIndexes = [...new Set(rows.map((row) => row.flagLedgerIndex))];
    const existingRows = await db
        .select({
            validatorMasterKey: amendmentVote.validatorMasterKey,
            amendmentId: amendmentVote.amendmentId,
            vote: amendmentVote.vote,
            flagLedgerIndex: amendmentVote.flagLedgerIndex,
        })
        .from(amendmentVote)
        .where(
            and(
                inArray(amendmentVote.validatorMasterKey, validatorKeys),
                inArray(amendmentVote.amendmentId, amendmentIds),
                inArray(amendmentVote.flagLedgerIndex, flagLedgerIndexes),
            ),
        );
    const existing = new Map(existingRows.map((row) => [amendmentVoteFlagKey(row), row.vote]));
    const insertRows: AmendmentVoteInsert[] = [];
    const conflicts: CollectorEvent[] = [];
    for (const row of rows) {
        const existingVote = existing.get(amendmentVoteFlagKey(row));
        if (existingVote === undefined) {
            insertRows.push(row);
            continue;
        }
        if (existingVote !== row.vote) {
            conflicts.push(amendmentVoteConflictEvent(row));
        }
    }
    return { rows: insertRows, conflicts };
}

// Private row builders and merge rules
//
function toAmendmentStatusRow(transition: AmendmentStatusTransition): AmendmentStatusInsert {
    return {
        amendmentId: transition.amendmentId,
        changedAt: transition.changedAt,
        enabled: transition.enabled,
        supported: transition.supported,
    };
}

/** Persistence projection: a domain vote transition to its `amendment_vote` changelog row. */
function toAmendmentVoteRow(transition: AmendmentVoteTransition): AmendmentVoteInsert {
    return {
        validatorMasterKey: transition.validatorMasterKey,
        amendmentId: transition.amendmentId,
        changedAt: transition.changedAt,
        vote: transition.vote,
        flagLedgerIndex: transition.flagLedgerIndex,
    };
}

function amendmentVoteConflictEvent(vote: {
    readonly validatorMasterKey: string;
    readonly amendmentId: string;
    readonly changedAt: Date;
    readonly flagLedgerIndex: number;
}): CollectorEvent {
    return identityIngestionRejection({
        observedAt: vote.changedAt,
        subject: `${vote.validatorMasterKey}#${vote.amendmentId}#${vote.flagLedgerIndex}`,
        reason: IdentityIngestionEventReason.amendmentVoteConflict,
    });
}

function amendmentVoteFlagKey(row: {
    readonly validatorMasterKey: string;
    readonly amendmentId: string;
    readonly flagLedgerIndex: number;
}): string {
    return `${row.validatorMasterKey}\0${row.amendmentId}\0${row.flagLedgerIndex}`;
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
