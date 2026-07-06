import {
    amendmentIdToString,
    keepEarliestFirstSeenByKey,
    ledgerIndexToNumber,
    validatorMasterPublicKeyToString,
    type AmendmentVoteSetObservation,
} from '@vhs-plus/domain';
import { IdentityIngestionEventReason, identityIngestionRejection, type CollectorEvent } from '@vhs-plus/facts';
import { and, desc, inArray, sql } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { amendment, amendmentStatus, amendmentVote, validator } from '../schema/index.ts';
import { recordCollectorEvents } from './ops.ts';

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
/**
 * Apply one batch of observed amendment vote sets as a changed-only changelog. Presence in an
 * observed set is a yes, absence from an observed set is a no, and a row is appended only when the
 * validator's vote for that amendment actually changed. Absence only counts because the set came
 * from an observed pre-flag validation; a validator we did not observe produces no rows at all.
 * Conflicting evidence (same validator, amendment, and flag ledger with a different vote) is
 * quarantined as a collector event instead of failing the batch: the writer retries a failed group
 * forever, so a thrown conflict would wedge amendment persistence.
 */
export async function recordAmendmentVoteObservations(
    db: Db,
    observations: readonly AmendmentVoteSetObservation[],
): Promise<void> {
    if (observations.length === 0) return;
    await db.transaction(async (tx) => {
        await tx.insert(validator).values(toValidatorAnchors(observations)).onConflictDoNothing();
        await insertAmendmentIds(
            tx,
            observations.flatMap((o) => o.amendmentIds.map((id) => amendmentIdToString(id))),
        );
        const latest = await loadLatestAmendmentVotes(tx, observations);
        const transitions = amendmentVoteTransitionRows(observations, latest);
        const checked = await rejectConflictingAmendmentVoteRows(tx, transitions.rows);
        if (checked.rows.length > 0) {
            // The precheck quarantines observed contradictions; this targetless backstop covers both the
            // (validator_master_key, amendment_id, changed_at) primary key and the amendment_vote_one_per_flag
            // unique index, so the insert itself can never throw on a conflict and wedge the writer's
            // forever-retrying group. First observation wins, matching this table's first-evidence-wins semantics.
            await tx.insert(amendmentVote).values(checked.rows).onConflictDoNothing();
        }
        const conflicts = [...transitions.conflicts, ...checked.conflicts];
        if (conflicts.length > 0) {
            await recordCollectorEvents(tx, conflicts);
        }
    });
}

// Private DB helpers
//
interface LatestAmendmentVoteValue {
    vote: boolean;
    flagLedgerIndex: number;
}

/**
 * Latest persisted vote per (validator, amendment) for every validator in the batch, across all
 * amendments: yes-to-no transitions are derived from amendments missing from an observed set, so
 * restricting this to the batch's amendment ids would hide exactly the rows that changed.
 */
async function loadLatestAmendmentVotes(
    db: Db,
    observations: readonly AmendmentVoteSetObservation[],
): Promise<ReadonlyMap<string, ReadonlyMap<string, LatestAmendmentVoteValue>>> {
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
    const byValidator = new Map<string, Map<string, LatestAmendmentVoteValue>>();
    for (const row of rows) {
        const votes = byValidator.get(row.validatorMasterKey) ?? new Map<string, LatestAmendmentVoteValue>();
        votes.set(row.amendmentId, { vote: row.vote, flagLedgerIndex: row.flagLedgerIndex });
        byValidator.set(row.validatorMasterKey, votes);
    }
    return byValidator;
}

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
function toValidatorAnchors(observations: readonly AmendmentVoteSetObservation[]) {
    return [
        ...keepEarliestFirstSeenByKey(
            observations.map((o) => ({
                masterKey: validatorMasterPublicKeyToString(o.validatorMasterKey),
                firstSeen: o.changedAt,
            })),
            (i) => i.masterKey,
        ),
    ];
}

/**
 * Derive changed-only vote transition rows from observed vote sets. Yes when an amendment appears
 * for a validator whose latest vote was absent or no, no when a previously-yes amendment is missing
 * from a newer observed set. Sets older than the validator's latest evidence for an amendment are
 * ignored, and same-flag disagreements become conflict events.
 */
function amendmentVoteTransitionRows(
    observations: readonly AmendmentVoteSetObservation[],
    latestVotes: ReadonlyMap<string, ReadonlyMap<string, LatestAmendmentVoteValue>>,
): { rows: AmendmentVoteInsert[]; conflicts: CollectorEvent[] } {
    const memory = new Map<string, Map<string, LatestAmendmentVoteValue>>();
    for (const [validatorKey, votes] of latestVotes) {
        memory.set(validatorKey, new Map(votes));
    }
    const rows: AmendmentVoteInsert[] = [];
    const pending = new Map<string, boolean>();
    const conflicts: CollectorEvent[] = [];

    const push = (row: AmendmentVoteInsert): void => {
        const flagKey = amendmentVoteFlagKey(row);
        const pendingVote = pending.get(flagKey);
        if (pendingVote !== undefined) {
            if (pendingVote !== row.vote) {
                conflicts.push(amendmentVoteConflictEvent(row));
            }
            return;
        }
        pending.set(flagKey, row.vote);
        rows.push(row);
    };

    const ordered = [...observations].sort(
        (a, b) => ledgerIndexToNumber(a.flagLedgerIndex) - ledgerIndexToNumber(b.flagLedgerIndex),
    );
    for (const obs of ordered) {
        const validatorKey = validatorMasterPublicKeyToString(obs.validatorMasterKey);
        const flagLedgerIndex = ledgerIndexToNumber(obs.flagLedgerIndex);
        const observed = new Set(obs.amendmentIds.map((id) => amendmentIdToString(id)));
        const votes = memory.get(validatorKey) ?? new Map<string, LatestAmendmentVoteValue>();
        memory.set(validatorKey, votes);

        for (const amendmentId of observed) {
            const previous = votes.get(amendmentId);
            if (previous !== undefined && flagLedgerIndex < previous.flagLedgerIndex) {
                continue;
            }
            if (previous === undefined || !previous.vote) {
                push({
                    validatorMasterKey: validatorKey,
                    amendmentId,
                    changedAt: obs.changedAt,
                    vote: true,
                    flagLedgerIndex,
                });
            }
            votes.set(amendmentId, { vote: true, flagLedgerIndex });
        }
        for (const [amendmentId, previous] of votes) {
            if (!previous.vote || observed.has(amendmentId)) {
                continue;
            }
            if (flagLedgerIndex === previous.flagLedgerIndex) {
                // Same flag ledger, contradictory evidence: a yes was already recorded for this
                // flag and this observed set says absent. Surface it, first evidence wins.
                conflicts.push(
                    amendmentVoteConflictEvent({
                        validatorMasterKey: validatorKey,
                        amendmentId,
                        changedAt: obs.changedAt,
                        vote: false,
                        flagLedgerIndex,
                    }),
                );
                continue;
            }
            if (flagLedgerIndex < previous.flagLedgerIndex) {
                continue;
            }
            push({
                validatorMasterKey: validatorKey,
                amendmentId,
                changedAt: obs.changedAt,
                vote: false,
                flagLedgerIndex,
            });
            votes.set(amendmentId, { vote: false, flagLedgerIndex });
        }
    }
    return { rows, conflicts };
}

function amendmentVoteConflictEvent(row: AmendmentVoteInsert): CollectorEvent {
    return identityIngestionRejection({
        observedAt: row.changedAt,
        subject: `${row.validatorMasterKey}#${row.amendmentId}#${row.flagLedgerIndex}`,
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
