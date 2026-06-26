// Callers decide whether a value changed. These helpers only make replay idempotent.
import type { Db } from '../db.ts';
import { validatorStatus, amendmentVote, amendmentStatus, manifest, nodeGeo } from '../schema/index.ts';

export type ValidatorStatusInsert = typeof validatorStatus.$inferInsert;
export type AmendmentVoteInsert = typeof amendmentVote.$inferInsert;
export type AmendmentStatusInsert = typeof amendmentStatus.$inferInsert;
export type ManifestInsert = typeof manifest.$inferInsert;
export type NodeGeoInsert = typeof nodeGeo.$inferInsert;

export async function appendValidatorStatus(db: Db, rows: ValidatorStatusInsert[]): Promise<void> {
    if (rows.length === 0) return;
    await db.insert(validatorStatus).values(rows).onConflictDoNothing();
}

export async function appendAmendmentVotes(db: Db, rows: AmendmentVoteInsert[]): Promise<void> {
    if (rows.length === 0) return;
    await db.insert(amendmentVote).values(rows).onConflictDoNothing();
}

export async function appendAmendmentStatus(db: Db, rows: AmendmentStatusInsert[]): Promise<void> {
    if (rows.length === 0) return;
    await db.insert(amendmentStatus).values(rows).onConflictDoNothing();
}

export async function appendManifests(db: Db, rows: ManifestInsert[]): Promise<void> {
    if (rows.length === 0) return;
    await db.insert(manifest).values(rows).onConflictDoNothing();
}

export async function appendNodeGeo(db: Db, rows: NodeGeoInsert[]): Promise<void> {
    if (rows.length === 0) return;
    await db.insert(nodeGeo).values(rows).onConflictDoNothing();
}
