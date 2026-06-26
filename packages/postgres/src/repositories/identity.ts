import { sql } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { validator, node, publisher, amendment } from '../schema/index.ts';

export type ValidatorInsert = typeof validator.$inferInsert;
export type NodeInsert = typeof node.$inferInsert;
export type PublisherInsert = typeof publisher.$inferInsert;
export type AmendmentInsert = typeof amendment.$inferInsert;

export async function insertValidatorIdentities(db: Db, rows: ValidatorInsert[]): Promise<void> {
    if (rows.length === 0) return;
    await db.insert(validator).values(rows).onConflictDoNothing();
}

export async function insertNodeIdentities(db: Db, rows: NodeInsert[]): Promise<void> {
    if (rows.length === 0) return;
    await db.insert(node).values(rows).onConflictDoNothing();
}

export async function insertAmendmentIds(db: Db, amendmentIds: string[]): Promise<void> {
    const rows = Array.from(new Set(amendmentIds)).map((amendmentId) => ({ amendmentId }));
    if (rows.length === 0) return;
    await db.insert(amendment).values(rows).onConflictDoNothing();
}

export async function upsertPublishers(db: Db, rows: PublisherInsert[]): Promise<void> {
    const deduped = mergePublishers(rows);
    if (deduped.length === 0) return;
    await db
        .insert(publisher)
        .values(deduped)
        .onConflictDoUpdate({
            target: publisher.publisherId,
            set: {
                uri: sql`coalesce(excluded.uri, ${publisher.uri})`,
                name: sql`coalesce(excluded.name, ${publisher.name})`,
            },
        });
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

function mergePublishers(rows: PublisherInsert[]): PublisherInsert[] {
    const merged = new Map<string, PublisherInsert>();
    for (const row of rows) {
        const existing = merged.get(row.publisherId);
        if (existing === undefined) {
            merged.set(row.publisherId, { ...row });
            continue;
        }
        if (row.uri != null) existing.uri = row.uri;
        if (row.name != null) existing.name = row.name;
    }
    return Array.from(merged.values());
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
