import type { Db } from '../db.ts';
import { nodeStatus, nodeProbe } from '../schema/index.ts';

export type NodeStatusInsert = typeof nodeStatus.$inferInsert;
export type NodeProbeInsert = typeof nodeProbe.$inferInsert;

export async function insertNodeStatus(db: Db, rows: NodeStatusInsert[]): Promise<void> {
    if (rows.length === 0) return;
    await db.insert(nodeStatus).values(rows).onConflictDoNothing();
}

export async function insertNodeProbe(db: Db, rows: NodeProbeInsert[]): Promise<void> {
    if (rows.length === 0) return;
    await db.insert(nodeProbe).values(rows).onConflictDoNothing();
}
