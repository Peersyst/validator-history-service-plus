import { keepEarliestFirstSeenByKey, nodePublicKeyToString, type NodePublicKey } from '@vhs-plus/domain';
import type { Db } from '../db.ts';
import { node } from '../schema/index.ts';

// Row and operation types
//
export type NodeInsert = typeof node.$inferInsert;

// Persistence projections
//
/**
 * Persistence projection: the node identity anchors implied by observations. Any observation type that
 * carries a key and a time qualifies. The earliest-first-seen rule lives in the domain
 * ({@link keepEarliestFirstSeenByKey}).
 */
export function toNodeAnchors(
    observations: readonly {
        readonly nodePublicKey: NodePublicKey;
        readonly observedAt: Date;
    }[],
): NodeInsert[] {
    return [
        ...keepEarliestFirstSeenByKey(
            observations.map((o) => ({ publicKey: nodePublicKeyToString(o.nodePublicKey), firstSeen: o.observedAt })),
            (i) => i.publicKey,
        ),
    ];
}

// Primitive writes
//
export async function insertNodeIdentities(db: Db, rows: NodeInsert[]): Promise<void> {
    if (rows.length === 0) return;
    await db.insert(node).values(rows).onConflictDoNothing();
}

// Public reads
//
/** Every anchored node public key, used to seed the crawl worker's listed-key admission gate at boot. */
export async function loadNodePublicKeysSnapshot(db: Db): Promise<string[]> {
    const rows = await db.select({ publicKey: node.publicKey }).from(node);
    return rows.map((row) => row.publicKey);
}
