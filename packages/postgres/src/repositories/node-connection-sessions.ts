import {
    nodeConnectionSessionIdToNumber,
    nodePublicKeyToString,
    parseNodeConnectionSessionId,
    type NodeConnectionCloseReason,
    type NodeConnectionSessionClose,
    type NodeConnectionSessionId,
    type NodeConnectionSessionStart,
} from '@vhs-plus/domain';
import { and, eq, isNull } from 'drizzle-orm';
import type { Db } from '../db.ts';
import { nodeConnectionSession } from '../schema/index.ts';
import { insertNodeIdentities, toNodeAnchors } from './node-identities.ts';
import { unwrapOrThrow } from './unwrap.ts';

// Row and operation types
//
export type NodeConnectionSessionInsert = typeof nodeConnectionSession.$inferInsert;

/** Result of opening one node connection session, carrying the id of any superseded stale open row. */
export interface OpenedNodeConnectionSession {
    readonly sessionId: NodeConnectionSessionId;
    readonly supersededSessionId: NodeConnectionSessionId | null;
}

// Persistence projections
//
/** Persistence projection: a domain session start to its `node_connection_session` insert row. */
export function toNodeConnectionSessionStartRow(start: NodeConnectionSessionStart): NodeConnectionSessionInsert {
    return {
        nodePublicKey: nodePublicKeyToString(start.nodePublicKey),
        endpointUrl: start.endpointUrl,
        openedAt: start.openedAt,
    };
}

// Primitive writes
//
/** Insert one open session row and return its parsed id so the caller can close that exact session. */
export async function insertNodeConnectionSession(
    db: Db,
    row: NodeConnectionSessionInsert,
): Promise<NodeConnectionSessionId> {
    const rows = await db
        .insert(nodeConnectionSession)
        .values(row)
        .returning({ sessionId: nodeConnectionSession.sessionId });
    const inserted = rows[0];
    if (inserted === undefined) {
        throw new Error('insertNodeConnectionSession did not return a session id');
    }

    return unwrapOrThrow(parseNodeConnectionSessionId(inserted.sessionId));
}

/** Close one session by id, only if it is still open, so a repeated close stays a no-op. */
export async function closeNodeConnectionSession(db: Db, close: NodeConnectionSessionClose): Promise<void> {
    await db
        .update(nodeConnectionSession)
        .set({ closedAt: close.closedAt, closeReason: close.reason, closeCode: close.closeCode })
        .where(
            and(
                eq(nodeConnectionSession.sessionId, nodeConnectionSessionIdToNumber(close.sessionId)),
                isNull(nodeConnectionSession.closedAt),
            ),
        );
}

/**
 * Close every open session in one write, returning the closed count. Startup cleanup uses reason
 * `observer_restart`. Shutdown uses `observer_shutdown` so it fits the signal-handler budget
 * regardless of session count.
 */
export async function closeOpenNodeConnectionSessions(
    db: Db,
    args: { readonly closedAt: Date; readonly reason: NodeConnectionCloseReason },
): Promise<number> {
    const closed = await db
        .update(nodeConnectionSession)
        .set({ closedAt: args.closedAt, closeReason: args.reason })
        .where(isNull(nodeConnectionSession.closedAt))
        .returning({ sessionId: nodeConnectionSession.sessionId });

    return closed.length;
}

// Write workflows and state transitions
//
/**
 * Open one node connection session in a single transaction: anchor the node identity (a stream can
 * connect before a crawl persistence retry finishes), close any stale open row as superseded, then
 * insert the new open session. A still-open row here can only be a lost close write, because one
 * deployment owns the database and the supervisor never opens a node already in its active map.
 * Without closing the stale row, a lost close would block that node's reconnection until observer
 * restart. The superseded id is returned so the caller can log and emit a diagnostic event. The
 * partial unique index stays the integrity backstop inside the transaction.
 */
export async function openNodeConnectionSession(
    db: Db,
    start: NodeConnectionSessionStart,
): Promise<OpenedNodeConnectionSession> {
    return db.transaction(async (tx) => {
        await insertNodeIdentities(
            tx,
            toNodeAnchors([{ nodePublicKey: start.nodePublicKey, observedAt: start.openedAt }]),
        );

        const superseded = await tx
            .update(nodeConnectionSession)
            .set({ closedAt: start.openedAt, closeReason: 'superseded' })
            .where(
                and(
                    eq(nodeConnectionSession.nodePublicKey, nodePublicKeyToString(start.nodePublicKey)),
                    isNull(nodeConnectionSession.closedAt),
                ),
            )
            .returning({ sessionId: nodeConnectionSession.sessionId });

        const sessionId = await insertNodeConnectionSession(tx, toNodeConnectionSessionStartRow(start));
        const supersededRow = superseded[0];

        return {
            sessionId,
            supersededSessionId:
                supersededRow === undefined
                    ? null
                    : unwrapOrThrow(parseNodeConnectionSessionId(supersededRow.sessionId)),
        };
    });
}
