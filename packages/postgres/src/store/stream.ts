import {
    Result,
    type NodeConnectionCloseReason,
    type NodeConnectionSessionClose,
    type NodeConnectionSessionStart,
} from '@vhs-plus/domain';
import type { Db } from '../db.ts';
import type { ObserverStoreError } from '../errors.ts';
import {
    closeNodeConnectionSession,
    closeOpenNodeConnectionSessions,
    openNodeConnectionSession,
    type OpenedNodeConnectionSession,
} from '../repositories/nodes.ts';
import { runStoreOp } from './run-store-op.ts';

/** The stream-facing Postgres write surface. */
export interface PostgresStreamStore {
    closeOpenConnectionSessions(args: {
        readonly closedAt: Date;
        readonly reason: NodeConnectionCloseReason;
    }): Promise<Result<void, ObserverStoreError>>;
    openConnectionSession(
        start: NodeConnectionSessionStart,
    ): Promise<Result<OpenedNodeConnectionSession, ObserverStoreError>>;
    closeConnectionSession(close: NodeConnectionSessionClose): Promise<Result<void, ObserverStoreError>>;
}

/**
 * Build the concrete Postgres adapter for the stream worker seam. Session lifecycle writes are
 * direct store writes, not queued facts: they update intervals and must not be dropped.
 */
export function createPostgresStreamStore(db: Db): PostgresStreamStore {
    return {
        // Startup cleanup ('observer_restart') and shutdown ('observer_shutdown') both close every
        // open session in one bulk write, so shutdown fits the signal-handler budget.
        closeOpenConnectionSessions(args) {
            // closeOpenNodeConnectionSessions returns a closed-row count the facade does not expose.
            return runStoreOp('closeOpenConnectionSessions', async () => {
                await closeOpenNodeConnectionSessions(db, args);
            });
        },
        // Anchor, close any stale open row as 'superseded', and insert the new open session in one
        // transaction, returning the superseded id so the supervisor can log and emit a diagnostic.
        openConnectionSession(start) {
            return runStoreOp('openConnectionSession', () => openNodeConnectionSession(db, start));
        },
        closeConnectionSession(close) {
            return runStoreOp('closeConnectionSession', () => closeNodeConnectionSession(db, close));
        },
    };
}
