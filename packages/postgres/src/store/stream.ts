import {
    Result,
    type NodeConnectionCloseReason,
    type NodeConnectionSessionClose,
    type NodeConnectionSessionStart,
} from '@vhs-plus/domain';
import type { Db } from '../db.ts';
import { PostgresOperationFailedError, type ObserverStoreError } from '../errors.ts';
import {
    closeNodeConnectionSession,
    closeOpenNodeConnectionSessions,
    openNodeConnectionSession,
    type OpenedNodeConnectionSession,
} from '../repositories/nodes.ts';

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
        async closeOpenConnectionSessions(args) {
            try {
                await closeOpenNodeConnectionSessions(db, args);
                return Result.ok();
            } catch (cause: unknown) {
                return Result.err(
                    new PostgresOperationFailedError({ operation: 'closeOpenConnectionSessions', cause }),
                );
            }
        },

        // Anchor, close any stale open row as 'superseded', and insert the new open session in one
        // transaction, returning the superseded id so the supervisor can log and emit a diagnostic.
        async openConnectionSession(start) {
            try {
                return Result.ok(await openNodeConnectionSession(db, start));
            } catch (cause: unknown) {
                return Result.err(new PostgresOperationFailedError({ operation: 'openConnectionSession', cause }));
            }
        },

        async closeConnectionSession(close) {
            try {
                await closeNodeConnectionSession(db, close);
                return Result.ok();
            } catch (cause: unknown) {
                return Result.err(new PostgresOperationFailedError({ operation: 'closeConnectionSession', cause }));
            }
        },
    };
}
