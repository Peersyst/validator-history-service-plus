import type {
    NodeConnectionCloseReason,
    NodeConnectionSessionClose,
    NodeConnectionSessionId,
    NodeConnectionSessionStart,
    Result,
} from '@vhs-plus/domain';

/** Tagged stream-store failure surfaced by the stream worker. */
export type StreamStoreError = Error & { readonly _tag: string };

/** A successful open: the new session id plus the stale open row it superseded, if any. */
export interface OpenedConnectionSession {
    readonly sessionId: NodeConnectionSessionId;
    readonly supersededSessionId: NodeConnectionSessionId | null;
}

/**
 * The store methods the stream worker uses. Session lifecycle rows are direct store writes, not
 * queued facts: they update intervals and must not be dropped.
 */
export interface StreamStore {
    closeOpenConnectionSessions(args: {
        readonly closedAt: Date;
        readonly reason: NodeConnectionCloseReason;
    }): Promise<Result<void, StreamStoreError>>;
    openConnectionSession(
        start: NodeConnectionSessionStart,
    ): Promise<Result<OpenedConnectionSession, StreamStoreError>>;
    closeConnectionSession(close: NodeConnectionSessionClose): Promise<Result<void, StreamStoreError>>;
}
