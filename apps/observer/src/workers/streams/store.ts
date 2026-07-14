import type {
    NodeConnectionCloseReason,
    NodeConnectionSessionClose,
    NodeConnectionSessionId,
    NodeConnectionSessionStart,
    Result,
} from '@vhs-plus/domain';

/** Tagged stream-store failure surfaced by the stream worker. */
export type StreamStoreError = Error & { readonly _tag: string };

/** A successful open: the new session id, the stale open row it superseded (if any), and abort handling. */
export interface OpenedConnectionSession {
    readonly sessionId: NodeConnectionSessionId;
    readonly supersededSessionId: NodeConnectionSessionId | null;
    /**
     * True when the store observed the attempt's abort while opening and, as one workflow the pool
     * cannot close underneath, closed the row it inserted (or, past pool shutdown, left it for the next
     * reap-on-start). The worker must not activate or re-close the row.
     */
    readonly closedOnAbort: boolean;
}

/** Options for one session open. The signal is the worker's per-attempt cancellation. */
export interface OpenConnectionSessionOptions {
    readonly signal?: AbortSignal;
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
        opts?: OpenConnectionSessionOptions,
    ): Promise<Result<OpenedConnectionSession, StreamStoreError>>;
    closeConnectionSession(close: NodeConnectionSessionClose): Promise<Result<void, StreamStoreError>>;
}
