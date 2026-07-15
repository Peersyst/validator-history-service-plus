import {
    Result,
    type NodeConnectionCloseReason,
    type NodeConnectionSessionClose,
    type NodeConnectionSessionStart,
} from '@vhs-plus/domain';
import type { Db } from '../db.ts';
import type { PostgresOperationFailedError } from '../errors.ts';
import {
    closeNodeConnectionSession,
    closeOpenNodeConnectionSessions,
    openNodeConnectionSession,
} from '../repositories/node-connection-sessions.ts';
import {
    runOpenConnectionSessionWorkflow,
    type OpenConnectionSessionOutcome,
    type SessionOpenBarrier,
} from './session-barrier.ts';
import { runOp } from './op.ts';

// Abort-compensation close retry: a transient DB blip must not leak an open row while the barrier still
// holds the pool open. Bounded so the drain (and its shutdown deadline) still bounds total teardown, and
// narrow to this one close: the seal check stops it the instant pool.end() becomes imminent.
const ABORT_COMPENSATION_CLOSE_ATTEMPTS = 3;
const ABORT_COMPENSATION_CLOSE_RETRY_DELAY_MS = 1_000;

/** Options for one session open. The signal is the worker's per-attempt cancellation. */
export interface OpenConnectionSessionOptions {
    readonly signal?: AbortSignal;
}

/** The stream-facing Postgres write surface. */
export interface PostgresStreamStore {
    closeOpenConnectionSessions(args: {
        readonly closedAt: Date;
        readonly reason: NodeConnectionCloseReason;
    }): Promise<Result<void, PostgresOperationFailedError>>;
    openConnectionSession(
        start: NodeConnectionSessionStart,
        opts?: OpenConnectionSessionOptions,
    ): Promise<Result<OpenConnectionSessionOutcome, PostgresOperationFailedError>>;
    closeConnectionSession(close: NodeConnectionSessionClose): Promise<Result<void, PostgresOperationFailedError>>;
}

/** Composition dependencies for the stream store: the pool-shutdown barrier and a shared clock. */
export interface PostgresStreamStoreDeps {
    /** Guards late open workflows against pool shutdown. The pool close drains it before `pool.end()`. */
    readonly barrier: SessionOpenBarrier;
    /** Clock for the abort-compensating close timestamp. */
    readonly now: () => Date;
}

/**
 * Build the concrete Postgres adapter for the stream worker's store interface. Session lifecycle
 * writes are direct store writes, not queued facts: they update intervals and must not be dropped.
 */
export function createPostgresStreamStore(db: Db, deps: PostgresStreamStoreDeps): PostgresStreamStore {
    return {
        // Startup cleanup ('observer_restart') and shutdown ('observer_shutdown') both close every
        // open session in one bulk write, so shutdown fits the signal-handler budget.
        closeOpenConnectionSessions(args) {
            // closeOpenNodeConnectionSessions returns a closed-row count the facade does not expose.
            return runOp('closeOpenConnectionSessions', async () => {
                await closeOpenNodeConnectionSessions(db, args);
            });
        },
        // Anchor, close any stale open row as 'superseded', and insert the new open session in one
        // transaction, returning the superseded id so the supervisor can log and emit a diagnostic. A
        // caller that aborted before the row can be used has it closed inside the same barrier-held
        // workflow, so pool shutdown never races a detached compensating close.
        openConnectionSession(start, opts) {
            return runOp('openConnectionSession', () =>
                runOpenConnectionSessionWorkflow({
                    barrier: deps.barrier,
                    signal: opts?.signal,
                    now: deps.now,
                    abortCloseReason: 'close',
                    open: () => openNodeConnectionSession(db, start),
                    close: (close) => closeNodeConnectionSession(db, close),
                    compensationRetry: {
                        attempts: ABORT_COMPENSATION_CLOSE_ATTEMPTS,
                        delayMs: ABORT_COMPENSATION_CLOSE_RETRY_DELAY_MS,
                    },
                }),
            );
        },
        closeConnectionSession(close) {
            return runOp('closeConnectionSession', () => closeNodeConnectionSession(db, close));
        },
    };
}
