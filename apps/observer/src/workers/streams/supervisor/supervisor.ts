import {
    createStreamNetworkMismatchObservation,
    Result,
    type NodeConnectionCloseReason,
    type NodeConnectionSessionId,
    type NodePublicKey,
} from '@vhs-plus/domain';
import {
    type FactType,
    makeStreamConnectFailedEvent,
    makeStreamDisconnectedEvent,
    makeStreamReconnectScheduledEvent,
    makeStreamSessionSupersededEvent,
    makeStreamSubscribedEvent,
    makeStreamSubscribeFailedEvent,
    queuedFact,
    type FactForType,
} from '@vhs-plus/facts';
import type { StreamEndpointCandidate, StreamEndpointDefaults, XrplStreamClient } from '@vhs-plus/xrpl';
import type { Component, ShutdownContext } from '../../../runtime/lifecycle.ts';
import type { AgreedLedgerReporter, AgreedLedgerState } from '../../../runtime/agreed-ledger.ts';
import type { Logger } from '../../../runtime/logger.ts';
import {
    awaitOwnedWorkWithinShutdown,
    PRODUCER_SHUTDOWN_SETTLE_CAP_MS,
    settleOrAbort,
} from '../../../runtime/shutdown.ts';
import { sleepOrAbort } from '../../../runtime/sleep.ts';
import type { FactWriter } from '../../../writer/writer.ts';
import type { StreamCandidateRegistry } from '../registry.ts';
import type { MessageDispatch } from '../dispatch.ts';
import type { StreamHealth } from '../health.ts';
import type { StreamStore } from '../store.ts';
import type { LedgerQuorum } from '../ledger-quorum.ts';
import { type ActiveStreamSession, type StreamAttemptLease, StreamCandidateState } from './candidate-state.ts';
import {
    attemptSubscribedEndpoint,
    type EndpointAttemptFailure,
    type EndpointNetworkMismatch,
    type SubscribedEndpoint,
} from './endpoint-attempt.ts';

export interface StreamSupervisorDeps {
    readonly writer: FactWriter;
    readonly store: StreamStore;
    readonly candidates: StreamCandidateRegistry;
    readonly client: XrplStreamClient;
    readonly health: StreamHealth;
    readonly messageDispatch: MessageDispatch;
    readonly ledgerQuorum: LedgerQuorum;
    readonly agreedLedger: AgreedLedgerReporter & Pick<AgreedLedgerState, 'clearAgreedLedger'>;
    readonly logger: Logger;
    readonly now: () => Date;
    readonly endpointDefaults: StreamEndpointDefaults;
    readonly expectedNetworkId: number | null;
    readonly attemptBackoffBaseMs: number;
    readonly attemptBackoffMaxMs: number;
    readonly reconcileIntervalMs: number;
    readonly connectConcurrency: number;
}

// A lost close write is later self-healed when the next successful open closes the stale row.
const SESSION_CLOSE_ATTEMPTS = 3;
const SESSION_CLOSE_RETRY_DELAY_MS = 1_000;

// Every session subscribes to the ledger stream, which ticks about every 4 seconds on mainnet, so
// 30 seconds of total silence means the TCP flow died without a close frame (NAT reset, network
// blip). Without this teardown the session stays a zombie forever: no close or error event ever
// fires and the active slot never reconnects. Swept on its own timer so detection latency does not
// depend on the much slower reconcile cadence.
const STALE_SESSION_TIMEOUT_MS = 30_000;
const STALE_SWEEP_INTERVAL_MS = 10_000;

/**
 * The stream worker: owns one connection state machine per crawl-discovered candidate
 * (`idle | connecting | active | cooldown`), opens a `node_connection_session` only after a
 * successful subscribe plus DB insert, and keeps every message callback free of Postgres awaits.
 * The reconcile loop scans the registry snapshot and fires only due attempts, so duplicate concurrent
 * attempts cannot start. A preferred-IP change may abort a connecting attempt and refresh candidate
 * metadata on connecting or active entries.
 */
export class StreamSupervisor implements Component {
    readonly name = 'stream-supervisor';
    private readonly deps: StreamSupervisorDeps;
    private readonly messageDispatch: MessageDispatch;
    private readonly candidateState: StreamCandidateState;
    private readonly attempts = new Set<Promise<void>>();
    // The two detached session-close paths (activation-cancelled and disconnect) are supervisor-owned
    // work, tracked separately from connect attempts so stop can await already-issued closes before the
    // bulk observer_shutdown write, without conflating them with the connect-attempt drain.
    private readonly sessionCloses = new Set<Promise<void>>();
    // Aborted the instant stop begins, so a session close waiting out its inter-retry delay wakes and
    // bails to the bulk write instead of holding the shutdown open. Distinct from the deadline signal:
    // this fires on every stop, the deadline only bounds writes already in flight.
    private readonly stopping = new AbortController();
    private timer?: NodeJS.Timeout | undefined;
    private staleTimer?: NodeJS.Timeout | undefined;
    private running = false;

    constructor(deps: StreamSupervisorDeps) {
        this.deps = deps;
        this.messageDispatch = deps.messageDispatch;
        this.candidateState = new StreamCandidateState({
            endpointDefaults: deps.endpointDefaults,
            attemptBackoffBaseMs: deps.attemptBackoffBaseMs,
            attemptBackoffMaxMs: deps.attemptBackoffMaxMs,
            connectConcurrency: deps.connectConcurrency,
        });
    }

    async start(): Promise<void> {
        // Sessions a crashed observer left open are closed at observer start, never deleted.
        const reaped = await this.deps.store.closeOpenConnectionSessions({
            closedAt: this.deps.now(),
            reason: 'observer_restart',
        });
        if (Result.isError(reaped)) {
            throw reaped.error;
        }
        this.running = true;
        this.reconcile();
        this.timer = setInterval(() => this.reconcile(), this.deps.reconcileIntervalMs);
        this.staleTimer = setInterval(() => this.sweepStaleSessions(), STALE_SWEEP_INTERVAL_MS);
    }

    async stop(ctx?: ShutdownContext): Promise<void> {
        if (!this.running) {
            return;
        }
        this.running = false;
        // Wake any session close waiting out its inter-retry delay so it bails to the bulk write below
        // instead of holding stop open. New closes no longer launch once running is false.
        this.stopping.abort();
        const signal = ctx?.signal;
        if (this.timer) {
            clearInterval(this.timer);
            this.timer = undefined;
        }
        if (this.staleTimer) {
            clearInterval(this.staleTimer);
            this.staleTimer = undefined;
        }

        this.candidateState.stop();
        this.deps.ledgerQuorum.clear();
        this.deps.agreedLedger.clearAgreedLedger();
        this.deps.health.setConnectedNodes(0);

        // Await in-flight connect attempts, bounded by a short local settling cap. A hung attempt must
        // not block the session-close drain, the bulk close, or the writer drain that follow in teardown
        // order, and must not consume the shared grace those later stages still need. An attempt settling
        // here never launches a new close: running is already false.
        await awaitOwnedWorkWithinShutdown({
            tasks: this.attempts,
            signal,
            settleCapMs: PRODUCER_SHUTDOWN_SETTLE_CAP_MS,
            logger: this.deps.logger,
            module: 'streams',
            message: 'stream attempt rejected after shutdown deadline',
        });

        // Await session closes already issued before shutdown, within the same short cap. Their retry
        // delays were just cancelled, so this only drains a close that was already mid-write. The rest
        // bail and defer to the bulk write.
        await awaitOwnedWorkWithinShutdown({
            tasks: this.sessionCloses,
            signal,
            settleCapMs: PRODUCER_SHUTDOWN_SETTLE_CAP_MS,
            logger: this.deps.logger,
            module: 'streams',
            message: 'stream session close rejected after shutdown deadline',
        });

        // One bulk write fits the signal-handler budget regardless of session count and closes any row
        // a lost or bailed close left open. A dead DB at SIGTERM must not block shutdown: bound the wait
        // by the same deadline and log, the reap-on-start pass closes still-open rows as observer_restart
        // on the next boot.
        await this.bulkCloseOpenSessionsWithinShutdown(signal);
    }

    /** Issue the bulk observer_shutdown close, observe its result whenever it settles, and never wait
     * for it past the shutdown deadline. */
    private async bulkCloseOpenSessionsWithinShutdown(signal: AbortSignal | undefined): Promise<void> {
        if (signal?.aborted) {
            // The shutdown deadline already elapsed. Starting the bulk close now would launch a query
            // that can outlive the budget and race pool.end(). Skip it and let the next boot's
            // reap-on-start pass close still-open rows as observer_restart.
            this.deps.logger.warn(
                { module: 'streams' },
                'skipping bulk-close of open sessions: shutdown deadline already elapsed',
            );
            return;
        }
        const closed = this.deps.store
            .closeOpenConnectionSessions({ closedAt: this.deps.now(), reason: 'observer_shutdown' })
            .then(
                (result) => {
                    if (Result.isError(result)) {
                        this.deps.logger.error(
                            { module: 'streams', err: result.error },
                            'failed to bulk-close open sessions at shutdown',
                        );
                    }
                },
                (cause: unknown) => {
                    this.deps.logger.error(
                        { module: 'streams', err: cause },
                        'bulk-close open sessions rejected at shutdown',
                    );
                },
            );
        await settleOrAbort(closed, signal);
    }

    /** Pure scan: sync state with the registry snapshot, then fire only due attempts. */
    private reconcile(): void {
        if (!this.running) {
            return;
        }
        const result = this.candidateState.reconcile(this.deps.candidates.snapshot(), this.deps.now().getTime());
        for (const node of result.evictedNodes) {
            this.deps.ledgerQuorum.evict(node);
        }
        for (const attempt of result.attempts) {
            this.startAttempt(attempt);
        }
        if (result.attempts.length === 0) {
            return;
        }
        this.deps.logger.debug(
            {
                module: 'streams',
                data: {
                    ...result.counts,
                    started: result.attempts.length,
                },
            },
            'stream reconcile admitted candidates',
        );
    }

    private startAttempt(attemptLease: StreamAttemptLease): void {
        const attempt = this.runAttempt(attemptLease).catch((error: unknown) => {
            // runAttempt handles its own failures. This is a supervisor bug backstop.
            this.deps.logger.error(
                { module: 'streams', err: error, data: { node: attemptLease.candidate.nodePublicKey } },
                'stream attempt escaped its error handling',
            );
            this.candidateState.fail(attemptLease, attemptLease.previousFailures + 1, this.deps.now().getTime());
        });
        this.attempts.add(attempt);
        void attempt.finally(() => {
            this.attempts.delete(attempt);
            // Refill the freed node slot immediately. Waiting for the periodic reconcile tick turns
            // a large candidate fleet into slow fixed-size waves even when failures settle quickly.
            this.reconcile();
        });
    }

    private async runAttempt(attempt: StreamAttemptLease): Promise<void> {
        const candidate = attempt.candidate;
        const outcome = await attemptSubscribedEndpoint<ActiveStreamSession>({
            candidate,
            endpointDefaults: this.deps.endpointDefaults,
            lastGoodUrl: attempt.lastGoodUrl,
            previousFailures: attempt.previousFailures,
            signal: attempt.signal,
            client: this.deps.client,
            expectedNetworkId: this.deps.expectedNetworkId,
            logger: this.deps.logger,
            now: this.deps.now,
            isCurrent: () => this.candidateState.isCurrentAttempt(attempt),
            onMessage: (session, json) => {
                const arrivalTime = this.deps.now();
                const dispatched = this.messageDispatch.dispatch(candidate.nodePublicKey, json, arrivalTime);
                if (dispatched.kind === 'network-mismatch') {
                    try {
                        this.enqueueNetworkMismatch(
                            candidate.nodePublicKey,
                            session.endpointUrl,
                            dispatched.actualNetworkId,
                            arrivalTime,
                        );
                    } catch (error: unknown) {
                        this.deps.logger.error(
                            { module: 'streams', err: error, data: { node: candidate.nodePublicKey } },
                            'failed to enqueue stream network mismatch, endpoint still rejected',
                        );
                    }
                    this.handleDisconnect(candidate.nodePublicKey, session, 'network_mismatch', null);
                    return;
                }
                session.lastMessageAtMs = arrivalTime.getTime();
            },
            onDisconnect: (session, reason, closeCode) => {
                this.handleDisconnect(candidate.nodePublicKey, session, reason, closeCode);
            },
        });
        if (outcome.kind === 'cancelled' || attempt.signal.aborted) {
            return;
        }
        const consecutiveFailures = attempt.previousFailures + 1;
        if (outcome.kind === 'failed') {
            this.candidateState.fail(attempt, consecutiveFailures, this.deps.now().getTime());
            try {
                this.enqueueNetworkMismatches(candidate.nodePublicKey, outcome.networkMismatches);
            } catch (error: unknown) {
                // The attempt already failed for its own reason. A rejected mismatch enqueue must not
                // swallow the attempt-failure diagnostic that still describes why nothing connected.
                this.deps.logger.error(
                    { module: 'streams', err: error, data: { node: candidate.nodePublicKey } },
                    'failed to enqueue stream network mismatch, attempt still failed',
                );
            }
            if (this.candidateState.shouldRecordAttemptFailure(consecutiveFailures)) {
                this.enqueueAttemptFailureDiagnostic(candidate, outcome.failure, outcome.attemptedUrls);
            }
            return;
        }

        try {
            this.enqueueNetworkMismatches(candidate.nodePublicKey, outcome.networkMismatches);
        } catch (error: unknown) {
            outcome.endpoint.stream.close();
            this.candidateState.fail(attempt, consecutiveFailures, this.deps.now().getTime());
            throw error;
        }
        const activation = await this.activateEndpoint(attempt, outcome.endpoint);
        if (activation === 'active' || activation === 'cancelled') {
            return;
        }
        if (activation === 'network-mismatch') {
            // Same cooldown transition as any other rejected activation, without an attempt-failure
            // diagnostic: the changelog fact already carries endpoint and both network IDs.
            this.candidateState.fail(attempt, consecutiveFailures, this.deps.now().getTime());
            return;
        }
        if (this.candidateState.shouldRecordAttemptFailure(consecutiveFailures)) {
            this.enqueueDiagnostic(
                makeStreamConnectFailedEvent({
                    observedAt: this.deps.now(),
                    nodePublicKey: candidate.nodePublicKey,
                    reason: 'session_open_failed',
                    attemptedUrls: outcome.attemptedUrls,
                }),
            );
        }
        this.candidateState.fail(attempt, consecutiveFailures, this.deps.now().getTime());
    }

    private enqueueNetworkMismatches(
        nodePublicKey: NodePublicKey,
        mismatches: readonly EndpointNetworkMismatch[],
    ): void {
        for (const mismatch of mismatches) {
            this.enqueueNetworkMismatch(
                nodePublicKey,
                mismatch.endpointUrl,
                mismatch.actualNetworkId,
                mismatch.observedAt,
                mismatch.expectedNetworkId,
            );
        }
    }

    private enqueueNetworkMismatch(
        nodePublicKey: NodePublicKey,
        endpointUrl: string,
        actualNetworkId: number,
        observedAt: Date,
        expectedNetworkId: number | null = this.deps.expectedNetworkId,
    ): void {
        if (expectedNetworkId === null) {
            throw new Error('stream network mismatch requires a configured expected network id');
        }
        this.deps.logger.warn(
            {
                module: 'streams',
                data: { node: nodePublicKey, endpointUrl, expectedNetworkId, actualNetworkId },
            },
            'stream endpoint rejected: network id mismatch',
        );
        this.deps.writer.enqueue(
            queuedFact.streamNetworkMismatch(
                createStreamNetworkMismatchObservation(
                    { nodePublicKey, endpointUrl, expectedNetworkId, actualNetworkId, observedAt },
                    {
                        attemptBackoffMaxMs: this.deps.attemptBackoffMaxMs,
                        reconcileIntervalMs: this.deps.reconcileIntervalMs,
                    },
                ),
            ),
        );
    }

    private enqueueAttemptFailureDiagnostic(
        candidate: StreamEndpointCandidate,
        failure: EndpointAttemptFailure,
        attemptedUrls: number,
    ): void {
        switch (failure.kind) {
            case 'identity-failed':
                this.enqueueDiagnostic(
                    makeStreamConnectFailedEvent({
                        observedAt: this.deps.now(),
                        nodePublicKey: candidate.nodePublicKey,
                        reason: failure.reason,
                        attemptedUrls,
                    }),
                );
                return;
            case 'network-mismatch':
                // The dedicated changelog fact above carries endpoint and both network IDs.
                return;
            case 'subscribe-failed':
                this.enqueueDiagnostic(
                    makeStreamSubscribeFailedEvent({
                        observedAt: this.deps.now(),
                        nodePublicKey: candidate.nodePublicKey,
                        reason: 'all_endpoints_failed',
                        attemptedUrls,
                    }),
                );
                return;
            case 'connect-failed':
                this.enqueueDiagnostic(
                    makeStreamConnectFailedEvent({
                        observedAt: this.deps.now(),
                        nodePublicKey: candidate.nodePublicKey,
                        reason: 'all_endpoints_failed',
                        attemptedUrls,
                    }),
                );
                return;
            default:
                assertNever(failure);
        }
    }

    private async activateEndpoint(
        attempt: StreamAttemptLease,
        endpoint: SubscribedEndpoint<ActiveStreamSession>,
    ): Promise<'active' | 'cancelled' | 'session-open-failed' | 'network-mismatch'> {
        const node = attempt.candidate.nodePublicKey;
        const { preferredIp, stream, url } = endpoint;
        if (attempt.signal.aborted || !this.candidateState.isCurrentAttempt(attempt)) {
            stream.close();
            return 'cancelled';
        }
        const opened = await this.deps.store.openConnectionSession(
            { nodePublicKey: node, endpointUrl: url, openedAt: this.deps.now() },
            { signal: attempt.signal },
        );
        if (Result.isError(opened)) {
            this.deps.logger.error(
                { module: 'streams', err: opened.error, data: { node, url } },
                'failed to open connection session, closing socket',
            );
            stream.close();
            return 'session-open-failed';
        }
        if (opened.value.closedOnAbort) {
            // The store observed the abort while opening and closed the row it inserted as one workflow
            // pool shutdown drains, or left it to the next reap-on-start once the pool was closing. No
            // detached close is left to race pool shutdown, so just drop the socket.
            stream.close();
            return 'cancelled';
        }
        if (attempt.signal.aborted || !this.candidateState.isCurrentAttempt(attempt)) {
            // Aborted or replaced after the store's post-insert check. This attempt is still tracked, so
            // stop drains it before the bulk close. The tracked close covers the row while running, and
            // the bulk observer_shutdown close covers it during shutdown.
            stream.close();
            this.trackSessionClose(node, opened.value.sessionId, 'close', null);
            return 'cancelled';
        }
        if (opened.value.supersededSessionId !== null) {
            this.deps.logger.warn(
                { module: 'streams', data: { node, supersededSessionId: opened.value.supersededSessionId } },
                'closed a stale open connection session as superseded',
            );
            this.enqueueDiagnostic(
                makeStreamSessionSupersededEvent({ observedAt: this.deps.now(), nodePublicKey: node }),
            );
        }

        const session: ActiveStreamSession = {
            sessionId: opened.value.sessionId,
            stream,
            endpointUrl: url,
            preferredIp,
            // A subscribed node that never sends a single message goes stale from activation time.
            lastMessageAtMs: this.deps.now().getTime(),
        };

        // One check point suffices because nothing awaits between here and endpoint.activate: any frame
        // that arrives later is dispatched against the live session instead of being screened here. The
        // buffered ordinary frame is deliberately never delivered on this path.
        const mismatch = endpoint.takePendingNetworkMismatch();
        if (mismatch !== null) {
            try {
                this.enqueueNetworkMismatch(
                    node,
                    url,
                    mismatch.actualNetworkId,
                    mismatch.observedAt,
                    mismatch.expectedNetworkId,
                );
            } catch (error: unknown) {
                this.deps.logger.error(
                    { module: 'streams', err: error, data: { node } },
                    'failed to enqueue stream network mismatch, endpoint still rejected',
                );
            }
            stream.close();
            this.trackSessionClose(node, session.sessionId, 'network_mismatch', null);
            return 'network-mismatch';
        }
        if (!this.candidateState.activate(attempt, session, this.deps.now().getTime())) {
            stream.close();
            this.trackSessionClose(node, session.sessionId, 'close', null);
            return 'cancelled';
        }
        endpoint.activate(session);
        this.deps.health.setConnectedNodes(this.candidateState.activeCount());
        this.enqueueDiagnostic(makeStreamSubscribedEvent({ observedAt: this.deps.now(), nodePublicKey: node }));
        endpoint.deliverPendingMessage();
        if (endpoint.pendingDisconnect !== null) {
            this.handleDisconnect(
                node,
                session,
                endpoint.pendingDisconnect.reason,
                endpoint.pendingDisconnect.closeCode,
            );
        }
        return 'active';
    }

    /** Tear down active sessions whose flow went silent past the liveness window. */
    private sweepStaleSessions(): void {
        if (!this.running) {
            return;
        }
        const nowMs = this.deps.now().getTime();
        for (const { node, session, idleMs } of this.candidateState.staleSessions(nowMs, STALE_SESSION_TIMEOUT_MS)) {
            this.deps.logger.warn({ module: 'streams', data: { node, idleMs } }, 'stream session stale, tearing down');
            this.handleDisconnect(node, session, 'stale', null);
        }
    }

    /** Close the interval, emit diagnostics, and apply the candidate retry transition. */
    private handleDisconnect(
        node: NodePublicKey,
        session: ActiveStreamSession,
        reason: NodeConnectionCloseReason,
        closeCode: number | null,
    ): void {
        try {
            const candidatePresent =
                this.running && this.deps.candidates.snapshot().some((candidate) => candidate.nodePublicKey === node);
            const transition = this.candidateState.disconnect(
                node,
                session,
                this.deps.now().getTime(),
                candidatePresent,
            );
            if (transition === null) {
                return; // close and error can both fire for one socket. Handle the first only
            }

            // The connection is torn down: drop its ledger report so a stale far-future value cannot
            // keep corroborating the agreed ledger index after the node stops reporting.
            this.deps.ledgerQuorum.evict(node);
            if (transition.reconnectScheduled) {
                this.enqueueDiagnostic(
                    makeStreamReconnectScheduledEvent({
                        observedAt: this.deps.now(),
                        nodePublicKey: node,
                        retryCount: transition.consecutiveFailures,
                    }),
                );
            }
            this.deps.health.setConnectedNodes(transition.activeCount);
            this.enqueueDiagnostic(
                makeStreamDisconnectedEvent({
                    observedAt: this.deps.now(),
                    nodePublicKey: node,
                    reason: closeCode === null ? reason : `close_code_${closeCode}`,
                }),
            );

            // Callbacks never await Postgres. The close write runs detached with bounded retries,
            // tracked so shutdown can await it. The node's next successful connection closes any stale
            // open row left by a lost close.
            this.trackSessionClose(node, session.sessionId, reason, closeCode);
        } catch (error: unknown) {
            this.deps.logger.error(
                { module: 'streams', err: error, data: { node } },
                'stream disconnect handling failed',
            );
        }
    }

    /**
     * Own a detached session close so shutdown can await it. Once shutdown has begun no new close
     * launches: the bulk observer_shutdown write owns every still-open row, and a fresh retry loop would
     * only race it. A late open that aborts is instead compensated inside the store's own open workflow,
     * which pool shutdown drains, so no close needs to run past the running guard. A close issued before
     * shutdown is tracked here and drained by stop. A close that settles after the drain still has its outcome
     * observed.
     */
    private trackSessionClose(
        node: NodePublicKey,
        sessionId: NodeConnectionSessionId,
        reason: NodeConnectionCloseReason,
        closeCode: number | null,
    ): void {
        if (!this.running) {
            return; // shutdown owns every open row via the bulk observer_shutdown close
        }
        const close = this.closeSessionWithRetries(node, sessionId, reason, closeCode).catch((cause: unknown) => {
            // closeSessionWithRetries handles its own store failures. This backstops a supervisor bug
            // and observes a rejection that could land after stop stops awaiting it.
            this.deps.logger.error(
                { module: 'streams', err: cause, data: { node } },
                'stream session close escaped its error handling',
            );
        });
        this.sessionCloses.add(close);
        void close.finally(() => this.sessionCloses.delete(close));
    }

    private async closeSessionWithRetries(
        node: NodePublicKey,
        sessionId: NodeConnectionSessionId,
        reason: NodeConnectionCloseReason,
        closeCode: number | null,
    ): Promise<void> {
        for (let attempt = 1; attempt <= SESSION_CLOSE_ATTEMPTS; attempt++) {
            if (!this.running) {
                return; // stop()'s bulk shutdown write owns every open row
            }
            const result = await this.deps.store.closeConnectionSession({
                sessionId,
                closedAt: this.deps.now(),
                reason,
                closeCode,
            });
            if (!Result.isError(result)) {
                return;
            }
            this.deps.logger.error(
                { module: 'streams', err: result.error, data: { node, attempt } },
                'failed to close connection session',
            );
            if (attempt < SESSION_CLOSE_ATTEMPTS) {
                // Interruptible: stop aborts `stopping`, waking the delay so the next loop iteration
                // sees running is false and bails to the bulk write instead of holding shutdown open.
                // Unref'd so a detached close retry never holds the process open past shutdown. Resolves
                // early if the signal aborts, so a retry waiting out its delay wakes the instant shutdown
                // begins.
                await sleepOrAbort(SESSION_CLOSE_RETRY_DELAY_MS, this.stopping.signal, {
                    unref: true,
                    onAbort: 'resolve',
                });
            }
        }
    }

    // Collector events are sample facts, and the writer's sample contract is drop-oldest under
    // pressure, never throw. The helper is not a guard: it names the call site as diagnostic
    // emission so product-fact dispatch and telemetry stay visually distinct.
    private enqueueDiagnostic(fact: FactForType<typeof FactType.collectorEvent>): void {
        this.deps.writer.enqueue(fact);
    }
}

function assertNever(value: never): never {
    throw new Error(`unexpected stream supervisor value: ${String(value)}`);
}
