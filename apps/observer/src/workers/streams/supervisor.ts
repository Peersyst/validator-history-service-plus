import {
    parseLedgerIndex,
    Result,
    type NodeConnectionCloseReason,
    type NodeConnectionSessionId,
    type NodePublicKey,
} from '@vhs-plus/domain';
import {
    makeStreamConnectFailedEvent,
    makeStreamDisconnectedEvent,
    makeStreamLedgerRejectedEvent,
    makeStreamMessageRejectedEvent,
    makeStreamReconnectScheduledEvent,
    makeStreamSessionSupersededEvent,
    makeStreamSubscribedEvent,
    makeStreamSubscribeFailedEvent,
    makeStreamValidationRejectedEvent,
    type FactForTable,
} from '@vhs-plus/facts';
import {
    candidateStreamUrls,
    parseStreamMessage,
    StreamSubscribeError,
    type ConnectedXrplStream,
    type StreamEndpointCandidate,
    type StreamEndpointDefaults,
    type StreamName,
    type XrplStreamClient,
    type XrplStreamMessage,
} from '@vhs-plus/xrpl';
import type { Component } from '../../runtime/lifecycle.ts';
import type { Logger } from '../../runtime/logger.ts';
import type { FactWriter } from '../../writer/writer.ts';
import type { StreamCandidateRegistry } from './registry.ts';
import { streamMessageToFacts, type ValidationVerifier } from './facts.ts';
import type { ManifestBackfill, SigningKeyResolver } from './identity.ts';
import type { StreamHealth } from './health.ts';
import type { StreamStore } from './store.ts';
import type { ValidationDeduper } from './deduper.ts';
import type { LedgerQuorum } from './ledger-quorum.ts';
import { enqueueFactThenWarmCache, type ManifestCacheSink } from '../identity/accepted-manifest.ts';

export interface StreamSupervisorDeps {
    readonly writer: FactWriter;
    readonly store: StreamStore;
    readonly candidates: StreamCandidateRegistry;
    readonly client: XrplStreamClient;
    readonly health: StreamHealth;
    readonly deduper: ValidationDeduper;
    readonly ledgerQuorum: LedgerQuorum;
    readonly logger: Logger;
    readonly now: () => Date;
    readonly endpointDefaults: StreamEndpointDefaults;
    readonly attemptBackoffBaseMs: number;
    readonly attemptBackoffMaxMs: number;
    readonly reconcileIntervalMs: number;
    readonly connectConcurrency: number;
    readonly expectedNetworkId: number | null;
    readonly validationMaxLedgerLag: number;
    // Intersection on purpose: the supervisor forwards the read half to the converter and the write
    // half to enqueueFactThenWarmCache, so neither side sees more capability than it owns.
    readonly signingKeys: SigningKeyResolver & ManifestCacheSink;
    readonly manifestBackfill: ManifestBackfill;
    // Optional test seam. Undefined in production, where the converter falls back to real crypto.
    readonly verifyValidation?: ValidationVerifier;
}

interface ActiveSession {
    readonly sessionId: NodeConnectionSessionId;
    readonly stream: ConnectedXrplStream;
    readonly endpointUrl: string;
}

type CandidateState =
    | { readonly kind: 'idle' }
    | { readonly kind: 'connecting'; readonly abort: AbortController }
    | {
          readonly kind: 'active';
          readonly session: ActiveSession;
          readonly connectedAtMs: number;
          readonly previousFailures: number;
      }
    | { readonly kind: 'cooldown'; readonly nextAttemptAt: number; readonly consecutiveFailures: number };

interface CandidateEntry {
    candidate: StreamEndpointCandidate;
    state: CandidateState;
    lastGoodUrl: string | null;
}

// A lost close write is later self-healed when the next successful open closes the stale row.
const SESSION_CLOSE_ATTEMPTS = 3;
const SESSION_CLOSE_RETRY_DELAY_MS = 1_000;

// A session that survives this long proves the endpoint works: its disconnect cools down from
// base so a brief drop recovers fast. A shorter-lived session counts as another consecutive
// failure, so a node that accepts the subscribe and then drops keeps backing off.
const STABLE_SESSION_MS = 60_000;

/**
 * The stream worker: owns one connection state machine per crawl-discovered candidate
 * (`idle | connecting | active | cooldown`), opens a `node_connection_session` only after a
 * successful subscribe plus DB insert, and keeps every message callback free of Postgres awaits.
 * The reconcile loop is a pure scan over the registry snapshot: it fires only due attempts and
 * never touches a connecting or active node, so duplicate concurrent attempts cannot start.
 */
export class StreamSupervisor implements Component {
    readonly name = 'stream-supervisor';
    private readonly deps: StreamSupervisorDeps;
    private readonly entries = new Map<NodePublicKey, CandidateEntry>();
    private readonly attempts = new Set<Promise<void>>();
    private timer?: NodeJS.Timeout | undefined;
    private running = false;

    constructor(deps: StreamSupervisorDeps) {
        this.deps = deps;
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
    }

    async stop(): Promise<void> {
        if (!this.running) {
            return;
        }
        this.running = false;
        if (this.timer) {
            clearInterval(this.timer);
            this.timer = undefined;
        }

        for (const entry of this.entries.values()) {
            if (entry.state.kind === 'connecting') {
                entry.state.abort.abort();
            }
            if (entry.state.kind === 'active') {
                entry.state.session.stream.close();
            }
            entry.state = { kind: 'idle' };
        }
        this.deps.ledgerQuorum.clear();
        this.deps.health.setConnectedNodes(0);
        await Promise.all([...this.attempts]);

        // One bulk write fits the signal-handler budget regardless of session count. A dead DB at
        // SIGTERM must not block shutdown: log and continue, the reap-on-start pass closes the
        // still-open rows as observer_restart on the next boot.
        const closed = await this.deps.store.closeOpenConnectionSessions({
            closedAt: this.deps.now(),
            reason: 'observer_shutdown',
        });
        if (Result.isError(closed)) {
            this.deps.logger.error(
                { module: 'streams', err: closed.error },
                'failed to bulk-close open sessions at shutdown',
            );
        }
    }

    /** Pure scan: sync state with the registry snapshot, then fire only due attempts. */
    private reconcile(): void {
        if (!this.running) {
            return;
        }
        const snapshot = this.deps.candidates.snapshot();
        const byKey = new Map(snapshot.map((c) => [c.nodePublicKey, c]));

        // A candidate that left the registry stops pending attempts and cooldown state, but an
        // already-open subscribed session stays open.
        for (const [key, entry] of this.entries) {
            if (byKey.has(key) || entry.state.kind === 'active') {
                continue;
            }
            if (entry.state.kind === 'connecting') {
                entry.state.abort.abort();
            }
            this.entries.delete(key);
            this.deps.ledgerQuorum.evict(key);
        }

        for (const candidate of snapshot) {
            const key = candidate.nodePublicKey;
            const entry = this.entries.get(key);
            if (entry === undefined) {
                this.entries.set(key, { candidate, state: { kind: 'idle' }, lastGoodUrl: null });
                continue;
            }
            if (entry.candidate.ip !== candidate.ip) {
                // A preferred-IP change resets the backoff (due immediately) and drops the
                // last-good endpoint hint so reconnects stop dialing an address the crawl no
                // longer reports. An in-flight attempt to the old IP is aborted for the same
                // reason. Active sessions are untouched until they drop on their own.
                entry.lastGoodUrl = null;
                if (entry.state.kind === 'connecting') {
                    entry.state.abort.abort();
                }
                if (entry.state.kind === 'cooldown' || entry.state.kind === 'connecting') {
                    entry.state = { kind: 'idle' };
                }
            }
            entry.candidate = candidate;
        }

        const nowMs = this.deps.now().getTime();
        let connecting = this.connectingCount();
        for (const entry of this.entries.values()) {
            if (connecting >= this.deps.connectConcurrency) {
                break;
            }
            const due =
                entry.state.kind === 'idle' || (entry.state.kind === 'cooldown' && entry.state.nextAttemptAt <= nowMs);
            if (!due) {
                continue;
            }
            this.startAttempt(entry);
            connecting++;
        }
    }

    private connectingCount(): number {
        let count = 0;
        for (const entry of this.entries.values()) {
            if (entry.state.kind === 'connecting') {
                count++;
            }
        }
        return count;
    }

    private activeCount(): number {
        let count = 0;
        for (const entry of this.entries.values()) {
            if (entry.state.kind === 'active') {
                count++;
            }
        }
        return count;
    }

    private startAttempt(entry: CandidateEntry): void {
        const previousFailures = entry.state.kind === 'cooldown' ? entry.state.consecutiveFailures : 0;
        const abort = new AbortController();
        entry.state = { kind: 'connecting', abort };
        const attempt = this.runAttempt(entry, abort, previousFailures).catch((error: unknown) => {
            // runAttempt handles its own failures. This is a supervisor bug backstop.
            this.deps.logger.error(
                { module: 'streams', err: error, data: { node: entry.candidate.nodePublicKey } },
                'stream attempt escaped its error handling',
            );
        });
        this.attempts.add(attempt);
        void attempt.finally(() => this.attempts.delete(attempt));
    }

    /** Try the last good endpoint first, then the configured fanout, serially, until one subscribes. */
    private async runAttempt(entry: CandidateEntry, abort: AbortController, previousFailures: number): Promise<void> {
        const candidate = entry.candidate;
        const fanout = candidateStreamUrls(candidate.ip, this.deps.endpointDefaults);
        const urls =
            entry.lastGoodUrl === null
                ? fanout
                : [entry.lastGoodUrl, ...fanout.filter((url) => url !== entry.lastGoodUrl)];

        let attemptedUrls = 0;
        let sawSubscribeStage = false;
        for (const url of urls) {
            if (abort.signal.aborted) {
                return; // stop or candidate drop already cleaned up: schedule nothing further
            }
            attemptedUrls++;
            const connected = await this.connectOne(entry, url, abort, previousFailures);
            if (connected === 'subscribed') {
                return;
            }
            if (connected === 'session-open-failed') {
                // The socket was fine and the DB was not: dialing more URLs would not help.
                this.enqueueDiagnostic(
                    makeStreamConnectFailedEvent({
                        observedAt: this.deps.now(),
                        nodePublicKey: candidate.nodePublicKey,
                        reason: 'session_open_failed',
                        attemptedUrls,
                    }),
                );
                this.enterCooldown(entry, abort, previousFailures + 1);
                return;
            }
            if (connected === 'subscribe-failed') {
                sawSubscribeStage = true;
            }
        }
        if (abort.signal.aborted) {
            return;
        }

        this.enqueueDiagnostic(
            sawSubscribeStage
                ? makeStreamSubscribeFailedEvent({
                      observedAt: this.deps.now(),
                      nodePublicKey: candidate.nodePublicKey,
                      reason: 'all_endpoints_failed',
                      attemptedUrls,
                  })
                : makeStreamConnectFailedEvent({
                      observedAt: this.deps.now(),
                      nodePublicKey: candidate.nodePublicKey,
                      reason: 'all_endpoints_failed',
                      attemptedUrls,
                  }),
        );
        this.enterCooldown(entry, abort, previousFailures + 1);
    }

    private async connectOne(
        entry: CandidateEntry,
        url: string,
        abort: AbortController,
        previousFailures: number,
    ): Promise<'subscribed' | 'connect-failed' | 'subscribe-failed' | 'session-open-failed'> {
        const node = entry.candidate.nodePublicKey;
        // Message dispatch is gated on the DB session insert: frames between subscribe success and
        // insert success are ignored with a debug log only. A close or error landing in that same
        // window is remembered and replayed after activation, so a socket that dies while the open
        // is in flight cannot become a zombie active entry.
        let activated = false;
        let session: ActiveSession | undefined;
        const pending: { disconnect: { reason: NodeConnectionCloseReason; closeCode: number | null } | null } = {
            disconnect: null,
        };

        try {
            const stream = await this.deps.client.connect({
                url,
                signal: abort.signal,
                onSubscribed: () => {
                    this.deps.logger.debug({ module: 'streams', data: { node, url } }, 'stream subscribed');
                },
                onMessage: (json) => {
                    if (!activated || session === undefined) {
                        this.deps.logger.debug(
                            { module: 'streams', data: { node, url } },
                            'dropping stream message before session activation',
                        );
                        return;
                    }
                    this.dispatchMessage(node, json);
                },
                onClose: (event) => {
                    if (session !== undefined) {
                        this.handleDisconnect(node, session, 'close', event.code);
                        return;
                    }
                    pending.disconnect ??= { reason: 'close', closeCode: event.code };
                },
                onError: (error) => {
                    this.deps.logger.warn(
                        { module: 'streams', data: { node, url, error: String(error) } },
                        'stream socket error',
                    );
                    if (session !== undefined) {
                        this.handleDisconnect(node, session, 'error', null);
                        return;
                    }
                    pending.disconnect ??= { reason: 'error', closeCode: null };
                },
            });

            if (abort.signal.aborted || this.entries.get(node) !== entry) {
                // Stopped or dropped from the registry while subscribing: no session for this socket.
                stream.close();
                return 'connect-failed';
            }

            // DB session insert happens before the socket joins the active map, so a later
            // disconnect always has a persisted session to close.
            const opened = await this.deps.store.openConnectionSession({
                nodePublicKey: node,
                endpointUrl: url,
                openedAt: this.deps.now(),
            });
            if (Result.isError(opened)) {
                this.deps.logger.error(
                    { module: 'streams', err: opened.error, data: { node, url } },
                    'failed to open connection session, closing socket',
                );
                stream.close();
                return 'session-open-failed';
            }
            if (abort.signal.aborted) {
                // Stop or a registry drop raced the open: close the socket and the row it just
                // inserted, because only stop() runs the bulk shutdown write.
                stream.close();
                void this.closeSessionWithRetries(node, opened.value.sessionId, 'close', null);
                return 'connect-failed';
            }
            if (opened.value.supersededSessionId !== null) {
                // A stale open row can only be a lost close write. Superseding it keeps reconnection alive.
                this.deps.logger.warn(
                    { module: 'streams', data: { node, supersededSessionId: opened.value.supersededSessionId } },
                    'closed a stale open connection session as superseded',
                );
                this.enqueueDiagnostic(
                    makeStreamSessionSupersededEvent({ observedAt: this.deps.now(), nodePublicKey: node }),
                );
            }

            session = { sessionId: opened.value.sessionId, stream, endpointUrl: url };
            entry.state = { kind: 'active', session, connectedAtMs: this.deps.now().getTime(), previousFailures };
            entry.lastGoodUrl = url;
            activated = true;
            this.deps.health.setConnectedNodes(this.activeCount());
            this.enqueueDiagnostic(makeStreamSubscribedEvent({ observedAt: this.deps.now(), nodePublicKey: node }));
            if (pending.disconnect !== null) {
                // The socket died while the open was in flight: run the normal disconnect path now
                // so the interval closes and the candidate cools down instead of going dark.
                this.handleDisconnect(node, session, pending.disconnect.reason, pending.disconnect.closeCode);
            }
            return 'subscribed';
        } catch (error: unknown) {
            const message = error instanceof Error ? error.message : String(error);
            this.deps.logger.debug({ module: 'streams', data: { node, url, error: message } }, 'endpoint failed');
            return error instanceof StreamSubscribeError ? 'subscribe-failed' : 'connect-failed';
        }
    }

    /** The dispatch callback never throws: a throwing handler drops one message, not the socket. */
    private dispatchMessage(node: NodePublicKey, json: unknown): void {
        try {
            const arrivalTime = this.deps.now();
            const result = parseStreamMessage(json);
            switch (result.kind) {
                case 'message': {
                    // Ledger messages drive the agreed ledger index, so they run the quorum path where an
                    // uncorroborated far-future report writes no ledger fact and moves no cutoff.
                    if (result.message.type === 'ledger') {
                        this.dispatchLedgerMessage(node, result.message, arrivalTime);
                        return;
                    }
                    const facts = streamMessageToFacts({
                        message: result.message,
                        arrivalTime,
                        deduper: this.deps.deduper,
                        logger: this.deps.logger,
                        expectedNetworkId: this.deps.expectedNetworkId,
                        agreedLedgerIndex: this.deps.ledgerQuorum.agreedLedgerIndex(),
                        validationMaxLedgerLag: this.deps.validationMaxLedgerLag,
                        signingKeys: this.deps.signingKeys,
                        manifestBackfill: this.deps.manifestBackfill,
                        verifyValidation: this.deps.verifyValidation,
                    });
                    // Validation facts are the only family gated here: they land in the ledger-range
                    // partitioned table, where an index far outside the agreed ledger index would target a
                    // partition the observer must not create. Manifest, validator_status, and
                    // amendment_vote facts keep their own flag-ledger and identity logic and enqueue
                    // unconditionally.
                    let ingested = false;
                    for (const fact of facts) {
                        if (fact.table === 'validation') {
                            if (this.enqueueGatedValidation(node, fact, arrivalTime)) {
                                ingested = true;
                            }
                            continue;
                        }
                        // Accept-then-warm runs per fact, not deferred past the loop: a later fact in
                        // the same message throwing WriterQueueFullError must not skip the warm for a
                        // manifest fact the writer already accepted.
                        enqueueFactThenWarmCache(this.deps.writer, this.deps.signingKeys, fact);
                        if (fact.table !== 'collector_event') {
                            ingested = true;
                        }
                    }
                    // Freshness tracks ingested data, not raw arrivals: advance the per-stream
                    // heartbeat only when an ingested fact was actually enqueued, so a frame filtered
                    // by network id, dropped as stale, rejected, or dropped by the hot-window guard
                    // leaves it untouched and the observer_status heartbeat stays distinguishable from
                    // chain staleness.
                    if (ingested) {
                        this.deps.health.markMessage(streamNameOf(result.message.type), arrivalTime);
                    }
                    return;
                }
                case 'rejected': {
                    this.deps.logger.warn(
                        { module: 'streams', data: { node, reason: result.reason, streamType: result.streamType } },
                        'stream message rejected',
                    );
                    this.enqueueDiagnostic(
                        makeStreamMessageRejectedEvent({
                            observedAt: arrivalTime,
                            streamType: result.streamType ?? null,
                            reason: result.reason,
                        }),
                    );
                    return;
                }
                case 'ignored':
                    return;
            }
        } catch (error: unknown) {
            this.deps.logger.error(
                { module: 'streams', err: error, data: { node } },
                'stream message dispatch failed, message dropped',
            );
        }
    }

    /**
     * Ledger messages set the agreed ledger index, which is the k-th highest index the connected nodes
     * report (the quorum rule). A single untrusted node cannot move the cutoff: its far-future index is
     * stored but only becomes the agreed index once at least k connections corroborate it, and the ledger
     * fact is persisted only once its index is agreed. Rejection diagnostics from the converter always flow.
     */
    private dispatchLedgerMessage(
        node: NodePublicKey,
        message: Extract<XrplStreamMessage, { readonly type: 'ledger' }>,
        arrivalTime: Date,
    ): void {
        const parsed = parseLedgerIndex(message.raw.ledgerIndex);
        if (Result.isError(parsed)) {
            // Defensive backstop: the wire parser already rejects a non-integer index, so this reparse
            // only guards the agreed index against a fractional, negative, or unsafe value reaching it.
            this.rejectInvalidLedgerIndex(node, message.raw.ledgerIndex, arrivalTime);
            return;
        }
        const ledgerIndex: number = parsed.value;

        const facts = streamMessageToFacts({
            message,
            arrivalTime,
            deduper: this.deps.deduper,
            logger: this.deps.logger,
            expectedNetworkId: this.deps.expectedNetworkId,
            agreedLedgerIndex: this.deps.ledgerQuorum.agreedLedgerIndex(),
            validationMaxLedgerLag: this.deps.validationMaxLedgerLag,
            signingKeys: this.deps.signingKeys,
            manifestBackfill: this.deps.manifestBackfill,
        });

        // A ledger fact means the message passed network-id and hash validation. Only then does this
        // node's report count toward the quorum and recompute the agreed ledger index. The far-future
        // signal is checked before the report overwrites the node's prior entry; the agreed index read
        // here is still the pre-report value the warn line quotes. A network-id or hash rejection produces
        // only a diagnostic, which still flows unconditionally below.
        if (facts.some((fact) => fact.table === 'ledger')) {
            if (this.deps.ledgerQuorum.shouldWarnFarFuture(node, ledgerIndex)) {
                this.deps.logger.warn(
                    {
                        module: 'streams',
                        data: {
                            node,
                            index: ledgerIndex,
                            agreedLedgerIndex: this.deps.ledgerQuorum.agreedLedgerIndex(),
                        },
                    },
                    'stream ledger far past agreed ledger index from a single node',
                );
            }
            this.deps.ledgerQuorum.report(node, ledgerIndex);
        }

        // Every non-ledger fact (rejection diagnostics) is enqueued unconditionally. The ledger fact is
        // persisted only once its index is agreed, i.e. at or below the recomputed agreed index, so at
        // least k connections have reported this far. Freshness marks the ledger stream only when the fact was
        // actually enqueued.
        let ledgerFactEnqueued = false;
        for (const fact of facts) {
            if (fact.table === 'ledger') {
                if (this.deps.ledgerQuorum.admitLedgerFact(fact.payload.ledgerIndex)) {
                    this.deps.writer.enqueue(fact);
                    ledgerFactEnqueued = true;
                }
                continue;
            }
            this.deps.writer.enqueue(fact);
        }
        if (ledgerFactEnqueued) {
            this.deps.health.markMessage(streamNameOf(message.type), arrivalTime);
        }
    }

    private rejectInvalidLedgerIndex(node: NodePublicKey, rawLedgerIndex: number, arrivalTime: Date): void {
        this.deps.logger.warn(
            {
                module: 'streams',
                data: { node, streamType: 'ledgerClosed', reason: 'invalid_ledger_index', ledgerIndex: rawLedgerIndex },
            },
            'stream ledger rejected: invalid ledger index',
        );
        this.enqueueDiagnostic(
            makeStreamLedgerRejectedEvent({
                observedAt: arrivalTime,
                nodePublicKey: node,
                reason: 'invalid_ledger_index',
                ledgerIndex: null,
            }),
        );
    }

    /**
     * Close the interval, emit diagnostics, and cool down. A stable session cools down from base
     * so a brief drop recovers fast; a short-lived one escalates so a flapper keeps backing off.
     */
    private handleDisconnect(
        node: NodePublicKey,
        session: ActiveSession,
        reason: NodeConnectionCloseReason,
        closeCode: number | null,
    ): void {
        try {
            const entry = this.entries.get(node);
            if (entry === undefined || entry.state.kind !== 'active' || entry.state.session !== session) {
                return; // close and error can both fire for one socket. Handle the first only
            }

            session.stream.close();
            // The connection is torn down: drop its ledger report so a stale far-future value cannot
            // keep corroborating the agreed ledger index after the node stops reporting.
            this.deps.ledgerQuorum.evict(node);
            const nowMs = this.deps.now().getTime();
            if (this.running && this.deps.candidates.snapshot().some((c) => c.nodePublicKey === node)) {
                const stable = nowMs - entry.state.connectedAtMs >= STABLE_SESSION_MS;
                const consecutiveFailures = stable ? 1 : entry.state.previousFailures + 1;
                entry.state = {
                    kind: 'cooldown',
                    nextAttemptAt: nowMs + this.cooldownDelayMs(consecutiveFailures),
                    consecutiveFailures,
                };
                this.enqueueDiagnostic(
                    makeStreamReconnectScheduledEvent({
                        observedAt: this.deps.now(),
                        nodePublicKey: node,
                        retryCount: consecutiveFailures,
                    }),
                );
            } else {
                this.entries.delete(node);
            }
            this.deps.health.setConnectedNodes(this.activeCount());
            this.enqueueDiagnostic(
                makeStreamDisconnectedEvent({
                    observedAt: this.deps.now(),
                    nodePublicKey: node,
                    reason: closeCode === null ? reason : `close_code_${closeCode}`,
                }),
            );

            // Callbacks never await Postgres. The close write runs detached with bounded retries.
            // The node's next successful connection closes any stale open row left by a lost close.
            void this.closeSessionWithRetries(node, session.sessionId, reason, closeCode);
        } catch (error: unknown) {
            this.deps.logger.error(
                { module: 'streams', err: error, data: { node } },
                'stream disconnect handling failed',
            );
        }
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
                await sleep(SESSION_CLOSE_RETRY_DELAY_MS);
            }
        }
    }

    private enterCooldown(entry: CandidateEntry, abort: AbortController, consecutiveFailures: number): void {
        // Only mutate state this attempt still owns: a registry drop, a preferred-IP change, or
        // stop may have cleaned up, and a replacement attempt may already be connecting.
        if (entry.state.kind !== 'connecting' || entry.state.abort !== abort) {
            return;
        }
        entry.state = {
            kind: 'cooldown',
            nextAttemptAt: this.deps.now().getTime() + this.cooldownDelayMs(consecutiveFailures),
            consecutiveFailures,
        };
    }

    private cooldownDelayMs(consecutiveFailures: number): number {
        return Math.min(this.deps.attemptBackoffBaseMs * 2 ** (consecutiveFailures - 1), this.deps.attemptBackoffMaxMs);
    }

    /**
     * Enqueue one validation fact only when the ledger quorum admits its index into the hot window around
     * the agreed ledger index. A drop emits a stable diagnostic whose reason is the admission verdict and
     * never counts as ingested. Returns true only when the fact was enqueued. The gated fact already won
     * the first-arrival deduper inside the converter, so a burst of relayed copies of the same validation
     * collapses to one drop diagnostic rather than flooding the queue.
     */
    private enqueueGatedValidation(node: NodePublicKey, fact: FactForTable<'validation'>, arrivalTime: Date): boolean {
        const ledgerIndex = fact.payload.ledgerIndex;
        const verdict = this.deps.ledgerQuorum.admitValidation(ledgerIndex);
        if (verdict === 'admitted') {
            this.deps.writer.enqueue(fact);
            return true;
        }
        this.enqueueDiagnostic(
            makeStreamValidationRejectedEvent({
                observedAt: arrivalTime,
                nodePublicKey: node,
                reason: verdict,
                ledgerIndex,
            }),
        );
        return false;
    }

    // Collector events are sample facts, and the writer's sample contract is drop-oldest under
    // pressure, never throw. The helper is not a guard: it names the call site as diagnostic
    // emission so product-fact dispatch and telemetry stay visually distinct.
    private enqueueDiagnostic(fact: FactForTable<'collector_event'>): void {
        this.deps.writer.enqueue(fact);
    }
}

// Unref'd so a detached close retry never holds the process open past shutdown.
function sleep(ms: number): Promise<void> {
    return new Promise((resolve) => setTimeout(resolve, ms).unref());
}

function streamNameOf(type: 'validation' | 'ledger' | 'manifest'): StreamName {
    switch (type) {
        case 'validation':
            return 'validations';
        case 'ledger':
            return 'ledger';
        case 'manifest':
            return 'manifests';
    }
}
