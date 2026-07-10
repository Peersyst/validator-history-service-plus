import {
    Result,
    type NodeConnectionCloseReason,
    type NodeConnectionSessionId,
    type NodePublicKey,
} from '@vhs-plus/domain';
import {
    makeStreamConnectFailedEvent,
    makeStreamDisconnectedEvent,
    makeStreamReconnectScheduledEvent,
    makeStreamSessionSupersededEvent,
    makeStreamSubscribedEvent,
    makeStreamSubscribeFailedEvent,
    type FactForTable,
} from '@vhs-plus/facts';
import {
    candidateStreamUrls,
    StreamSubscribeError,
    type ConnectedXrplStream,
    type StreamEndpointCandidate,
    type StreamEndpointDefaults,
    type XrplStreamClient,
} from '@vhs-plus/xrpl';
import type { Component } from '../../runtime/lifecycle.ts';
import type { AgreedLedgerReporter, AgreedLedgerState } from '../../runtime/agreed-ledger.ts';
import type { Logger } from '../../runtime/logger.ts';
import type { FactWriter } from '../../writer/writer.ts';
import type { StreamCandidateRegistry } from './registry.ts';
import type { MessageDispatch } from './dispatch.ts';
import type { StreamHealth } from './health.ts';
import type { StreamStore } from './store.ts';
import type { LedgerQuorum } from './ledger-quorum.ts';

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
    readonly attemptBackoffBaseMs: number;
    readonly attemptBackoffMaxMs: number;
    readonly reconcileIntervalMs: number;
    readonly connectConcurrency: number;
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

type EndpointFailure = 'connect-failed' | 'subscribe-failed';

interface SubscribedEndpoint {
    readonly url: string;
    readonly stream: ConnectedXrplStream;
    activate(session: ActiveSession): void;
    readonly pendingDisconnect: { reason: NodeConnectionCloseReason; closeCode: number | null } | null;
}

interface EndpointAttemptResult {
    readonly endpoint: SubscribedEndpoint | null;
    readonly failure: EndpointFailure | null;
}

// A pair avoids serial timeout multiplication without the legacy collector's unbounded socket storm.
// The node-level concurrency limit still bounds aggregate fanout, and the loser is cancelled as soon
// as one endpoint subscribes.
const ENDPOINT_RACE_WIDTH = 2;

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
    private readonly messageDispatch: MessageDispatch;
    private readonly entries = new Map<NodePublicKey, CandidateEntry>();
    private readonly attempts = new Set<Promise<void>>();
    private timer?: NodeJS.Timeout | undefined;
    private running = false;

    constructor(deps: StreamSupervisorDeps) {
        this.deps = deps;
        this.messageDispatch = deps.messageDispatch;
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
        this.deps.agreedLedger.clearAgreedLedger();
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
        let connecting = this.countByStateKind('connecting');
        let started = 0;
        // Survey every never-attempted candidate before retries. A single insertion-ordered scan lets
        // early cooldown entries repeatedly reclaim slots and starve later nodes in a large fleet.
        for (const stateKind of ['idle', 'cooldown'] as const) {
            for (const entry of this.entries.values()) {
                if (connecting >= this.deps.connectConcurrency) break;
                if (stateKind === 'idle') {
                    if (entry.state.kind !== 'idle') continue;
                } else if (entry.state.kind !== 'cooldown' || entry.state.nextAttemptAt > nowMs) {
                    continue;
                }
                this.startAttempt(entry);
                connecting++;
                started++;
            }
            if (connecting >= this.deps.connectConcurrency) break;
        }
        if (started > 0) {
            this.deps.logger.debug(
                {
                    module: 'streams',
                    data: {
                        candidates: this.entries.size,
                        active: this.countByStateKind('active'),
                        connecting,
                        cooldown: this.countByStateKind('cooldown'),
                        started,
                    },
                },
                'stream reconcile admitted candidates',
            );
        }
    }

    private countByStateKind(kind: CandidateState['kind']): number {
        let count = 0;
        for (const entry of this.entries.values()) {
            if (entry.state.kind === kind) {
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
        void attempt.finally(() => {
            this.attempts.delete(attempt);
            // Refill the freed node slot immediately. Waiting for the periodic reconcile tick turns
            // a large candidate fleet into slow fixed-size waves even when failures settle quickly.
            this.reconcile();
        });
    }

    /** Try the last good endpoint first, then race the configured fanout in bounded pairs. */
    private async runAttempt(entry: CandidateEntry, abort: AbortController, previousFailures: number): Promise<void> {
        const candidate = entry.candidate;
        const prioritized = prioritizeStreamUrls(
            candidateStreamUrls(candidate.ip, this.deps.endpointDefaults),
            entry.lastGoodUrl,
        );
        // Survey the proven public WS endpoints across the whole fleet before spending timeout budgets
        // on a complete per-node fanout. A failed node keeps the full ws/wss fallback on its retry.
        const urls = previousFailures === 0 && entry.lastGoodUrl === null ? initialSurveyUrls(prioritized) : prioritized;

        let attemptedUrls = 0;
        let sawSubscribeStage = false;
        for (let offset = 0; offset < urls.length; offset += ENDPOINT_RACE_WIDTH) {
            if (abort.signal.aborted) return;
            const batch = urls.slice(offset, offset + ENDPOINT_RACE_WIDTH);
            attemptedUrls += batch.length;
            const raced = await this.raceEndpointBatch(entry, batch, abort);
            sawSubscribeStage ||= raced.sawSubscribeStage;
            if (raced.endpoint === null) continue;

            const activation = await this.activateEndpoint(entry, raced.endpoint, abort, previousFailures);
            if (activation === 'active' || activation === 'cancelled') return;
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
        if (abort.signal.aborted) return;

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

    private async raceEndpointBatch(
        entry: CandidateEntry,
        urls: readonly string[],
        parentAbort: AbortController,
    ): Promise<{ readonly endpoint: SubscribedEndpoint | null; readonly sawSubscribeStage: boolean }> {
        const controllers = urls.map(() => new AbortController());
        const abortChildren = () => controllers.forEach((controller) => controller.abort());
        parentAbort.signal.addEventListener('abort', abortChildren, { once: true });
        const pending = new Map(
            urls.map((url, index) => [
                index,
                this.connectEndpoint(entry, url, controllers[index]!.signal).then((result) => ({ index, result })),
            ]),
        );
        let winner: SubscribedEndpoint | null = null;
        let sawSubscribeStage = false;
        try {
            while (pending.size > 0) {
                const settled = await Promise.race(pending.values());
                pending.delete(settled.index);
                if (settled.result.endpoint !== null) {
                    winner = settled.result.endpoint;
                    controllers.forEach((controller, index) => {
                        if (index !== settled.index) controller.abort();
                    });
                    break;
                }
                sawSubscribeStage ||= settled.result.failure === 'subscribe-failed';
            }
            const losers = await Promise.all(pending.values());
            for (const loser of losers) {
                if (loser.result.endpoint !== null) loser.result.endpoint.stream.close();
                sawSubscribeStage ||= loser.result.failure === 'subscribe-failed';
            }
            return { endpoint: winner, sawSubscribeStage };
        } finally {
            parentAbort.signal.removeEventListener('abort', abortChildren);
        }
    }

    private async connectEndpoint(
        entry: CandidateEntry,
        url: string,
        signal: AbortSignal,
    ): Promise<EndpointAttemptResult> {
        const node = entry.candidate.nodePublicKey;
        let session: ActiveSession | undefined;
        const pending: { disconnect: { reason: NodeConnectionCloseReason; closeCode: number | null } | null } = {
            disconnect: null,
        };
        try {
            const stream = await this.deps.client.connect({
                url,
                signal,
                onSubscribed: () => {
                    this.deps.logger.debug({ module: 'streams', data: { node, url } }, 'stream subscribed');
                },
                onMessage: (json) => {
                    if (session === undefined) {
                        this.deps.logger.debug(
                            { module: 'streams', data: { node, url } },
                            'dropping stream message before session activation',
                        );
                        return;
                    }
                    this.messageDispatch.dispatch(node, json, this.deps.now());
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
            if (signal.aborted || this.entries.get(node) !== entry) {
                stream.close();
                return { endpoint: null, failure: 'connect-failed' };
            }
            return {
                endpoint: {
                    url,
                    stream,
                    activate(activeSession) {
                        session = activeSession;
                    },
                    get pendingDisconnect() {
                        return pending.disconnect;
                    },
                },
                failure: null,
            };
        } catch (error: unknown) {
            const message = error instanceof Error ? error.message : String(error);
            this.deps.logger.debug({ module: 'streams', data: { node, url, error: message } }, 'endpoint failed');
            return {
                endpoint: null,
                failure: error instanceof StreamSubscribeError ? 'subscribe-failed' : 'connect-failed',
            };
        }
    }

    private async activateEndpoint(
        entry: CandidateEntry,
        endpoint: SubscribedEndpoint,
        abort: AbortController,
        previousFailures: number,
    ): Promise<'active' | 'cancelled' | 'session-open-failed'> {
        const node = entry.candidate.nodePublicKey;
        const { stream, url } = endpoint;
        if (abort.signal.aborted || this.entries.get(node) !== entry) {
            stream.close();
            return 'cancelled';
        }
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
        if (abort.signal.aborted || this.entries.get(node) !== entry) {
            stream.close();
            void this.closeSessionWithRetries(node, opened.value.sessionId, 'close', null);
            return 'cancelled';
        }
        if (opened.value.supersededSessionId !== null) {
            this.deps.logger.warn(
                { module: 'streams', data: { node, supersededSessionId: opened.value.supersededSessionId } },
                'closed a stale open connection session as superseded',
            );
            this.enqueueDiagnostic(makeStreamSessionSupersededEvent({ observedAt: this.deps.now(), nodePublicKey: node }));
        }

        const session = { sessionId: opened.value.sessionId, stream, endpointUrl: url };
        endpoint.activate(session);
        entry.state = { kind: 'active', session, connectedAtMs: this.deps.now().getTime(), previousFailures };
        entry.lastGoodUrl = url;
        this.deps.health.setConnectedNodes(this.countByStateKind('active'));
        this.enqueueDiagnostic(makeStreamSubscribedEvent({ observedAt: this.deps.now(), nodePublicKey: node }));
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
            this.deps.health.setConnectedNodes(this.countByStateKind('active'));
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

    // Collector events are sample facts, and the writer's sample contract is drop-oldest under
    // pressure, never throw. The helper is not a guard: it names the call site as diagnostic
    // emission so product-fact dispatch and telemetry stay visually distinct.
    private enqueueDiagnostic(fact: FactForTable<'collector_event'>): void {
        this.deps.writer.enqueue(fact);
    }
}

function initialSurveyUrls(urls: readonly string[]): readonly string[] {
    const fastPorts = new Set([51233, 6006, 6005]);
    const fast = urls.filter((url) => {
        const parsed = new URL(url);
        return parsed.protocol === 'ws:' && fastPorts.has(Number(parsed.port));
    });
    return fast.length > 0 ? fast : urls;
}

function prioritizeStreamUrls(urls: readonly string[], lastGoodUrl: string | null): readonly string[] {
    const priorityByPort = new Map([
        [51233, 0],
        [6006, 1],
        [6005, 2],
    ]);
    return urls
        .map((url, index) => ({ url, index }))
        .sort((a, b) => {
            if (a.url === lastGoodUrl) return -1;
            if (b.url === lastGoodUrl) return 1;
            const aUrl = new URL(a.url);
            const bUrl = new URL(b.url);
            const aProtocol = aUrl.protocol === 'ws:' ? 0 : 1;
            const bProtocol = bUrl.protocol === 'ws:' ? 0 : 1;
            if (aProtocol !== bProtocol) return aProtocol - bProtocol;
            const aPort = priorityByPort.get(Number(aUrl.port)) ?? 3;
            const bPort = priorityByPort.get(Number(bUrl.port)) ?? 3;
            return aPort - bPort || a.index - b.index;
        })
        .map(({ url }) => url);
}

// Unref'd so a detached close retry never holds the process open past shutdown.
function sleep(ms: number): Promise<void> {
    return new Promise((resolve) => setTimeout(resolve, ms).unref());
}
