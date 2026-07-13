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
    advertisedStreamUrls,
    candidateStreamUrls,
    StreamIdentityError,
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
    readonly preferredIp: string;
    // Mutable liveness timestamp: bumped by every stream message, read by the stale sweep.
    lastMessageAtMs: number;
}

type CandidateState =
    | { readonly kind: 'idle'; readonly previousFailures: number }
    | { readonly kind: 'connecting'; readonly abort: AbortController; readonly previousFailures: number }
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
    readonly attemptedPreferredIps: string[];
    immediatePreferredIpBudgetExhausted: boolean;
}

interface RemovedCandidateRetryHistory {
    readonly attemptedPreferredIps: readonly string[];
    readonly consecutiveFailures: number;
    readonly immediatePreferredIpBudgetExhausted: boolean;
    readonly nextAttemptAt: number;
}

type EndpointFailure =
    | { readonly kind: 'connect-failed' }
    | { readonly kind: 'identity-failed'; readonly reason: StreamIdentityError['reason'] }
    | { readonly kind: 'subscribe-failed' };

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
// Every session subscribes to the ledger stream, which ticks about every 4 seconds on mainnet, so
// 30 seconds of total silence means the TCP flow died without a close frame (NAT reset, network
// blip). Without this teardown the session stays a zombie forever: no close or error event ever
// fires and the active slot never reconnects. Swept on its own timer so detection latency does not
// depend on the much slower reconcile cadence.
const STALE_SESSION_TIMEOUT_MS = 30_000;
const STALE_SWEEP_INTERVAL_MS = 10_000;
// Bound endpoint churn per present node and recently removed node history independently. Exhausting
// the per-failure-streak IP budget is one-way until a stable session resets it.
const ATTEMPTED_PREFERRED_IP_CAPACITY = 8;
const REMOVED_CANDIDATE_RETRY_CAPACITY = 1024;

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
    private readonly removedCandidateRetries = new Map<NodePublicKey, RemovedCandidateRetryHistory>();
    private readonly attempts = new Set<Promise<void>>();
    private timer?: NodeJS.Timeout | undefined;
    private staleTimer?: NodeJS.Timeout | undefined;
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
        this.staleTimer = setInterval(() => this.sweepStaleSessions(), STALE_SWEEP_INTERVAL_MS);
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
        if (this.staleTimer) {
            clearInterval(this.staleTimer);
            this.staleTimer = undefined;
        }

        for (const entry of this.entries.values()) {
            if (entry.state.kind === 'connecting') {
                entry.state.abort.abort();
            }
            if (entry.state.kind === 'active') {
                entry.state.session.stream.close();
            }
            entry.state = { kind: 'idle', previousFailures: 0 };
        }
        this.deps.ledgerQuorum.clear();
        this.deps.agreedLedger.clearAgreedLedger();
        this.deps.health.setConnectedNodes(0);
        await Promise.all([...this.attempts]);
        this.removedCandidateRetries.clear();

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
        const nowMs = this.deps.now().getTime();

        // A candidate that left the registry stops pending attempts but retains bounded node-level
        // retry history. An already-open subscribed session stays open.
        for (const [key, entry] of this.entries) {
            if (byKey.has(key) || entry.state.kind === 'active') {
                continue;
            }
            if (entry.state.kind === 'connecting') {
                entry.state.abort.abort();
            }
            this.rememberRemovedCandidateRetry(key, entry, nowMs);
            this.entries.delete(key);
            this.deps.ledgerQuorum.evict(key);
        }

        for (const candidate of snapshot) {
            const key = candidate.nodePublicKey;
            const entry = this.entries.get(key);
            if (entry === undefined) {
                const retained = this.takeRemovedCandidateRetry(key);
                const attemptedPreferredIps = [...(retained?.attemptedPreferredIps ?? [])];
                const retryStillDue =
                    retained !== undefined &&
                    (retained.immediatePreferredIpBudgetExhausted || attemptedPreferredIps.includes(candidate.ip)) &&
                    retained.nextAttemptAt > nowMs;
                this.entries.set(key, {
                    candidate,
                    state: retryStillDue
                        ? {
                              kind: 'cooldown',
                              nextAttemptAt: retained.nextAttemptAt,
                              consecutiveFailures: retained.consecutiveFailures,
                          }
                        : { kind: 'idle', previousFailures: retained?.consecutiveFailures ?? 0 },
                    lastGoodUrl: null,
                    attemptedPreferredIps,
                    immediatePreferredIpBudgetExhausted: retained?.immediatePreferredIpBudgetExhausted ?? false,
                });
                continue;
            }
            if (entry.lastGoodUrl !== null && !this.isCurrentCandidateUrl(candidate, entry.lastGoodUrl)) {
                entry.lastGoodUrl = null;
            }
            if (entry.candidate.ip !== candidate.ip) {
                // A newly observed preferred IP gets one immediate opportunity during the current
                // node failure streak. Rotating back to an already-attempted IP preserves cooldown,
                // so crawl churn cannot reset canonical node-level escalation.
                entry.lastGoodUrl = null;
                if (entry.state.kind === 'connecting') {
                    entry.state.abort.abort();
                }
                if (entry.state.kind !== 'active' && this.claimImmediatePreferredIp(entry, candidate.ip)) {
                    entry.state = { kind: 'idle', previousFailures: this.previousFailures(entry.state) };
                } else if (entry.state.kind === 'connecting') {
                    const consecutiveFailures = Math.max(1, entry.state.previousFailures);
                    entry.state = {
                        kind: 'cooldown',
                        nextAttemptAt: nowMs + this.cooldownDelayMs(consecutiveFailures),
                        consecutiveFailures,
                    };
                }
            }
            entry.candidate = candidate;
        }

        let connecting = this.countByStateKind('connecting');
        let started = 0;
        // Restore previously proven sessions before surveying new nodes. Unproven retries stay behind
        // the idle survey so failing early entries cannot starve later nodes in a large fleet.
        for (const priority of ['proven-cooldown', 'idle', 'unproven-cooldown'] as const) {
            for (const entry of this.entries.values()) {
                if (connecting >= this.deps.connectConcurrency) break;
                const eligible =
                    priority === 'idle'
                        ? entry.state.kind === 'idle'
                        : entry.state.kind === 'cooldown' &&
                          entry.state.nextAttemptAt <= nowMs &&
                          (priority === 'proven-cooldown') === (entry.lastGoodUrl !== null);
                if (!eligible) continue;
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

    private isCurrentCandidateUrl(candidate: StreamEndpointCandidate, url: string): boolean {
        const advertisedEndpoints = candidate.source === 'direct' ? (candidate.advertisedEndpoints ?? []) : [];
        return candidateStreamUrls(candidate.ip, this.deps.endpointDefaults, advertisedEndpoints).includes(url);
    }

    private startAttempt(entry: CandidateEntry): void {
        const previousFailures = this.previousFailures(entry.state);
        this.rememberAttemptedPreferredIp(entry, entry.candidate.ip);
        const abort = new AbortController();
        entry.state = { kind: 'connecting', abort, previousFailures };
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

    /** Try a verified last-good URL first, otherwise finish direct advertisements before fallbacks. */
    private async runAttempt(entry: CandidateEntry, abort: AbortController, previousFailures: number): Promise<void> {
        const candidate = entry.candidate;
        const advertisedUrls =
            candidate.source === 'direct'
                ? advertisedStreamUrls(candidate.ip, candidate.advertisedEndpoints ?? [])
                : [];
        const advertisedSet = new Set(advertisedUrls);
        const fallbackUrls = prioritizeFallbackStreamUrls(
            candidateStreamUrls(candidate.ip, this.deps.endpointDefaults).filter((url) => !advertisedSet.has(url)),
        );
        const fallbackAttemptUrls = previousFailures === 0 ? initialSurveyUrls(fallbackUrls) : fallbackUrls;
        const urlGroups =
            entry.lastGoodUrl === null
                ? [advertisedUrls, fallbackAttemptUrls]
                : [prioritizeLastGoodUrl([...advertisedUrls, ...fallbackUrls], entry.lastGoodUrl)];

        let attemptedUrls = 0;
        let sawSubscribeStage = false;
        let lastIdentityReason: StreamIdentityError['reason'] | null = null;
        for (const urls of urlGroups) {
            for (let offset = 0; offset < urls.length; offset += ENDPOINT_RACE_WIDTH) {
                if (abort.signal.aborted) return;
                const batch = urls.slice(offset, offset + ENDPOINT_RACE_WIDTH);
                attemptedUrls += batch.length;
                const raced = await this.raceEndpointBatch(entry, batch, abort);
                sawSubscribeStage ||= raced.sawSubscribeStage;
                lastIdentityReason = raced.lastIdentityReason ?? lastIdentityReason;
                if (raced.endpoint === null) continue;

                const activation = await this.activateEndpoint(entry, raced.endpoint, abort, previousFailures);
                if (activation === 'active' || activation === 'cancelled') return;
                if (this.shouldRecordAttemptFailure(previousFailures + 1)) {
                    this.enqueueDiagnostic(
                        makeStreamConnectFailedEvent({
                            observedAt: this.deps.now(),
                            nodePublicKey: candidate.nodePublicKey,
                            reason: 'session_open_failed',
                            attemptedUrls,
                        }),
                    );
                }
                this.enterCooldown(entry, abort, previousFailures + 1);
                return;
            }
        }
        if (abort.signal.aborted) return;

        if (this.shouldRecordAttemptFailure(previousFailures + 1)) {
            this.enqueueDiagnostic(
                lastIdentityReason !== null
                    ? makeStreamConnectFailedEvent({
                          observedAt: this.deps.now(),
                          nodePublicKey: candidate.nodePublicKey,
                          reason: lastIdentityReason,
                          attemptedUrls,
                      })
                    : sawSubscribeStage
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
        }
        this.enterCooldown(entry, abort, previousFailures + 1);
    }

    /**
     * Record attempt failures only while the cooldown is still ramping toward its cap. Most crawl
     * candidates expose no public WebSocket endpoint, so a candidate parked at the capped cooldown
     * fails identically forever; the ramp already recorded the transition into that state, and each
     * further row would restate it. A success resets the streak, so any later regression starts a
     * fresh ramp and is recorded again. Retries themselves continue at the cap regardless.
     */
    private shouldRecordAttemptFailure(consecutiveFailures: number): boolean {
        return this.cooldownDelayMs(consecutiveFailures) < this.deps.attemptBackoffMaxMs;
    }

    private async raceEndpointBatch(
        entry: CandidateEntry,
        urls: readonly string[],
        parentAbort: AbortController,
    ): Promise<{
        readonly endpoint: SubscribedEndpoint | null;
        readonly sawSubscribeStage: boolean;
        readonly lastIdentityReason: StreamIdentityError['reason'] | null;
    }> {
        const controllers = urls.map(() => new AbortController());
        const abortChildren = () => controllers.forEach((controller) => controller.abort());
        parentAbort.signal.addEventListener('abort', abortChildren, { once: true });
        const pending = new Map(
            urls.map((url, index) => {
                const controller = controllers[index];
                if (controller === undefined) {
                    throw new Error('endpoint controller missing for candidate URL');
                }
                return [
                    index,
                    this.connectEndpoint(entry, url, controller.signal).then((result) => ({ index, result })),
                ] as const;
            }),
        );
        let winner: SubscribedEndpoint | null = null;
        let sawSubscribeStage = false;
        let lastIdentityReason: StreamIdentityError['reason'] | null = null;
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
                if (settled.result.failure?.kind === 'subscribe-failed') {
                    sawSubscribeStage = true;
                }
                if (settled.result.failure?.kind === 'identity-failed') {
                    lastIdentityReason = settled.result.failure.reason;
                }
            }
            const losers = await Promise.all(pending.values());
            for (const loser of losers) {
                if (loser.result.endpoint !== null) loser.result.endpoint.stream.close();
                if (loser.result.failure?.kind === 'subscribe-failed') {
                    sawSubscribeStage = true;
                }
                if (loser.result.failure?.kind === 'identity-failed') {
                    lastIdentityReason = loser.result.failure.reason;
                }
            }
            return { endpoint: winner, sawSubscribeStage, lastIdentityReason };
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
                expectedNodeKey: node,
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
                    session.lastMessageAtMs = this.deps.now().getTime();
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
                return { endpoint: null, failure: { kind: 'connect-failed' } };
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
                failure:
                    error instanceof StreamIdentityError
                        ? { kind: 'identity-failed', reason: error.reason }
                        : error instanceof StreamSubscribeError
                          ? { kind: 'subscribe-failed' }
                          : { kind: 'connect-failed' },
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
            this.enqueueDiagnostic(
                makeStreamSessionSupersededEvent({ observedAt: this.deps.now(), nodePublicKey: node }),
            );
        }

        const session = {
            sessionId: opened.value.sessionId,
            stream,
            endpointUrl: url,
            preferredIp: entry.candidate.ip,
            // A subscribed node that never sends a single message goes stale from activation time.
            lastMessageAtMs: this.deps.now().getTime(),
        };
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
     * Tear down active sessions whose flow went silent past the liveness window. Reuses the
     * disconnect path, so the zombie socket is closed, the session row records `stale`, and the
     * node cools down from base (a zombie almost always outlived STABLE_SESSION_MS) and reconnects.
     */
    private sweepStaleSessions(): void {
        if (!this.running) {
            return;
        }
        const nowMs = this.deps.now().getTime();
        for (const [node, entry] of this.entries) {
            if (entry.state.kind !== 'active') {
                continue;
            }
            const idleMs = nowMs - entry.state.session.lastMessageAtMs;
            if (idleMs < STALE_SESSION_TIMEOUT_MS) {
                continue;
            }
            this.deps.logger.warn(
                { module: 'streams', data: { node, idleMs } },
                'stream session stale, tearing down',
            );
            this.handleDisconnect(node, entry.state.session, 'stale', null);
        }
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
            const stable = nowMs - entry.state.connectedAtMs >= STABLE_SESSION_MS;
            const consecutiveFailures = stable ? 1 : entry.state.previousFailures + 1;
            if (stable) {
                entry.attemptedPreferredIps.splice(0);
                entry.immediatePreferredIpBudgetExhausted = false;
                this.rememberAttemptedPreferredIp(entry, session.preferredIp);
            }
            const cooldown = {
                kind: 'cooldown' as const,
                nextAttemptAt: nowMs + this.cooldownDelayMs(consecutiveFailures),
                consecutiveFailures,
            };
            if (this.running && this.deps.candidates.snapshot().some((c) => c.nodePublicKey === node)) {
                if (this.claimImmediatePreferredIp(entry, entry.candidate.ip)) {
                    entry.state = { kind: 'idle', previousFailures: consecutiveFailures };
                } else {
                    entry.state = cooldown;
                }
                this.enqueueDiagnostic(
                    makeStreamReconnectScheduledEvent({
                        observedAt: this.deps.now(),
                        nodePublicKey: node,
                        retryCount: consecutiveFailures,
                    }),
                );
            } else {
                entry.state = cooldown;
                this.rememberRemovedCandidateRetry(node, entry, nowMs);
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

    private previousFailures(state: CandidateState): number {
        switch (state.kind) {
            case 'idle':
            case 'connecting':
            case 'active':
                return state.previousFailures;
            case 'cooldown':
                return state.consecutiveFailures;
        }
    }

    private rememberAttemptedPreferredIp(entry: CandidateEntry, ip: string): void {
        if (entry.attemptedPreferredIps.includes(ip)) {
            return;
        }
        if (entry.attemptedPreferredIps.length >= ATTEMPTED_PREFERRED_IP_CAPACITY) {
            entry.immediatePreferredIpBudgetExhausted = true;
            return;
        }
        entry.attemptedPreferredIps.push(ip);
        if (entry.attemptedPreferredIps.length === ATTEMPTED_PREFERRED_IP_CAPACITY) {
            entry.immediatePreferredIpBudgetExhausted = true;
        }
    }

    private claimImmediatePreferredIp(entry: CandidateEntry, ip: string): boolean {
        if (entry.immediatePreferredIpBudgetExhausted || entry.attemptedPreferredIps.includes(ip)) {
            return false;
        }
        if (entry.attemptedPreferredIps.length >= ATTEMPTED_PREFERRED_IP_CAPACITY) {
            entry.immediatePreferredIpBudgetExhausted = true;
            return false;
        }
        return true;
    }

    private rememberRemovedCandidateRetry(node: NodePublicKey, entry: CandidateEntry, nowMs: number): void {
        const consecutiveFailures = this.previousFailures(entry.state);
        if (consecutiveFailures === 0) {
            return;
        }
        const nextAttemptAt =
            entry.state.kind === 'cooldown'
                ? entry.state.nextAttemptAt
                : nowMs + this.cooldownDelayMs(consecutiveFailures);
        this.removedCandidateRetries.delete(node);
        this.removedCandidateRetries.set(node, {
            attemptedPreferredIps: [...entry.attemptedPreferredIps],
            consecutiveFailures,
            immediatePreferredIpBudgetExhausted: entry.immediatePreferredIpBudgetExhausted,
            nextAttemptAt,
        });
        if (this.removedCandidateRetries.size > REMOVED_CANDIDATE_RETRY_CAPACITY) {
            const oldest = this.removedCandidateRetries.keys().next();
            if (!oldest.done) {
                this.removedCandidateRetries.delete(oldest.value);
            }
        }
    }

    private takeRemovedCandidateRetry(node: NodePublicKey): RemovedCandidateRetryHistory | undefined {
        const retained = this.removedCandidateRetries.get(node);
        this.removedCandidateRetries.delete(node);
        return retained;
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

function prioritizeFallbackStreamUrls(urls: readonly string[]): readonly string[] {
    const priorityByPort = new Map([
        [51233, 0],
        [6006, 1],
        [6005, 2],
    ]);
    return urls
        .map((url, index) => ({ url, index }))
        .sort((a, b) => {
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

function prioritizeLastGoodUrl(urls: readonly string[], lastGoodUrl: string): readonly string[] {
    return urls.includes(lastGoodUrl) ? [lastGoodUrl, ...urls.filter((url) => url !== lastGoodUrl)] : urls;
}

// Unref'd so a detached close retry never holds the process open past shutdown.
function sleep(ms: number): Promise<void> {
    return new Promise((resolve) => setTimeout(resolve, ms).unref());
}
