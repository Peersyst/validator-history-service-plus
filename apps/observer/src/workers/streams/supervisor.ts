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
    type ConnectedXrplStream,
    type StreamEndpointCandidate,
    type StreamEndpointDefaults,
    type StreamIdentityFailureReason,
    type XrplStreamClient,
} from '@vhs-plus/xrpl';
import type { Component, ShutdownContext } from '../../runtime/lifecycle.ts';
import type { AgreedLedgerReporter, AgreedLedgerState } from '../../runtime/agreed-ledger.ts';
import type { Logger } from '../../runtime/logger.ts';
import {
    awaitOwnedWorkWithinShutdown,
    PRODUCER_SHUTDOWN_SETTLE_CAP_MS,
    settleOrAbort,
} from '../../runtime/shutdown.ts';
import { sleepOrAbort } from '../../runtime/sleep.ts';
import type { FactWriter } from '../../writer/writer.ts';
import { countByStateKind } from '../state-count.ts';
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
    | { readonly kind: 'identity-failed'; readonly reason: StreamIdentityFailureReason }
    | { readonly kind: 'subscribe-failed' };

interface SubscribedEndpoint {
    readonly url: string;
    readonly preferredIp: string;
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
const FAST_STREAM_PORTS = [51233, 6006, 6005] as const;
const FAST_STREAM_PORT_SET = new Set<number>(FAST_STREAM_PORTS);
const STREAM_PORT_PRIORITY_BY_PORT = new Map<number, number>(
    FAST_STREAM_PORTS.map((port, priority) => [port, priority]),
);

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
    private readonly entries = new Map<NodePublicKey, CandidateEntry>();
    private readonly removedCandidateRetries = new Map<NodePublicKey, RemovedCandidateRetryHistory>();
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
        this.removedCandidateRetries.clear();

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
        const snapshot = this.deps.candidates.snapshot();
        const presentKeys = new Set(snapshot.map((candidate) => candidate.nodePublicKey));
        const nowMs = this.deps.now().getTime();

        this.removeAbsentCandidates(presentKeys, nowMs);
        for (const candidate of snapshot) {
            this.reconcilePresentCandidate(candidate, nowMs);
        }

        const { connecting, started } = this.scheduleDueAttempts(nowMs);
        if (started === 0) {
            return;
        }
        this.deps.logger.debug(
            {
                module: 'streams',
                data: {
                    candidates: this.entries.size,
                    active: countByStateKind(this.entries.values(), 'active'),
                    connecting,
                    cooldown: countByStateKind(this.entries.values(), 'cooldown'),
                    started,
                },
            },
            'stream reconcile admitted candidates',
        );
    }

    private removeAbsentCandidates(presentKeys: ReadonlySet<NodePublicKey>, nowMs: number): void {
        // A candidate that left the registry stops pending attempts but retains bounded node-level
        // retry history. An already-open subscribed session stays open.
        for (const [key, entry] of this.entries) {
            if (presentKeys.has(key) || entry.state.kind === 'active') {
                continue;
            }
            if (entry.state.kind === 'connecting') {
                entry.state.abort.abort();
            }
            this.rememberRemovedCandidateRetry(key, entry, nowMs);
            this.entries.delete(key);
            this.deps.ledgerQuorum.evict(key);
        }
    }

    private reconcilePresentCandidate(candidate: StreamEndpointCandidate, nowMs: number): void {
        const entry = this.entries.get(candidate.nodePublicKey);
        if (entry === undefined) {
            this.addCandidate(candidate, nowMs);
            return;
        }
        if (entry.lastGoodUrl !== null && !this.isCurrentCandidateUrl(candidate, entry.lastGoodUrl)) {
            entry.lastGoodUrl = null;
        }
        if (entry.candidate.ip !== candidate.ip) {
            this.applyPreferredIpTransition(entry, candidate.ip, nowMs);
        }
        entry.candidate = candidate;
    }

    private addCandidate(candidate: StreamEndpointCandidate, nowMs: number): void {
        const retained = this.takeRemovedCandidateRetry(candidate.nodePublicKey);
        const attemptedPreferredIps = [...(retained?.attemptedPreferredIps ?? [])];
        const retryStillDue =
            retained !== undefined &&
            (retained.immediatePreferredIpBudgetExhausted || attemptedPreferredIps.includes(candidate.ip)) &&
            retained.nextAttemptAt > nowMs;
        this.entries.set(candidate.nodePublicKey, {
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
    }

    private applyPreferredIpTransition(entry: CandidateEntry, preferredIp: string, nowMs: number): void {
        // A newly observed preferred IP gets one immediate opportunity during the current node failure streak.
        // Rotating back to an already-attempted IP preserves cooldown, so crawl churn cannot reset escalation.
        entry.lastGoodUrl = null;
        if (entry.state.kind === 'connecting') {
            entry.state.abort.abort();
        }
        if (entry.state.kind !== 'active' && this.canAttemptPreferredIpImmediately(entry, preferredIp)) {
            entry.state = { kind: 'idle', previousFailures: this.previousFailures(entry.state) };
            return;
        }
        if (entry.state.kind !== 'connecting') {
            return;
        }
        const consecutiveFailures = Math.max(1, entry.state.previousFailures);
        entry.state = {
            kind: 'cooldown',
            nextAttemptAt: nowMs + this.cooldownDelayMs(consecutiveFailures),
            consecutiveFailures,
        };
    }

    private scheduleDueAttempts(nowMs: number): { readonly connecting: number; readonly started: number } {
        let connecting = countByStateKind(this.entries.values(), 'connecting');
        let started = 0;

        // Restore previously proven sessions before surveying new nodes. Unproven retries stay behind
        // the idle survey so failing early entries cannot starve later nodes in a large fleet.
        for (const priority of ['proven-cooldown', 'idle', 'unproven-cooldown'] as const) {
            for (const entry of this.entries.values()) {
                if (connecting >= this.deps.connectConcurrency) {
                    return { connecting, started };
                }
                const eligible =
                    priority === 'idle'
                        ? entry.state.kind === 'idle'
                        : entry.state.kind === 'cooldown' &&
                          entry.state.nextAttemptAt <= nowMs &&
                          (priority === 'proven-cooldown') === (entry.lastGoodUrl !== null);
                if (!eligible) {
                    continue;
                }
                this.startAttempt(entry);
                connecting += 1;
                started += 1;
            }
        }
        return { connecting, started };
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
            this.enterCooldown(entry, abort, previousFailures + 1);
        });
        this.attempts.add(attempt);
        void attempt.finally(() => {
            this.attempts.delete(attempt);
            // Refill the freed node slot immediately. Waiting for the periodic reconcile tick turns
            // a large candidate fleet into slow fixed-size waves even when failures settle quickly.
            this.reconcile();
        });
    }

    /** Try authenticated-transport URLs before plaintext, preserving last-good priority within each class. */
    private async runAttempt(entry: CandidateEntry, abort: AbortController, previousFailures: number): Promise<void> {
        const candidate = entry.candidate;
        const advertisedEndpoints =
            candidate.source === 'direct'
                ? (candidate.advertisedEndpoints ?? []).filter(({ scheme }) =>
                      this.deps.endpointDefaults.protocols.includes(scheme),
                  )
                : [];
        const advertisedUrls = prioritizeStreamUrls(advertisedStreamUrls(candidate.ip, advertisedEndpoints));
        const advertisedSet = new Set(advertisedUrls);
        const fallbackUrls = prioritizeStreamUrls(
            candidateStreamUrls(candidate.ip, this.deps.endpointDefaults).filter((url) => !advertisedSet.has(url)),
        );
        const secureAdvertisedUrls = advertisedUrls.filter((url) => new URL(url).protocol === 'wss:');
        const plaintextAdvertisedUrls = advertisedUrls.filter((url) => new URL(url).protocol === 'ws:');
        const secureFallbackUrls = fallbackUrls.filter((url) => new URL(url).protocol === 'wss:');
        const plaintextFallbackUrls = fallbackUrls.filter((url) => new URL(url).protocol === 'ws:');
        const secureFallbackAttemptUrls =
            previousFailures === 0 ? initialSurveyUrls(secureFallbackUrls) : secureFallbackUrls;
        const secureUrls = [...secureAdvertisedUrls, ...secureFallbackAttemptUrls];
        const plaintextUrls = [...plaintextAdvertisedUrls, ...plaintextFallbackUrls];
        const urlGroups =
            entry.lastGoodUrl === null
                ? [secureAdvertisedUrls, secureFallbackAttemptUrls, plaintextAdvertisedUrls, plaintextFallbackUrls]
                : entry.lastGoodUrl.startsWith('wss:')
                  ? [prioritizeLastGoodUrl(secureUrls, entry.lastGoodUrl), plaintextUrls]
                  : [secureUrls, prioritizeLastGoodUrl(plaintextUrls, entry.lastGoodUrl)];

        let attemptedUrls = 0;
        let sawSubscribeStage = false;
        let lastIdentityReason: StreamIdentityFailureReason | null = null;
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
     * fails identically forever. The ramp already recorded the transition into that state, and each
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
        readonly lastIdentityReason: StreamIdentityFailureReason | null;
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
        let lastIdentityReason: StreamIdentityFailureReason | null = null;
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
        const preferredIp = entry.candidate.ip;
        let session: ActiveSession | undefined;
        const pending: { disconnect: { reason: NodeConnectionCloseReason; closeCode: number | null } | null } = {
            disconnect: null,
        };
        try {
            const outcome = await this.deps.client.connect({
                url,
                expectedNodeKey: node,
                signal,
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
            if (outcome.kind !== 'connected') {
                this.deps.logger.debug(
                    { module: 'streams', data: { node, url, error: outcome.error.message } },
                    'endpoint failed',
                );
                if (outcome.kind === 'identity-failed') {
                    return { endpoint: null, failure: { kind: 'identity-failed', reason: outcome.reason } };
                }
                if (outcome.kind === 'subscribe-failed') {
                    return { endpoint: null, failure: { kind: 'subscribe-failed' } };
                }
                return { endpoint: null, failure: { kind: 'connect-failed' } };
            }
            const stream = outcome.stream;
            this.deps.logger.debug({ module: 'streams', data: { node, url } }, 'stream subscribed');
            if (signal.aborted || this.entries.get(node) !== entry) {
                stream.close();
                return { endpoint: null, failure: { kind: 'connect-failed' } };
            }
            return {
                endpoint: {
                    url,
                    preferredIp,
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
            return { endpoint: null, failure: { kind: 'connect-failed' } };
        }
    }

    private async activateEndpoint(
        entry: CandidateEntry,
        endpoint: SubscribedEndpoint,
        abort: AbortController,
        previousFailures: number,
    ): Promise<'active' | 'cancelled' | 'session-open-failed'> {
        const node = entry.candidate.nodePublicKey;
        const { preferredIp, stream, url } = endpoint;
        if (abort.signal.aborted || this.entries.get(node) !== entry) {
            stream.close();
            return 'cancelled';
        }
        const opened = await this.deps.store.openConnectionSession(
            { nodePublicKey: node, endpointUrl: url, openedAt: this.deps.now() },
            { signal: abort.signal },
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
        if (abort.signal.aborted || this.entries.get(node) !== entry) {
            // Aborted or replaced after the store's post-insert check. This
            // attempt is still tracked, so stop drains it before the bulk close: the tracked close covers
            // the row while running, and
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

        const session = {
            sessionId: opened.value.sessionId,
            stream,
            endpointUrl: url,
            preferredIp,
            // A subscribed node that never sends a single message goes stale from activation time.
            lastMessageAtMs: this.deps.now().getTime(),
        };
        endpoint.activate(session);
        entry.state = { kind: 'active', session, connectedAtMs: this.deps.now().getTime(), previousFailures };
        entry.lastGoodUrl = url;
        this.deps.health.setConnectedNodes(countByStateKind(this.entries.values(), 'active'));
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
            this.deps.logger.warn({ module: 'streams', data: { node, idleMs } }, 'stream session stale, tearing down');
            this.handleDisconnect(node, entry.state.session, 'stale', null);
        }
    }

    /**
     * Close the interval, emit diagnostics, and cool down. A stable session cools down from base
     * so a brief drop recovers fast. A short-lived one escalates so a flapper keeps backing off.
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
                if (this.canAttemptPreferredIpImmediately(entry, entry.candidate.ip)) {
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
            this.deps.health.setConnectedNodes(countByStateKind(this.entries.values(), 'active'));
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

    private canAttemptPreferredIpImmediately(entry: CandidateEntry, ip: string): boolean {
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
    const secureFast = urls.filter((url) => {
        const parsed = new URL(url);
        return parsed.protocol === 'wss:' && FAST_STREAM_PORT_SET.has(Number(parsed.port));
    });
    return secureFast.length > 0 ? secureFast : urls;
}

function prioritizeStreamUrls(urls: readonly string[]): readonly string[] {
    return urls
        .map((url, index) => ({ url, index }))
        .sort((a, b) => {
            const aUrl = new URL(a.url);
            const bUrl = new URL(b.url);
            const aProtocol = aUrl.protocol === 'wss:' ? 0 : 1;
            const bProtocol = bUrl.protocol === 'wss:' ? 0 : 1;
            if (aProtocol !== bProtocol) return aProtocol - bProtocol;
            const aPort = STREAM_PORT_PRIORITY_BY_PORT.get(Number(aUrl.port)) ?? FAST_STREAM_PORTS.length;
            const bPort = STREAM_PORT_PRIORITY_BY_PORT.get(Number(bUrl.port)) ?? FAST_STREAM_PORTS.length;
            return aPort - bPort || a.index - b.index;
        })
        .map(({ url }) => url);
}

function prioritizeLastGoodUrl(urls: readonly string[], lastGoodUrl: string): readonly string[] {
    return urls.includes(lastGoodUrl) ? [lastGoodUrl, ...urls.filter((url) => url !== lastGoodUrl)] : urls;
}
