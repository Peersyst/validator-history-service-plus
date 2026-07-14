import { Result, nodePublicKeyToString, type NodePublicKey } from '@vhs-plus/domain';
import { makeProbeRejectedEvent, ProbeRejectedReason, type FactForTable } from '@vhs-plus/facts';
import type { ConnectedPeerProbe, XrplPeerProbeClient, XrplPeerProbeConnectOutcome } from '@vhs-plus/xrpl';
import { safeErrorTag } from '../../runtime/error-tag.ts';
import type { Component, ShutdownContext } from '../../runtime/lifecycle.ts';
import type { Logger } from '../../runtime/logger.ts';
import { awaitOwnedWorkWithinShutdown, PRODUCER_SHUTDOWN_SETTLE_CAP_MS } from '../../runtime/shutdown.ts';
import type { FactWriter } from '../../writer/writer.ts';
import { buildProbeObservation, enqueueProbe } from './facts.ts';
import { PROBE_PING_JITTER_FRACTION } from './policy.ts';
import type { ProbeStore } from './store.ts';

export interface ProbeSupervisorDeps {
    readonly client: XrplPeerProbeClient;
    readonly store: ProbeStore;
    readonly writer: FactWriter;
    readonly logger: Logger;
    readonly now: () => Date;
    // Deterministic seam for ping jitter. Defaults to Math.random.
    readonly random?: () => number;
    readonly pingIntervalMs: number;
    readonly pongTimeoutMs: number;
    readonly maxConnections: number;
    readonly connectCooldownMs: number;
    readonly targetRecencyMs: number;
    readonly reconcileIntervalMs: number;
}

interface ProbeTarget {
    readonly nodePublicKey: NodePublicKey;
    readonly ip: string;
    readonly peerPort: number;
}

interface InFlightPing {
    readonly sendTimeMs: number;
    readonly timer: NodeJS.Timeout;
}

interface ActiveConnection {
    readonly probe: ConnectedPeerProbe;
    pingTimer: NodeJS.Timeout | undefined;
    readonly inFlight: Map<number, InFlightPing>;
    // Dedup guard: onClose and onError can both fire for one dying socket. Only the first is handled.
    down: boolean;
}

type ProbeState =
    | { readonly kind: 'idle' }
    | { readonly kind: 'connecting'; readonly abort: AbortController }
    | { readonly kind: 'active'; readonly connection: ActiveConnection }
    | { readonly kind: 'cooldown'; readonly nextAttemptAt: number };

interface ProbeEntry {
    target: ProbeTarget;
    state: ProbeState;
}

/**
 * The mandatory probe worker: owns one connection state machine per direct node endpoint
 * (`idle | connecting | active | cooldown`), mirroring the stream supervisor. It loads recent direct
 * endpoints, opens persistent peer-protocol connections, pings each on a jittered interval, and emits
 * every probe outcome as a droppable `node_probe` sample fact through the writer queue. No socket
 * callback ever awaits Postgres: pong/close/error handlers only touch in-memory state and enqueue.
 */
export class ProbeSupervisor implements Component {
    readonly name = 'probe-supervisor';
    private readonly deps: ProbeSupervisorDeps;
    private readonly random: () => number;
    private readonly entries = new Map<NodePublicKey, ProbeEntry>();
    private readonly attempts = new Set<Promise<void>>();
    private reconcileTimer: NodeJS.Timeout | undefined;
    private reconciling = false;
    // The promise of the reconcile currently reading loadProbeTargets, so stop can await that DB read as
    // owned work instead of returning while it still runs. The reconciling boolean alone only prevents
    // overlap, it is not a handle stop can wait on.
    private reconcileInFlight: Promise<void> | undefined;
    private running = false;

    constructor(deps: ProbeSupervisorDeps) {
        this.deps = deps;
        this.random = deps.random ?? Math.random;
    }

    async start(): Promise<void> {
        this.running = true;
        await this.reconcile();
        this.reconcileTimer = setInterval(() => {
            void this.reconcile();
        }, this.deps.reconcileIntervalMs);
    }

    async stop(ctx?: ShutdownContext): Promise<void> {
        if (!this.running) {
            return;
        }
        this.running = false;
        if (this.reconcileTimer !== undefined) {
            clearInterval(this.reconcileTimer);
            this.reconcileTimer = undefined;
        }
        for (const entry of this.entries.values()) {
            this.teardownEntry(entry);
            entry.state = { kind: 'idle' };
        }
        // Aborted connecting attempts settle as ProbeConnectError. Their handlers no-op because the
        // entry is no longer 'connecting'. Await them so the writer can drain a fully quiet supervisor,
        // but bound the wait by a short local settling cap: one attempt that ignores its abort must not
        // block reverse-order teardown or consume the shared grace the writer drain and datastore close
        // that follow this component still need. A periodic reconcile parked inside loadProbeTargets is
        // owned the same way: awaited alongside the attempts so stop cannot return while that DB read
        // still runs, and observed so a load that rejects after the cap is logged rather than surfacing
        // as an unhandled rejection mid-shutdown.
        const reconcile = this.reconcileInFlight;
        await awaitOwnedWorkWithinShutdown({
            tasks: reconcile === undefined ? this.attempts : [...this.attempts, reconcile],
            signal: ctx?.signal,
            settleCapMs: PRODUCER_SHUTDOWN_SETTLE_CAP_MS,
            logger: this.deps.logger,
            module: 'probe',
            message: 'probe reconcile or attempt rejected after shutdown deadline',
        });
    }

    /**
     * Refresh the target snapshot, sync entry set, reconnect changed endpoints, then fire due attempts.
     * The single in-flight run is tracked in reconcileInFlight so stop can await its DB read as owned work.
     */
    private reconcile(): Promise<void> {
        if (!this.running || this.reconciling) {
            return this.reconcileInFlight ?? Promise.resolve();
        }
        this.reconciling = true;
        const inFlight = this.runReconcile().finally(() => {
            this.reconciling = false;
            if (this.reconcileInFlight === inFlight) {
                this.reconcileInFlight = undefined;
            }
        });
        this.reconcileInFlight = inFlight;
        return inFlight;
    }

    private async runReconcile(): Promise<void> {
        const recencyCutoff = new Date(this.deps.now().getTime() - this.deps.targetRecencyMs);
        const loaded = await this.deps.store.loadProbeTargets({ recencyCutoff });
        if (!this.running) {
            return; // stop raced the load
        }
        if (Result.isError(loaded)) {
            this.deps.logger.error(
                { module: 'probe', err: loaded.error, data: { reason: ProbeRejectedReason.loadFailed } },
                'probe target load failed',
            );
            this.enqueueDiagnostic(
                makeProbeRejectedEvent({
                    observedAt: this.deps.now(),
                    subject: null,
                    reason: ProbeRejectedReason.loadFailed,
                }),
            );
            return;
        }
        this.syncTargets(loaded.value);
        this.fireDueAttempts();
    }

    /** Add new targets, drop removed ones, and reconnect entries whose IP or peer port changed. */
    private syncTargets(targets: readonly ProbeTarget[]): void {
        const byKey = new Map(targets.map((t) => [t.nodePublicKey, t]));

        for (const [key, entry] of this.entries) {
            if (byKey.has(key)) {
                continue;
            }
            // No longer a target: abort a connecting attempt or close an active connection, then forget it.
            this.teardownEntry(entry);
            this.entries.delete(key);
        }

        for (const target of targets) {
            const entry = this.entries.get(target.nodePublicKey);
            if (entry === undefined) {
                this.entries.set(target.nodePublicKey, { target, state: { kind: 'idle' } });
                continue;
            }
            if (entry.target.ip !== target.ip || entry.target.peerPort !== target.peerPort) {
                // A changed endpoint must never attribute RTT to a stale IP or peer port: tear the attempt or
                // connection down and reset to idle (due immediately) so the next attempt dials the new one.
                this.teardownEntry(entry);
                entry.state = { kind: 'idle' };
            }
            entry.target = target;
        }
    }

    /** Fill the bounded background probe sample with due targets. */
    private fireDueAttempts(): void {
        const nowMs = this.deps.now().getTime();
        let openOrOpening = this.openOrOpening();
        for (const entry of this.entries.values()) {
            if (openOrOpening >= this.deps.maxConnections) {
                break;
            }
            if (!this.isAttemptDue(entry, nowMs)) {
                continue;
            }
            this.startAttempt(entry);
            openOrOpening += 1;
        }
    }

    private openOrOpening(): number {
        let count = 0;
        for (const entry of this.entries.values()) {
            if (entry.state.kind === 'active' || entry.state.kind === 'connecting') {
                count += 1;
            }
        }
        return count;
    }

    private isAttemptDue(entry: ProbeEntry, nowMs: number): boolean {
        return entry.state.kind === 'idle' || (entry.state.kind === 'cooldown' && entry.state.nextAttemptAt <= nowMs);
    }

    private startAttempt(entry: ProbeEntry): void {
        const abort = new AbortController();
        entry.state = { kind: 'connecting', abort };
        const attempt = this.runAttempt(entry, abort).catch((error: unknown) => {
            // runAttempt owns its failures. This is a supervisor-bug backstop only.
            this.deps.logger.error(
                { module: 'probe', err: error, data: { node: entry.target.nodePublicKey } },
                'probe attempt escaped its error handling',
            );
            if (entry.state.kind === 'connecting' && entry.state.abort === abort) {
                entry.state = {
                    kind: 'cooldown',
                    nextAttemptAt: this.deps.now().getTime() + this.deps.connectCooldownMs,
                };
            }
        });
        this.attempts.add(attempt);
        void attempt.finally(() => this.attempts.delete(attempt));
    }

    private async runAttempt(entry: ProbeEntry, abort: AbortController): Promise<void> {
        const target = entry.target;
        let outcome: XrplPeerProbeConnectOutcome;
        try {
            outcome = await this.deps.client.connect({
                ip: target.ip,
                port: target.peerPort,
                expectedNodeKey: target.nodePublicKey,
                signal: abort.signal,
            });
        } catch (error: unknown) {
            this.handleUnexpectedConnectFailure(entry, abort, error);
            return;
        }
        if (outcome.kind !== 'connected') {
            this.handleConnectFailure(entry, abort, outcome);
            return;
        }
        const probe = outcome.probe;

        // Reconcile or stop may have dropped, replaced, or aborted this entry while connecting. Only
        // adopt the socket if this attempt still owns the entry. Otherwise close it and walk away.
        if (
            this.entries.get(target.nodePublicKey) !== entry ||
            entry.state.kind !== 'connecting' ||
            entry.state.abort !== abort
        ) {
            probe.close();
            return;
        }

        const connection: ActiveConnection = { probe, pingTimer: undefined, inFlight: new Map(), down: false };
        entry.state = { kind: 'active', connection };
        probe.onPong((seq) => this.handlePong(entry, connection, seq));
        probe.onClose(() => this.handleConnectionDown(entry, connection, 'close'));
        probe.onError(() => this.handleConnectionDown(entry, connection, 'error'));
        this.scheduleNextPing(entry, connection);
    }

    private handleConnectFailure(
        entry: ProbeEntry,
        abort: AbortController,
        outcome: Exclude<XrplPeerProbeConnectOutcome, { readonly kind: 'connected' }>,
    ): void {
        // Only mutate state this attempt still owns. A reconcile drop / endpoint change / stop may have
        // replaced or removed the entry. A stale attempt must never clobber the new state.
        if (entry.state.kind !== 'connecting' || entry.state.abort !== abort) {
            return;
        }
        const observedAt = this.deps.now();
        if (outcome.kind === 'peer-full') {
            // The node is up but full: not a latency/identity outcome, so a diagnostic, never a probe row.
            this.enqueueDiagnostic(
                makeProbeRejectedEvent({
                    observedAt,
                    subject: nodePublicKeyToString(entry.target.nodePublicKey),
                    reason: ProbeRejectedReason.peerFull,
                }),
            );
        } else {
            const result =
                outcome.kind === 'identity-mismatch'
                    ? 'identity_mismatch'
                    : outcome.kind === 'handshake-failed'
                      ? 'handshake_failed'
                      : 'connect_failed';
            enqueueProbe(
                this.deps.writer,
                buildProbeObservation({ nodePublicKey: entry.target.nodePublicKey, observedAt, result }),
            );
        }
        entry.state = { kind: 'cooldown', nextAttemptAt: observedAt.getTime() + this.deps.connectCooldownMs };
    }

    private handleUnexpectedConnectFailure(entry: ProbeEntry, abort: AbortController, error: unknown): void {
        if (entry.state.kind !== 'connecting' || entry.state.abort !== abort) {
            return;
        }
        const observedAt = this.deps.now();
        const subject = nodePublicKeyToString(entry.target.nodePublicKey);
        enqueueProbe(
            this.deps.writer,
            buildProbeObservation({
                nodePublicKey: entry.target.nodePublicKey,
                observedAt,
                result: 'connect_failed',
            }),
        );
        this.deps.logger.warn(
            { module: 'probe', data: { node: subject, errorTag: safeErrorTag(error) } },
            'probe attempt failed with an unexpected error',
        );
        entry.state = { kind: 'cooldown', nextAttemptAt: observedAt.getTime() + this.deps.connectCooldownMs };
    }

    private scheduleNextPing(entry: ProbeEntry, connection: ActiveConnection): void {
        if (connection.down) {
            return;
        }
        connection.pingTimer = setTimeout(() => this.sendPing(entry, connection), this.jitteredPingDelayMs());
    }

    private sendPing(entry: ProbeEntry, connection: ActiveConnection): void {
        if (connection.down || entry.state.kind !== 'active' || entry.state.connection !== connection) {
            return;
        }
        const seq = connection.probe.ping();
        if (seq === null) {
            return; // socket already terminated. The onClose/onError handlers will run the teardown
        }
        const sendTimeMs = this.deps.now().getTime();
        const timer = setTimeout(() => this.handlePongTimeout(entry, connection, seq), this.deps.pongTimeoutMs);
        connection.inFlight.set(seq, { sendTimeMs, timer });
        this.scheduleNextPing(entry, connection);
    }

    private handlePong(entry: ProbeEntry, connection: ActiveConnection, seq: number): void {
        const inflight = connection.inFlight.get(seq);
        if (inflight === undefined) {
            return; // unknown or already-consumed seq: a late pong after timeout, or a duplicate. Ignore.
        }
        clearTimeout(inflight.timer);
        connection.inFlight.delete(seq);
        const rttMs = this.deps.now().getTime() - inflight.sendTimeMs;
        enqueueProbe(
            this.deps.writer,
            buildProbeObservation({
                nodePublicKey: entry.target.nodePublicKey,
                observedAt: this.deps.now(),
                rttMs,
                result: 'success',
            }),
        );
    }

    private handlePongTimeout(entry: ProbeEntry, connection: ActiveConnection, seq: number): void {
        if (!connection.inFlight.has(seq)) {
            return;
        }
        connection.inFlight.delete(seq);
        // A timeout is a latency outcome, not a disconnect: enqueue the row and keep the connection open.
        enqueueProbe(
            this.deps.writer,
            buildProbeObservation({
                nodePublicKey: entry.target.nodePublicKey,
                observedAt: this.deps.now(),
                result: 'timeout',
            }),
        );
    }

    private handleConnectionDown(entry: ProbeEntry, connection: ActiveConnection, kind: 'close' | 'error'): void {
        if (connection.down) {
            return; // onClose and onError can both fire. Only the first is handled
        }
        this.closeConnection(connection);
        if (entry.state.kind !== 'active' || entry.state.connection !== connection) {
            return; // reconcile/stop already replaced this entry. The socket is closed, nothing more to do
        }
        if (kind === 'error') {
            // Active protocol and socket errors are intentionally represented as diagnostics rather than
            // probe rows.
            this.enqueueDiagnostic(
                makeProbeRejectedEvent({
                    observedAt: this.deps.now(),
                    subject: nodePublicKeyToString(entry.target.nodePublicKey),
                    reason: ProbeRejectedReason.protocolError,
                }),
            );
        }
        entry.state = { kind: 'cooldown', nextAttemptAt: this.deps.now().getTime() + this.deps.connectCooldownMs };
    }

    /** Tear down whatever a stop/reconcile drop finds: abort a connecting attempt, close an active socket. */
    private teardownEntry(entry: ProbeEntry): void {
        if (entry.state.kind === 'connecting') {
            entry.state.abort.abort();
        }
        if (entry.state.kind === 'active') {
            this.closeConnection(entry.state.connection);
        }
    }

    private closeConnection(connection: ActiveConnection): void {
        if (connection.down) {
            return;
        }
        connection.down = true;
        if (connection.pingTimer !== undefined) {
            clearTimeout(connection.pingTimer);
            connection.pingTimer = undefined;
        }
        for (const inflight of connection.inFlight.values()) {
            clearTimeout(inflight.timer);
        }
        connection.inFlight.clear();
        connection.probe.close();
    }

    private jitteredPingDelayMs(): number {
        const minimumFactor = 1 - PROBE_PING_JITTER_FRACTION;
        const factorRange = PROBE_PING_JITTER_FRACTION * 2;
        return Math.round(this.deps.pingIntervalMs * (minimumFactor + this.random() * factorRange));
    }

    // Diagnostics are sample-shaped collector events: drop-oldest under writer backpressure, never throw.
    private enqueueDiagnostic(fact: FactForTable<'collector_event'>): void {
        this.deps.writer.enqueue(fact);
    }
}
