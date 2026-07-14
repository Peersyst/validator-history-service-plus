import type { NodeConnectionSessionId, NodePublicKey } from '@vhs-plus/domain';
import type { ConnectedXrplStream, StreamEndpointCandidate, StreamEndpointDefaults } from '@vhs-plus/xrpl';
import { isCandidateEndpointUrl } from './endpoint-attempt.ts';

export interface ActiveStreamSession {
    readonly sessionId: NodeConnectionSessionId;
    readonly stream: ConnectedXrplStream;
    readonly endpointUrl: string;
    readonly preferredIp: string;
    lastMessageAtMs: number;
}

export interface StreamAttemptLease {
    readonly candidate: StreamEndpointCandidate;
    readonly lastGoodUrl: string | null;
    readonly previousFailures: number;
    readonly signal: AbortSignal;
}

export interface CandidateReconcileResult {
    readonly attempts: readonly StreamAttemptLease[];
    readonly evictedNodes: readonly NodePublicKey[];
    readonly counts: {
        readonly candidates: number;
        readonly active: number;
        readonly connecting: number;
        readonly cooldown: number;
    };
}

export interface StaleStreamSession {
    readonly node: NodePublicKey;
    readonly session: ActiveStreamSession;
    readonly idleMs: number;
}

export interface DisconnectTransition {
    readonly reconnectScheduled: boolean;
    readonly consecutiveFailures: number;
    readonly activeCount: number;
}

interface StreamCandidateStateOptions {
    readonly endpointDefaults: StreamEndpointDefaults;
    readonly attemptBackoffBaseMs: number;
    readonly attemptBackoffMaxMs: number;
    readonly connectConcurrency: number;
}

interface OwnedStreamAttempt extends StreamAttemptLease {
    readonly abort: AbortController;
}

type CandidateState =
    | { readonly kind: 'idle'; readonly previousFailures: number }
    | { readonly kind: 'connecting'; readonly attempt: OwnedStreamAttempt }
    | {
          readonly kind: 'active';
          readonly session: ActiveStreamSession;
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

// Bound endpoint churn per present node and recently removed node history independently. Exhausting
// the per-failure-streak IP budget is one-way until a stable session resets it.
const ATTEMPTED_PREFERRED_IP_CAPACITY = 8;
const REMOVED_CANDIDATE_RETRY_CAPACITY = 1024;
// A session that survives this long proves the endpoint works: its disconnect cools down from
// base so a brief drop recovers fast. A shorter-lived session counts as another consecutive
// failure, so a node that accepts the subscribe and then drops keeps backing off.
const STABLE_SESSION_MS = 60_000;

/** Owns the synchronous connection state and retry policy for all stream candidates. */
export class StreamCandidateState {
    private readonly opts: StreamCandidateStateOptions;
    private readonly entries = new Map<NodePublicKey, CandidateEntry>();
    private readonly removedCandidateRetries = new Map<NodePublicKey, RemovedCandidateRetryHistory>();

    constructor(opts: StreamCandidateStateOptions) {
        this.opts = opts;
    }

    reconcile(snapshot: readonly StreamEndpointCandidate[], nowMs: number): CandidateReconcileResult {
        const presentKeys = new Set(snapshot.map((candidate) => candidate.nodePublicKey));
        const evictedNodes = this.removeAbsentCandidates(presentKeys, nowMs);
        for (const candidate of snapshot) {
            this.reconcilePresentCandidate(candidate, nowMs);
        }

        const attempts = this.scheduleDueAttempts(nowMs);
        return {
            attempts,
            evictedNodes,
            counts: {
                candidates: this.entries.size,
                active: this.activeCount(),
                connecting: this.countByStateKind('connecting'),
                cooldown: this.countByStateKind('cooldown'),
            },
        };
    }

    isCurrentAttempt(attempt: StreamAttemptLease): boolean {
        const entry = this.entries.get(attempt.candidate.nodePublicKey);
        return entry?.state.kind === 'connecting' && entry.state.attempt === attempt;
    }

    activate(attempt: StreamAttemptLease, session: ActiveStreamSession, connectedAtMs: number): boolean {
        const entry = this.entries.get(attempt.candidate.nodePublicKey);
        if (entry?.state.kind !== 'connecting' || entry.state.attempt !== attempt || attempt.signal.aborted) {
            return false;
        }
        entry.state = {
            kind: 'active',
            session,
            connectedAtMs,
            previousFailures: attempt.previousFailures,
        };
        entry.lastGoodUrl = session.endpointUrl;
        return true;
    }

    fail(attempt: StreamAttemptLease, consecutiveFailures: number, nowMs: number): boolean {
        const entry = this.entries.get(attempt.candidate.nodePublicKey);
        if (entry?.state.kind !== 'connecting' || entry.state.attempt !== attempt) {
            return false;
        }
        entry.state = {
            kind: 'cooldown',
            nextAttemptAt: nowMs + this.cooldownDelayMs(consecutiveFailures),
            consecutiveFailures,
        };
        return true;
    }

    disconnect(
        node: NodePublicKey,
        session: ActiveStreamSession,
        nowMs: number,
        candidatePresent: boolean,
    ): DisconnectTransition | null {
        const entry = this.entries.get(node);
        if (entry === undefined || entry.state.kind !== 'active' || entry.state.session !== session) {
            return null;
        }

        session.stream.close();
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
        if (candidatePresent) {
            entry.state = this.canAttemptPreferredIpImmediately(entry, entry.candidate.ip)
                ? { kind: 'idle', previousFailures: consecutiveFailures }
                : cooldown;
        } else {
            entry.state = cooldown;
            this.rememberRemovedCandidateRetry(node, entry, nowMs);
            this.entries.delete(node);
        }
        return {
            reconnectScheduled: candidatePresent,
            consecutiveFailures,
            activeCount: this.activeCount(),
        };
    }

    staleSessions(nowMs: number, staleAfterMs: number): readonly StaleStreamSession[] {
        const stale: StaleStreamSession[] = [];
        for (const [node, entry] of this.entries) {
            if (entry.state.kind !== 'active') {
                continue;
            }
            const idleMs = nowMs - entry.state.session.lastMessageAtMs;
            if (idleMs >= staleAfterMs) {
                stale.push({ node, session: entry.state.session, idleMs });
            }
        }
        return stale;
    }

    activeCount(): number {
        return this.countByStateKind('active');
    }

    shouldRecordAttemptFailure(consecutiveFailures: number): boolean {
        return this.cooldownDelayMs(consecutiveFailures) < this.opts.attemptBackoffMaxMs;
    }

    stop(): void {
        for (const entry of this.entries.values()) {
            if (entry.state.kind === 'connecting') {
                entry.state.attempt.abort.abort();
            }
            if (entry.state.kind === 'active') {
                entry.state.session.stream.close();
            }
            entry.state = { kind: 'idle', previousFailures: 0 };
        }
        this.removedCandidateRetries.clear();
    }

    private removeAbsentCandidates(presentKeys: ReadonlySet<NodePublicKey>, nowMs: number): readonly NodePublicKey[] {
        // A candidate that left the registry stops pending attempts but retains bounded node-level
        // retry history. An already-open subscribed session stays open.
        const evictedNodes: NodePublicKey[] = [];
        for (const [node, entry] of this.entries) {
            if (presentKeys.has(node) || entry.state.kind === 'active') {
                continue;
            }
            if (entry.state.kind === 'connecting') {
                entry.state.attempt.abort.abort();
            }
            this.rememberRemovedCandidateRetry(node, entry, nowMs);
            this.entries.delete(node);
            evictedNodes.push(node);
        }
        return evictedNodes;
    }

    private reconcilePresentCandidate(candidate: StreamEndpointCandidate, nowMs: number): void {
        const entry = this.entries.get(candidate.nodePublicKey);
        if (entry === undefined) {
            this.addCandidate(candidate, nowMs);
            return;
        }
        if (
            entry.lastGoodUrl !== null &&
            !isCandidateEndpointUrl(candidate, this.opts.endpointDefaults, entry.lastGoodUrl)
        ) {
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
            entry.state.attempt.abort.abort();
        }
        if (entry.state.kind !== 'active' && this.canAttemptPreferredIpImmediately(entry, preferredIp)) {
            entry.state = { kind: 'idle', previousFailures: this.previousFailures(entry.state) };
            return;
        }
        if (entry.state.kind !== 'connecting') {
            return;
        }
        const consecutiveFailures = Math.max(1, entry.state.attempt.previousFailures);
        entry.state = {
            kind: 'cooldown',
            nextAttemptAt: nowMs + this.cooldownDelayMs(consecutiveFailures),
            consecutiveFailures,
        };
    }

    private countByStateKind(kind: CandidateState['kind']): number {
        let count = 0;
        for (const entry of this.entries.values()) {
            if (entry.state.kind === kind) {
                count += 1;
            }
        }
        return count;
    }

    private scheduleDueAttempts(nowMs: number): readonly StreamAttemptLease[] {
        let connecting = this.countByStateKind('connecting');
        const attempts: StreamAttemptLease[] = [];

        // Restore previously proven sessions before surveying new nodes. Unproven retries stay behind
        // the idle survey so failing early entries cannot starve later nodes in a large fleet.
        for (const priority of ['proven-cooldown', 'idle', 'unproven-cooldown'] as const) {
            for (const entry of this.entries.values()) {
                if (connecting >= this.opts.connectConcurrency) {
                    return attempts;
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
                attempts.push(this.beginAttempt(entry));
                connecting += 1;
            }
        }
        return attempts;
    }

    private beginAttempt(entry: CandidateEntry): StreamAttemptLease {
        const previousFailures = this.previousFailures(entry.state);
        this.rememberAttemptedPreferredIp(entry, entry.candidate.ip);
        const abort = new AbortController();
        const attempt: OwnedStreamAttempt = {
            candidate: entry.candidate,
            lastGoodUrl: entry.lastGoodUrl,
            previousFailures,
            signal: abort.signal,
            abort,
        };
        entry.state = { kind: 'connecting', attempt };
        return attempt;
    }

    private cooldownDelayMs(consecutiveFailures: number): number {
        return Math.min(this.opts.attemptBackoffBaseMs * 2 ** (consecutiveFailures - 1), this.opts.attemptBackoffMaxMs);
    }

    private previousFailures(state: CandidateState): number {
        switch (state.kind) {
            case 'idle':
            case 'active':
                return state.previousFailures;
            case 'connecting':
                return state.attempt.previousFailures;
            case 'cooldown':
                return state.consecutiveFailures;
            default:
                return assertNever(state);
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
}

function assertNever(value: never): never {
    throw new Error(`unexpected stream candidate state: ${String(value)}`);
}
