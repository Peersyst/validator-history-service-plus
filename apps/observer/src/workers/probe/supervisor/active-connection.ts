import type { NodePublicKey } from '@vhs-plus/domain';
import type { ConnectedPeerProbe } from '@vhs-plus/xrpl';
import type { FactWriter } from '../../../writer/writer.ts';
import { enqueueProbeObservation } from '../facts.ts';
import { PROBE_PING_JITTER_FRACTION } from '../policy.ts';

export type ActiveProbeConnectionDownKind = 'close' | 'error';

export interface ActiveProbeConnection {
    close(): void;
}

interface ActiveProbeConnectionDeps {
    readonly probe: ConnectedPeerProbe;
    readonly nodePublicKey: NodePublicKey;
    readonly writer: FactWriter;
    readonly now: () => Date;
    readonly random: () => number;
    readonly pingIntervalMs: number;
    readonly pongTimeoutMs: number;
    readonly onDown: (connection: ActiveProbeConnection, kind: ActiveProbeConnectionDownKind) => void;
}

interface InFlightPing {
    readonly sendTimeMs: number;
    readonly timer: NodeJS.Timeout;
}

export function createActiveProbeConnection(deps: ActiveProbeConnectionDeps): ActiveProbeConnection {
    return new ManagedActiveProbeConnection(deps);
}

class ManagedActiveProbeConnection implements ActiveProbeConnection {
    private readonly deps: ActiveProbeConnectionDeps;
    private readonly inFlight = new Map<number, InFlightPing>();
    private pingTimer: NodeJS.Timeout | undefined;
    // onClose and onError can both fire for one dying socket. Only the first is handled.
    private down = false;

    constructor(deps: ActiveProbeConnectionDeps) {
        this.deps = deps;
        deps.probe.onPong((seq) => this.handlePong(seq));
        deps.probe.onClose(() => this.handleDown('close'));
        deps.probe.onError(() => this.handleDown('error'));
        this.scheduleNextPing();
    }

    close(): void {
        if (this.down) {
            return;
        }
        this.down = true;
        if (this.pingTimer !== undefined) {
            clearTimeout(this.pingTimer);
            this.pingTimer = undefined;
        }
        for (const inflight of this.inFlight.values()) {
            clearTimeout(inflight.timer);
        }
        this.inFlight.clear();
        this.deps.probe.close();
    }

    private scheduleNextPing(): void {
        if (this.down) {
            return;
        }
        this.pingTimer = setTimeout(() => this.sendPing(), this.jitteredPingDelayMs());
    }

    private sendPing(): void {
        if (this.down) {
            return;
        }
        const seq = this.deps.probe.ping();
        if (seq === null) {
            return; // The socket callbacks own teardown after termination.
        }
        const sendTimeMs = this.deps.now().getTime();
        const timer = setTimeout(() => this.handlePongTimeout(seq), this.deps.pongTimeoutMs);
        this.inFlight.set(seq, { sendTimeMs, timer });
        this.scheduleNextPing();
    }

    private handlePong(seq: number): void {
        const inflight = this.inFlight.get(seq);
        if (inflight === undefined) {
            return; // Ignore unknown, duplicate, or late pongs after timeout.
        }
        clearTimeout(inflight.timer);
        this.inFlight.delete(seq);
        const rttMs = this.deps.now().getTime() - inflight.sendTimeMs;
        enqueueProbeObservation(this.deps.writer, {
            nodePublicKey: this.deps.nodePublicKey,
            observedAt: this.deps.now(),
            rttMs,
            result: 'success',
        });
    }

    private handlePongTimeout(seq: number): void {
        if (!this.inFlight.has(seq)) {
            return;
        }
        this.inFlight.delete(seq);
        // A timeout is a latency outcome, not a disconnect. Keep the connection open.
        enqueueProbeObservation(this.deps.writer, {
            nodePublicKey: this.deps.nodePublicKey,
            observedAt: this.deps.now(),
            result: 'timeout',
        });
    }

    private handleDown(kind: ActiveProbeConnectionDownKind): void {
        if (this.down) {
            return;
        }
        this.close();
        this.deps.onDown(this, kind);
    }

    private jitteredPingDelayMs(): number {
        const minimumFactor = 1 - PROBE_PING_JITTER_FRACTION;
        const factorRange = PROBE_PING_JITTER_FRACTION * 2;
        return Math.round(this.deps.pingIntervalMs * (minimumFactor + this.deps.random() * factorRange));
    }
}
