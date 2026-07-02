import type { ObserverStatusObservation } from '@vhs-plus/domain';
import type { StreamName } from '@vhs-plus/xrpl';
import type { ScheduledTask } from '../../runtime/scheduler.ts';
import type { FactWriter } from '../../writer/index.ts';

/**
 * In-memory stream freshness. The supervisor updates the connected count from its active map of
 * subscribed sessions with durable DB session rows. The message dispatcher updates last-message
 * times. The DB is durable history, not the live heartbeat source.
 */
export interface StreamHealth {
    markMessage(stream: StreamName, at: Date): void;
    connectedNodes(): number;
    setConnectedNodes(count: number): void;
    snapshot(args: { readonly observedAt: Date; readonly version: string }): ObserverStatusObservation;
}

/** Build the health tracker. Stream timestamps stay null until the first message arrives. */
export function createStreamHealth(): StreamHealth {
    let connected = 0;
    const lastMessage = new Map<StreamName, Date>();

    return {
        markMessage(stream, at) {
            lastMessage.set(stream, at);
        },
        connectedNodes() {
            return connected;
        },
        setConnectedNodes(count) {
            connected = count;
        },
        snapshot({ observedAt, version }) {
            return {
                observedAt,
                connectedNodes: connected,
                ledgerStreamLastMsg: lastMessage.get('ledger') ?? null,
                validationsStreamLastMsg: lastMessage.get('validations') ?? null,
                manifestsStreamLastMsg: lastMessage.get('manifests') ?? null,
                version,
            };
        },
    };
}

/**
 * Build the scheduled task that queues one `observer_status` sample on start and every interval.
 * It emits even when no stream candidates exist yet: zero connected nodes with null stream
 * timestamps distinguishes observer-up-no-streams from observer-down.
 */
export function createStreamHealthTask(deps: {
    readonly writer: FactWriter;
    readonly health: StreamHealth;
    readonly version: string;
    readonly intervalMs: number;
    readonly now?: () => Date;
}): ScheduledTask {
    const now = deps.now ?? (() => new Date());

    return {
        name: 'stream-health',
        intervalMs: deps.intervalMs,
        runOnStart: true,
        run: () => {
            const observedAt = now();
            deps.writer.enqueue({
                table: 'observer_status',
                observedAt,
                payload: deps.health.snapshot({ observedAt, version: deps.version }),
            });
        },
    };
}
