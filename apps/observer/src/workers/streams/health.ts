import type { ObserverStatusObservation } from '@vhs-plus/domain';
import type { StreamName } from '@vhs-plus/xrpl';
import type { ScheduledTask } from '../../runtime/scheduler.ts';
import type { FactWriter } from '../../writer/writer.ts';

/**
 * In-memory stream freshness. The supervisor updates the connected count from its active map of
 * subscribed sessions with durable DB session rows. The message dispatcher updates last-message
 * times. The DB is durable history, not the live heartbeat source.
 */
export interface StreamHealthReader {
    snapshot(args: { readonly observedAt: Date; readonly version: string }): ObserverStatusObservation;
}

export interface StreamHealth extends StreamHealthReader {
    markMessage(stream: StreamName, at: Date): void;
    setConnectedNodes(count: number): void;
}

/** Build the health tracker. Stream timestamps stay null until the first message arrives. */
export function createStreamHealth(): StreamHealth {
    let connected = 0;
    const lastMessage = new Map<StreamName, Date>();

    return {
        markMessage(stream, at) {
            lastMessage.set(stream, new Date(at.getTime()));
        },
        setConnectedNodes(count) {
            connected = count;
        },
        snapshot({ observedAt, version }) {
            return {
                observedAt,
                connectedNodes: connected,
                ledgerStreamLastMsg: cloneDate(lastMessage.get('ledger')),
                validationsStreamLastMsg: cloneDate(lastMessage.get('validations')),
                manifestsStreamLastMsg: cloneDate(lastMessage.get('manifests')),
                version,
            };
        },
    };
}

function cloneDate(value: Date | undefined): Date | null {
    return value === undefined ? null : new Date(value.getTime());
}

/**
 * Build the scheduled task that queues one `observer_status` sample on start and every interval.
 * It emits even when no stream candidates exist yet: zero connected nodes with null stream
 * timestamps distinguishes observer-up-no-streams from observer-down.
 */
export function createStreamHealthTask(deps: {
    readonly writer: FactWriter;
    readonly health: StreamHealthReader;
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
                payload: deps.health.snapshot({ observedAt, version: deps.version }),
            });
        },
    };
}
