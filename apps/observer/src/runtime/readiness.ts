import type { ObserverStatusObservation } from '@vhs-plus/domain';
import type { StreamHealthReader } from '../workers/streams/health.ts';

interface ReadinessCheck {
    readonly ready: boolean;
}

interface StreamReadinessCheck extends ReadinessCheck {
    readonly lastMessageAt: string | null;
}

export interface ReadinessInfo {
    readonly status: 'ready' | 'not_ready';
    readonly observedAt: string;
    readonly checks: {
        readonly database: ReadinessCheck;
        readonly connectedNodes: ReadinessCheck & { readonly count: number | null; readonly minimum: number };
        readonly ledgerStream: StreamReadinessCheck;
        readonly validationsStream: StreamReadinessCheck;
    };
}

export interface EvaluateReadinessArgs {
    readonly databaseReady: boolean;
    readonly observedAt: Date;
    readonly minConnectedNodes: number;
    readonly streamStaleMs: number;
    readonly stream: ObserverStatusObservation;
}

/** Pure readiness decision over one current dependency and in-memory stream snapshot. */
export function evaluateReadiness(args: EvaluateReadinessArgs): ReadinessInfo {
    const connectedNodesReady =
        args.stream.connectedNodes !== null && args.stream.connectedNodes >= args.minConnectedNodes;
    const ledgerStreamReady = isFresh(args.stream.ledgerStreamLastMsg, args.observedAt, args.streamStaleMs);
    const validationsStreamReady = isFresh(
        args.stream.validationsStreamLastMsg,
        args.observedAt,
        args.streamStaleMs,
    );
    const ready = args.databaseReady && connectedNodesReady && ledgerStreamReady && validationsStreamReady;

    return {
        status: ready ? 'ready' : 'not_ready',
        observedAt: args.observedAt.toISOString(),
        checks: {
            database: { ready: args.databaseReady },
            connectedNodes: {
                ready: connectedNodesReady,
                count: args.stream.connectedNodes,
                minimum: args.minConnectedNodes,
            },
            ledgerStream: {
                ready: ledgerStreamReady,
                lastMessageAt: toIso(args.stream.ledgerStreamLastMsg),
            },
            validationsStream: {
                ready: validationsStreamReady,
                lastMessageAt: toIso(args.stream.validationsStreamLastMsg),
            },
        },
    };
}

/** Build a current readiness probe. Dependency exceptions become failed checks, never response details. */
export function createReadinessProbe(deps: {
    readonly pingDatabase: () => Promise<void>;
    readonly streamHealth: StreamHealthReader;
    readonly minConnectedNodes: number;
    readonly streamStaleMs: number;
    readonly version: string;
    readonly now?: () => Date;
}): () => Promise<ReadinessInfo> {
    const now = deps.now ?? (() => new Date());

    return async () => {
        let databaseReady = true;
        try {
            await deps.pingDatabase();
        } catch {
            databaseReady = false;
        }
        // Include database latency in stream age. Reading this before ping could report a stream as
        // fresh even though it became stale during a slow but successful dependency check.
        const observedAt = now();

        return evaluateReadiness({
            databaseReady,
            observedAt,
            minConnectedNodes: deps.minConnectedNodes,
            streamStaleMs: deps.streamStaleMs,
            stream: deps.streamHealth.snapshot({ observedAt, version: deps.version }),
        });
    };
}

function isFresh(timestamp: Date | null, observedAt: Date, staleMs: number): boolean {
    if (timestamp === null) {
        return false;
    }
    const ageMs = observedAt.getTime() - timestamp.getTime();
    return Number.isFinite(ageMs) && ageMs >= 0 && ageMs <= staleMs;
}

function toIso(timestamp: Date | null): string | null {
    return timestamp === null || !Number.isFinite(timestamp.getTime()) ? null : timestamp.toISOString();
}
