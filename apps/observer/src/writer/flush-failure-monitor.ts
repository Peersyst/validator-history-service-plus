import type { Fact } from '@vhs-plus/facts';
import type { Logger } from '../runtime/logger.ts';

type FactType = Fact['factType'];

// Small enough to surface a real outage quickly, but above the transient-retry noise floor.
const STALLED_FLUSH_STREAK = 5;
const FLUSH_FAILURE_LOG_INTERVAL_MS = 60_000;

interface FlushFailureLogState {
    readonly firstFailureAtMs: number;
    lastReportedAtMs: number;
    failures: number;
    suppressed: number;
}

export interface FlushFailureResult {
    readonly streak: number;
    readonly reachedStallThreshold: boolean;
}

/** Tracks per-type flush failures, rate-limits repeated logs, and reports recovery. */
export class FlushFailureMonitor {
    private readonly streaks = new Map<FactType, number>();
    private readonly logs = new Map<FactType, Map<string, FlushFailureLogState>>();

    constructor(
        private readonly logger: Logger,
        private readonly now: () => Date,
    ) {}

    recordFailure(args: {
        readonly factType: FactType;
        readonly count: number;
        readonly errorTag: string;
        readonly error: unknown;
    }): FlushFailureResult {
        const streak = (this.streaks.get(args.factType) ?? 0) + 1;
        this.streaks.set(args.factType, streak);
        this.logFailure(args);
        return { streak, reachedStallThreshold: streak === STALLED_FLUSH_STREAK };
    }

    recordSuccess(factType: FactType): void {
        this.streaks.delete(factType);
        const logsByTag = this.logs.get(factType);
        if (logsByTag === undefined) {
            return;
        }

        const nowMs = this.now().getTime();
        for (const [errorTag, state] of logsByTag) {
            this.logger.info(
                {
                    module: 'writer',
                    data: {
                        factType,
                        errorTag,
                        failures: state.failures,
                        suppressedCount: state.suppressed,
                        durationMs: Math.max(0, nowMs - state.firstFailureAtMs),
                    },
                },
                'writer flush recovered',
            );
        }
        this.logs.delete(factType);
    }

    private logFailure(args: {
        readonly factType: FactType;
        readonly count: number;
        readonly errorTag: string;
        readonly error: unknown;
    }): void {
        const nowMs = this.now().getTime();
        let logsByTag = this.logs.get(args.factType);
        if (logsByTag === undefined) {
            logsByTag = new Map<string, FlushFailureLogState>();
            this.logs.set(args.factType, logsByTag);
        }

        const state = logsByTag.get(args.errorTag);
        if (state === undefined) {
            logsByTag.set(args.errorTag, {
                firstFailureAtMs: nowMs,
                lastReportedAtMs: nowMs,
                failures: 1,
                suppressed: 0,
            });
            this.logger.error(
                {
                    module: 'writer',
                    err: args.error,
                    data: { factType: args.factType, count: args.count, errorTag: args.errorTag },
                },
                'writer flush failed',
            );
            return;
        }

        state.failures++;
        if (nowMs - state.lastReportedAtMs < FLUSH_FAILURE_LOG_INTERVAL_MS) {
            state.suppressed++;
            return;
        }

        this.logger.error(
            {
                module: 'writer',
                data: {
                    factType: args.factType,
                    count: args.count,
                    errorTag: args.errorTag,
                    failures: state.failures,
                    suppressedCount: state.suppressed,
                },
            },
            'writer flush still failing',
        );
        state.lastReportedAtMs = nowMs;
        state.suppressed = 0;
    }
}
