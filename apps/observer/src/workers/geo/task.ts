import { Result, nodePublicKeyToString, type NodeGeoObservation, type NodePublicKey } from '@vhs-plus/domain';
import { GeoRefreshRejectedReason, makeGeoRefreshRejectedEvent } from '@vhs-plus/facts';
import type { Logger } from '../../runtime/logger.ts';
import type { ScheduledTask, TaskContext } from '../../runtime/scheduler.ts';
import type { FactWriter } from '../../writer/writer.ts';
import type { GeoLookup, GeoLookupResult } from '../../geo/geo-lookup.ts';
import type { GeoStore } from './store.ts';

const MILLIS_PER_DAY = 86_400_000;

export interface GeoTaskDeps {
    readonly intervalMs: number;
    readonly stalenessDays: number;
    // Drop nodes not seen within this window from geo lookups (the loadGeoTargets recency clause), so a
    // vanished node cannot burn a rate-limited GeoIP lookup every staleness window forever.
    readonly recencyMs: number;
    readonly concurrency: number;
    readonly geoLookup: GeoLookup;
    readonly store: GeoStore;
    readonly writer: FactWriter;
    readonly logger: Logger;
    readonly now: () => Date;
}

interface GeoTarget {
    readonly nodePublicKey: NodePublicKey;
    readonly ip: string;
}

type GeoRefreshOutcome = 'completed' | 'empty' | 'failed' | 'cancelled';

const STARTUP_RETRY_MS = 10 * 60_000;
// Scheduler timers establish their phase synchronously, while runOnStart begins in a following microtask.
// Admit the nominal tick despite that small phase offset without materially shortening either retry cadence.
const SCHEDULER_PHASE_TOLERANCE_MS = 1_000;

export function createGeoTask(deps: GeoTaskDeps): ScheduledTask {
    let completedTargetRun = false;
    let nextDueAtMs = 0;
    return {
        name: 'geo-refresh',
        // Tick at the startup retry cadence until a post-crawl target set exists. After that, the
        // closure gates work to the configured refresh interval while the cheap scheduler tick skips.
        intervalMs: Math.min(deps.intervalMs, STARTUP_RETRY_MS),
        runOnStart: true,
        run: async (ctx) => {
            const startedAtMs = deps.now().getTime();
            if (startedAtMs < nextDueAtMs - SCHEDULER_PHASE_TOLERANCE_MS) return;
            const outcome = await runGeoRefresh(deps, ctx);
            if (outcome === 'cancelled') return;
            if (outcome === 'completed') completedTargetRun = true;
            const delayMs = completedTargetRun ? deps.intervalMs : STARTUP_RETRY_MS;
            nextDueAtMs = startedAtMs + delayMs;
            if (outcome === 'empty' && !completedTargetRun) {
                deps.logger.debug(
                    { module: 'geo', data: { retryInMs: delayMs } },
                    'geo refresh found no startup targets, retry scheduled',
                );
            }
        },
    };
}

async function runGeoRefresh(deps: GeoTaskDeps, ctx: TaskContext): Promise<GeoRefreshOutcome> {
    const geoLookup = createRunCachedGeoLookup(deps.geoLookup);
    const now = deps.now();
    const stalenessCutoff = new Date(now.getTime() - deps.stalenessDays * MILLIS_PER_DAY);
    const recencyCutoff = new Date(now.getTime() - deps.recencyMs);

    const loaded = await deps.store.loadGeoTargets({ stalenessCutoff, recencyCutoff });
    if (ctx.signal.aborted) {
        return 'cancelled';
    }
    if (Result.isError(loaded)) {
        deps.logger.error(
            { module: 'geo', err: loaded.error, data: { reason: GeoRefreshRejectedReason.loadFailed } },
            'geo target load failed',
        );
        deps.writer.enqueue(
            makeGeoRefreshRejectedEvent({
                observedAt: deps.now(),
                subject: null,
                reason: GeoRefreshRejectedReason.loadFailed,
            }),
        );
        return 'failed';
    }
    if (loaded.value.length === 0) {
        return 'empty';
    }

    const semaphore = createSemaphore(deps.concurrency);
    const results = await Promise.allSettled(
        loaded.value.map((target) =>
            semaphore.run(async () => {
                // Abort is honored between targets: once the run is cancelled, queued targets skip their lookup.
                if (ctx.signal.aborted) {
                    return;
                }
                await processGeoTarget(deps, geoLookup, target, ctx.signal);
            }),
        ),
    );
    if (ctx.signal.aborted) {
        return 'cancelled';
    }
    const failures: unknown[] = [];
    for (const [index, result] of results.entries()) {
        if (result.status === 'fulfilled') {
            continue;
        }
        const target = loaded.value[index];
        failures.push(result.reason);
        deps.logger.error(
            {
                module: 'geo',
                err: result.reason,
                data: {
                    nodePublicKey: target === undefined ? null : nodePublicKeyToString(target.nodePublicKey),
                    ip: target?.ip ?? null,
                },
            },
            'geo target processing failed unexpectedly',
        );
    }
    if (failures.length > 0) {
        throw new AggregateError(failures, 'geo refresh branches failed');
    }
    return ctx.signal.aborted ? 'cancelled' : 'completed';
}

async function processGeoTarget(
    deps: GeoTaskDeps,
    geoLookup: GeoLookup,
    target: GeoTarget,
    signal: AbortSignal,
): Promise<void> {
    const result = await geoLookup.lookup(target.ip, { signal });
    if (signal.aborted || result.kind === 'cancelled') {
        return;
    }
    const at = deps.now();
    switch (result.kind) {
        case 'found':
            await recordGeoReading(deps, target, result, at, signal);
            await markChecked(deps, target, at, signal);
            return;
        case 'not-found':
            // Permanent fact about the IP: stamp the check so the node backs off for the staleness window
            // instead of retrying every tick, and raise no diagnostic.
            await markChecked(deps, target, at, signal);
            return;
        case 'error':
            // A hard lookup error may mean geo is down for every node, so back off AND raise a diagnostic.
            await markChecked(deps, target, at, signal);
            if (signal.aborted) {
                return;
            }
            deps.writer.enqueue(
                makeGeoRefreshRejectedEvent({
                    observedAt: at,
                    subject: nodePublicKeyToString(target.nodePublicKey),
                    reason: GeoRefreshRejectedReason.lookupFailed,
                }),
            );
            return;
    }
}

async function recordGeoReading(
    deps: GeoTaskDeps,
    target: GeoTarget,
    result: Extract<GeoLookupResult, { kind: 'found' }>,
    at: Date,
    signal: AbortSignal,
): Promise<void> {
    if (signal.aborted) {
        return;
    }
    const observation: NodeGeoObservation = {
        nodePublicKey: target.nodePublicKey,
        observedAt: at,
        ip: target.ip,
        lat: result.reading.lat,
        lon: result.reading.lon,
        country: result.reading.country,
        countryCode: result.reading.countryCode,
        region: result.reading.region,
        regionCode: result.reading.regionCode,
    };
    const written = await deps.store.recordNodeGeo(observation);
    if (signal.aborted) {
        return;
    }
    if (Result.isError(written)) {
        emitStoreFailed(deps, target, at, written.error);
    }
}

// markGeoChecked runs on every lookup branch (found, not-found, error) so a no-change or failed reading
// still records its check and backs off. A store failure here is the geo store_failed diagnostic.
async function markChecked(deps: GeoTaskDeps, target: GeoTarget, at: Date, signal: AbortSignal): Promise<void> {
    if (signal.aborted) {
        return;
    }
    const marked = await deps.store.markGeoChecked({ nodePublicKey: target.nodePublicKey, checkedAt: at });
    if (signal.aborted) {
        return;
    }
    if (Result.isError(marked)) {
        emitStoreFailed(deps, target, at, marked.error);
    }
}

function emitStoreFailed(deps: GeoTaskDeps, target: GeoTarget, at: Date, err: Error): void {
    deps.logger.error(
        { module: 'geo', err, data: { reason: GeoRefreshRejectedReason.storeFailed } },
        'geo store write failed',
    );
    deps.writer.enqueue(
        makeGeoRefreshRejectedEvent({
            observedAt: at,
            subject: nodePublicKeyToString(target.nodePublicKey),
            reason: GeoRefreshRejectedReason.storeFailed,
        }),
    );
}

function createRunCachedGeoLookup(inner: GeoLookup): GeoLookup {
    const byIp = new Map<string, Promise<GeoLookupResult>>();
    return {
        lookup(ip, opts) {
            const cached = byIp.get(ip);
            if (cached !== undefined) {
                return cached;
            }
            const result = inner.lookup(ip, opts);
            byIp.set(ip, result);
            return result;
        },
    };
}

/** A counting semaphore bounding concurrent lookups. Local copy of the xrpl crawl semaphore, which is
 * not exported from the xrpl index (widening that public contract for a 10-line helper is not worth it). */
interface Semaphore {
    run<T>(fn: () => Promise<T>): Promise<T>;
}

function createSemaphore(max: number): Semaphore {
    let active = 0;
    const waiters: Array<() => void> = [];
    const acquire = async (): Promise<void> => {
        if (active < max) {
            active++;
            return;
        }
        await new Promise<void>((resolve) => waiters.push(resolve));
    };
    const release = (): void => {
        const next = waiters.shift();
        if (next) {
            next();
        } else {
            active--;
        }
    };
    return {
        async run<T>(fn: () => Promise<T>): Promise<T> {
            await acquire();
            try {
                return await fn();
            } finally {
                release();
            }
        },
    };
}
