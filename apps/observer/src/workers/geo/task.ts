import { Result, nodePublicKeyToString, type NodeGeoObservation, type NodePublicKey } from '@vhs-plus/domain';
import { GeoRefreshRejectedReason, makeGeoRefreshRejectedEvent } from '@vhs-plus/facts';
import type { Logger } from '../../runtime/logger.ts';
import type { ScheduledTask, TaskContext } from '../../runtime/scheduler.ts';
import type { FactWriter } from '../../writer/writer.ts';
import type { GeoLookup, GeoLookupResult } from '../../geo/geo-lookup.ts';
import type { GeoStore } from './store.ts';

const MILLIS_PER_DAY = 86_400_000;

export interface GeoTaskDeps {
    // false when MaxMind credentials are absent -> the task self-disables (no runOnStart, run returns early).
    readonly enabled: boolean;
    readonly intervalMs: number;
    readonly stalenessDays: number;
    // Drop nodes not seen within this window from geo lookups (the loadGeoTargets recency clause), so a
    // vanished node cannot burn a rate-limited GeoLite2 lookup every staleness window forever.
    readonly recencyMs: number;
    readonly concurrency: number;
    // Non-null iff enabled. Packet 06 must not build a lookup with null credentials; an enabled task with
    // a null lookup is a programmer error caught at construction.
    readonly geoLookup: GeoLookup | null;
    readonly store: GeoStore;
    readonly writer: FactWriter;
    readonly logger: Logger;
    readonly now: () => Date;
}

interface GeoTarget {
    readonly nodePublicKey: NodePublicKey;
    readonly ip: string;
}

export function createGeoTask(deps: GeoTaskDeps): ScheduledTask {
    // Enabled without a lookup is a wiring bug: fail fast at construction rather than at the first tick.
    if (deps.enabled && deps.geoLookup === null) {
        throw new Error('geo task enabled without a geoLookup');
    }
    if (!deps.enabled) {
        deps.logger.warn(
            { module: 'geo', data: { reason: 'disabled' } },
            'geo refresh disabled: no MaxMind credentials configured',
        );
    }

    return {
        name: 'geo-refresh',
        intervalMs: deps.intervalMs,
        runOnStart: deps.enabled,
        run: (ctx) => runGeoRefresh(deps, ctx),
    };
}

async function runGeoRefresh(deps: GeoTaskDeps, ctx: TaskContext): Promise<void> {
    // The scheduler still ticks a disabled task on its interval; the run is the authoritative gate.
    const geoLookup = deps.geoLookup;
    if (!deps.enabled || geoLookup === null) {
        return;
    }

    const now = deps.now();
    const stalenessCutoff = new Date(now.getTime() - deps.stalenessDays * MILLIS_PER_DAY);
    const recencyCutoff = new Date(now.getTime() - deps.recencyMs);

    const loaded = await deps.store.loadGeoTargets({ stalenessCutoff, recencyCutoff });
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
        return;
    }

    const semaphore = createSemaphore(deps.concurrency);
    await Promise.all(
        loaded.value.map((target) =>
            semaphore.run(async () => {
                // Abort is honored between targets: once the run is cancelled, queued targets skip their lookup.
                if (ctx.signal.aborted) {
                    return;
                }
                await processGeoTarget(deps, geoLookup, target);
            }),
        ),
    );
}

async function processGeoTarget(deps: GeoTaskDeps, geoLookup: GeoLookup, target: GeoTarget): Promise<void> {
    const result = await geoLookup.lookup(target.ip);
    const at = deps.now();
    switch (result.kind) {
        case 'found':
            await recordGeoReading(deps, target, result, at);
            await markChecked(deps, target, at);
            return;
        case 'not-found':
            // Permanent fact about the IP: stamp the check so the node backs off for the staleness window
            // instead of retrying every tick, and raise no diagnostic.
            await markChecked(deps, target, at);
            return;
        case 'error':
            // A hard lookup error may mean geo is down for every node, so back off AND raise a diagnostic.
            await markChecked(deps, target, at);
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
): Promise<void> {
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
    if (Result.isError(written)) {
        emitStoreFailed(deps, target, at, written.error);
    }
}

// markGeoChecked runs on every lookup branch (found, not-found, error) so a no-change or failed reading
// still records its check and backs off. A store failure here is the geo store_failed diagnostic.
async function markChecked(deps: GeoTaskDeps, target: GeoTarget, at: Date): Promise<void> {
    const marked = await deps.store.markGeoChecked({ nodePublicKey: target.nodePublicKey, checkedAt: at });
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
