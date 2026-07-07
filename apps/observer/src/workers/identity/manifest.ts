import { Result, type DecodedManifestObservation, type ValidatorSigningPublicKey } from '@vhs-plus/domain';
import { fetchManifestRpc } from '@vhs-plus/xrpl';
import type { Component } from '../../runtime/lifecycle.ts';
import type { Logger } from '../../runtime/logger.ts';
import type { FactWriter } from '../../writer/writer.ts';
import type { SigningKeyResolverCache } from './signing-key.ts';
import { enqueueFactThenWarmCache } from './accepted-manifest.ts';

export type ManifestFetcher = typeof fetchManifestRpc;

export interface ManifestBackfillQueueOptions {
    readonly rpcUrls: readonly string[];
    readonly minIntervalMs: number;
    readonly timeoutMs: number;
    readonly writer: FactWriter;
    readonly cache: SigningKeyResolverCache;
    readonly logger: Logger;
    readonly now: () => Date;
    readonly fetchManifest?: ManifestFetcher;
}

// Per-key backoff state: the next timestamp a fresh attempt is allowed, and the interval that
// produced it (doubled on the next consecutive failure, capped below).
interface KeyBackoffState {
    readonly nextAllowedAtMs: number;
    readonly intervalMs: number;
}

// Unresolvable signing keys are low-value: back off hard rather than retrying an unresolvable key
// at a flat rate forever.
const MAX_BACKOFF_MS = 10 * 60_000;

// Flood backstops. Keys arrive pre-verification (a hostile relayer can flood unlimited unique signing
// keys), so both the pending list and the per-key backoff map must bound memory. Honest cardinality is
// tiny (~35 UNL validators plus a short non-UNL tail), so these caps sit far above real traffic.
const MAX_PENDING = 1024;
const MAX_BACKOFF_KEYS = 4096;

/** Deduplicated, rate-limited public manifest RPC backfill for unresolved signing keys. */
export class ManifestBackfillQueue implements Component {
    readonly name = 'manifest-backfill';
    private readonly opts: ManifestBackfillQueueOptions;
    private readonly fetchManifest: ManifestFetcher;
    private readonly pending: ValidatorSigningPublicKey[] = [];
    private readonly pendingKeys = new Set<string>();
    private readonly inFlightKeys = new Set<string>();
    private readonly backoffByKey = new Map<string, KeyBackoffState>();
    private timer?: NodeJS.Timeout | undefined;
    private current?: Promise<void> | undefined;
    private running = false;
    private inFlight = false;
    // Completion instant of the most recent fetch. The rate limit is a promise to upstream RPCs, not an
    // internal batching detail, so the spacing between fetches must survive the queue draining empty:
    // without a durable record, a sustained drip of one key at a time (the adversarial flood of one
    // unique signing key per relayed validation, and cold-cache startup) would refill an empty queue and
    // fetch back-to-back with zero spacing.
    private lastFetchCompletedAtMs?: number | undefined;

    constructor(opts: ManifestBackfillQueueOptions) {
        this.opts = opts;
        this.fetchManifest = opts.fetchManifest ?? fetchManifestRpc;
    }

    /**
     * Accept a key into a new attempt window. Returns false when the key is already pending or in
     * flight, or its per-key backoff window has not yet expired. With no configured RPC urls there
     * is nowhere to fetch from, so the window bookkeeping still runs (counted as a failed attempt)
     * but no queue item is created.
     */
    enqueue(signingKey: ValidatorSigningPublicKey): boolean {
        const key = signingKey as string;
        if (this.pendingKeys.has(key) || this.inFlightKeys.has(key) || !this.windowOpen(key)) {
            return false;
        }
        if (this.opts.rpcUrls.length === 0) {
            this.recordFailure(key);
            return true;
        }
        // A full pending list means a flood is outrunning the drain rate. Reject silently without
        // burning a backoff window: the key was never attempted, so attribution.ts treats the false
        // return as a clean silent reject with no diagnostic.
        if (this.pendingKeys.size >= MAX_PENDING) {
            return false;
        }
        this.pendingKeys.add(key);
        this.pending.push(signingKey);
        this.schedule(0);
        return true;
    }

    async start(): Promise<void> {
        this.running = true;
        if (this.pending.length > 0) {
            this.schedule(0);
        }
    }

    async stop(): Promise<void> {
        this.running = false;
        if (this.timer) {
            clearTimeout(this.timer);
            this.timer = undefined;
        }
        // An in-flight fetch may still enqueue a changelog manifest fact. This component stops
        // before the writer drains, so wait for it here or the fact would land in a drained writer
        // and be lost silently (mirrors StreamSupervisor awaiting its in-flight attempts).
        await this.current;
    }

    private schedule(delayMs: number): void {
        if (!this.running || this.timer !== undefined || this.inFlight) {
            return;
        }
        // Floor every scheduling path at the inter-fetch spacing measured from the last fetch's
        // completion. The zero-delay enqueue and start paths must not bypass the rate limit just because
        // the queue emptied between keys; the in-drain path already asks for minIntervalMs, and since the
        // spacing can never exceed it right after a fetch, the max leaves that path unchanged.
        this.timer = setTimeout(() => {
            this.timer = undefined;
            this.current = this.runOnce();
        }, Math.max(delayMs, this.spacingDelayMs()));
    }

    // Remaining wait before another fetch is allowed to start, given when the last one finished. Zero
    // before any fetch has completed, so cold startup fetches its first key immediately.
    private spacingDelayMs(): number {
        if (this.lastFetchCompletedAtMs === undefined) {
            return 0;
        }
        const elapsedMs = this.opts.now().getTime() - this.lastFetchCompletedAtMs;
        return Math.max(0, this.opts.minIntervalMs - elapsedMs);
    }

    private async runOnce(): Promise<void> {
        if (!this.running || this.inFlight) {
            return;
        }
        const signingKey = this.pending.shift();
        if (signingKey === undefined) {
            return;
        }
        const key = signingKey as string;
        this.pendingKeys.delete(key);
        this.inFlightKeys.add(key);
        this.inFlight = true;
        try {
            const manifest = await this.fetchFromAny(signingKey);
            if (manifest === null) {
                this.recordFailure(key);
            } else {
                this.persistDecodedManifest(key, manifest);
            }
        } finally {
            this.inFlightKeys.delete(key);
            this.inFlight = false;
            // Record completion so the spacing outlives an empty queue: the next fetch is bounded from
            // here whether it is chained by the in-drain reschedule or triggered by a later enqueue.
            this.lastFetchCompletedAtMs = this.opts.now().getTime();
            if (this.pending.length > 0) {
                this.schedule(this.opts.minIntervalMs);
            }
        }
    }

    private async fetchFromAny(signingKey: ValidatorSigningPublicKey): Promise<DecodedManifestObservation | null> {
        for (const url of this.opts.rpcUrls) {
            const result = await this.fetchManifest({
                url,
                publicKey: signingKey,
                timeoutMs: this.opts.timeoutMs,
            });
            if (!Result.isError(result)) {
                return result.value;
            }
            this.opts.logger.warn(
                { module: 'manifest-backfill', data: { url, signingKey, reason: result.error.reason } },
                'manifest RPC backfill failed',
            );
        }
        return null;
    }

    private windowOpen(key: string): boolean {
        const state = this.backoffByKey.get(key);
        return state === undefined || this.opts.now().getTime() >= state.nextAllowedAtMs;
    }

    // First window is minIntervalMs, doubling on each consecutive failure and capped at
    // MAX_BACKOFF_MS. An unresolvable key is low-value, so it must not be retried at a flat rate.
    private recordFailure(key: string): void {
        const state = this.backoffByKey.get(key);
        const intervalMs =
            state === undefined ? this.opts.minIntervalMs : Math.min(state.intervalMs * 2, MAX_BACKOFF_MS);
        // Delete-then-set refreshes recency: Map preserves insertion order, so re-setting moves the key
        // to the end and keeps the oldest entry at the front for eviction.
        this.backoffByKey.delete(key);
        this.backoffByKey.set(key, { intervalMs, nextAllowedAtMs: this.opts.now().getTime() + intervalMs });
        if (this.backoffByKey.size > MAX_BACKOFF_KEYS) {
            // Flood eviction: drop the oldest entry. Evicting a live-window key just makes it retriable
            // early, an acceptable degradation under a hostile unique-key flood.
            const oldest = this.backoffByKey.keys().next().value;
            if (oldest !== undefined) {
                this.backoffByKey.delete(oldest);
            }
        }
    }

    private recordSuccess(key: string): void {
        this.backoffByKey.delete(key);
    }

    private persistDecodedManifest(key: string, decoded: DecodedManifestObservation): void {
        const observedAt = this.opts.now();
        const manifest = {
            masterKey: decoded.masterKey,
            seq: decoded.seq,
            observedAt,
            signingKey: decoded.signingKey,
            domain: decoded.domain,
            revoked: decoded.revoked,
            manifestHex: decoded.manifestHex,
        };
        try {
            // The shared accept-then-warm helper enqueues before the cache mutation: a
            // WriterQueueFullError skips applyManifest, so the cache never attributes validations to a
            // mapping the writer never accepted.
            enqueueFactThenWarmCache(this.opts.writer, this.opts.cache, {
                table: 'manifest',
                payload: manifest,
            });
            this.recordSuccess(key);
        } catch (error: unknown) {
            // Writer saturated (WriterQueueFullError): apply the per-key backoff as a soft failure so the
            // RPC pool is not re-fetched every cycle while the writer drains. This is not a hard give-up:
            // the key stays eligible once the backoff window expires, exactly like a failed fetch.
            this.recordFailure(key);
            this.opts.logger.error(
                { module: 'manifest-backfill', err: error, data: { signingKey: key } },
                'manifest backfill persist failed',
            );
        }
    }
}
