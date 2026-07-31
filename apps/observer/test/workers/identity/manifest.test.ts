import { afterEach, describe, expect, it, jest } from '@jest/globals';
import {
    classifyManifestSequence,
    parseManifestSequence,
    parseValidatorMasterPublicKey,
    parseValidatorSigningPublicKey,
    Result,
    type DecodedManifestObservation,
    type ValidatorSigningPublicKey,
} from '@vhs-plus/domain';
import { ManifestRpcError } from '@vhs-plus/xrpl';
import type { Fact } from '@vhs-plus/facts';
import type { Logger } from '../../../src/runtime/logger.ts';
import { ManifestBackfillQueue, type ManifestFetcher } from '../../../src/workers/identity/manifest.ts';
import { SigningKeyResolverCache } from '../../../src/workers/identity/signing-key.ts';
import { WriterQueueFullError } from '../../../src/writer/writer.ts';
import { silentLogger } from '../../support/logger.ts';

const masterKeyValue = 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf';
const signingKeyValue = 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc';
const secondSigningKeyValue = 'n94a894ARPe5RdcaRgdMBB9gG9ukS5mqsd7q2oNmC1NKqtZqEJnb';

function signingKey(): ValidatorSigningPublicKey {
    const parsed = parseValidatorSigningPublicKey(signingKeyValue);
    if (Result.isError(parsed)) {
        throw parsed.error;
    }
    return parsed.value;
}

function secondSigningKey(): ValidatorSigningPublicKey {
    const parsed = parseValidatorSigningPublicKey(secondSigningKeyValue);
    if (Result.isError(parsed)) {
        throw parsed.error;
    }
    return parsed.value;
}

// The queue keys opaquely on the string form (Set/array/Map membership), so a unique opaque value
// exercises the flood memory bounds exactly like a codec-valid key would. Thousands are minted in a
// loop rather than parsed, which is what a hostile unique-key flood looks like.
function floodKey(i: number): ValidatorSigningPublicKey {
    return `n-flood-${i}` as ValidatorSigningPublicKey;
}

function decodedManifest(): DecodedManifestObservation {
    const masterKey = parseValidatorMasterPublicKey(masterKeyValue);
    const signing = parseValidatorSigningPublicKey(signingKeyValue);
    const seq = parseManifestSequence(7);
    if (Result.isError(masterKey) || Result.isError(signing) || Result.isError(seq)) {
        throw new Error('invalid test keys');
    }
    const classified = classifyManifestSequence(seq.value);
    if (classified.revoked) {
        throw new Error('active manifest test sequence was classified as revoked');
    }
    return {
        evidence: 'verified',
        masterKey: masterKey.value,
        seq: classified.seq,
        signingKey: signing.value,
        domain: 'example.com',
        revoked: false,
        manifestHex: 'ABCD',
    };
}

function createQueue(args: {
    readonly fetchManifest: ManifestFetcher;
    readonly now: () => Date;
    readonly minIntervalMs?: number;
    readonly rpcUrls?: readonly string[];
    readonly logger?: Logger;
}) {
    const facts: Fact[] = [];
    const cache = new SigningKeyResolverCache();
    const queue = new ManifestBackfillQueue({
        rpcUrls: args.rpcUrls ?? ['https://s1.example.test', 'https://s2.example.test'],
        minIntervalMs: args.minIntervalMs ?? 1_000,
        timeoutMs: 10,
        writer: { enqueue: (fact) => facts.push(fact) },
        cache,
        logger: args.logger ?? silentLogger,
        now: args.now,
        fetchManifest: args.fetchManifest,
    });
    return { cache, facts, queue };
}

afterEach(() => {
    jest.useRealTimers();
});

describe('ManifestBackfillQueue', () => {
    it('exposes a one-argument worker fetch contract', () => {
        const argumentCount: 1 = 1 as Parameters<ManifestFetcher>['length'];

        expect(argumentCount).toBe(1);
    });

    it('accepts a key into a new attempt window, then rejects it while it is queued', async () => {
        jest.useFakeTimers();
        const calls: string[] = [];
        const fetchManifest: ManifestFetcher = async (args) => {
            calls.push(args.publicKey);
            return Result.err(new ManifestRpcError('manifest_rpc_failed', 'boom'));
        };
        const { queue } = createQueue({ fetchManifest, now: () => new Date(0) });

        await queue.start();
        expect(queue.enqueue(signingKey())).toBe(true);
        expect(queue.enqueue(signingKey())).toBe(false);
        await jest.runOnlyPendingTimersAsync();

        expect(calls).toEqual([signingKeyValue, signingKeyValue]);
        await queue.stop();
    });

    it('doubles the per-key backoff window after each consecutive failed attempt', async () => {
        jest.useFakeTimers();
        let nowMs = 0;
        const calls: string[] = [];
        const fetchManifest: ManifestFetcher = async (args) => {
            calls.push(args.url);
            return Result.err(new ManifestRpcError('manifest_rpc_failed', 'boom'));
        };
        const { queue } = createQueue({ fetchManifest, now: () => new Date(nowMs) });

        await queue.start();
        expect(queue.enqueue(signingKey())).toBe(true); // first window: minIntervalMs (1_000ms)
        await jest.runOnlyPendingTimersAsync();

        expect(queue.enqueue(signingKey())).toBe(false);
        nowMs = 999;
        expect(queue.enqueue(signingKey())).toBe(false);
        nowMs = 1_000;
        expect(queue.enqueue(signingKey())).toBe(true); // second window doubles to 2_000ms
        await jest.runOnlyPendingTimersAsync();

        nowMs = 2_999;
        expect(queue.enqueue(signingKey())).toBe(false);
        nowMs = 3_000;
        expect(queue.enqueue(signingKey())).toBe(true);
        await jest.runOnlyPendingTimersAsync();

        expect(calls).toHaveLength(6);
        await queue.stop();
    });

    it('caps the per-key backoff window at 10 minutes', async () => {
        jest.useFakeTimers();
        let nowMs = 0;
        const fetchManifest: ManifestFetcher = async () =>
            Result.err(new ManifestRpcError('manifest_rpc_failed', 'boom'));
        const { queue } = createQueue({
            fetchManifest,
            now: () => new Date(nowMs),
            minIntervalMs: 400_000,
            rpcUrls: ['https://s1.example.test'],
        });

        await queue.start();
        expect(queue.enqueue(signingKey())).toBe(true); // window: 400_000ms
        await jest.runOnlyPendingTimersAsync();

        nowMs = 400_000;
        expect(queue.enqueue(signingKey())).toBe(true); // would double to 800_000ms, capped at 600_000ms
        await jest.runOnlyPendingTimersAsync();

        nowMs = 400_000 + 599_999;
        expect(queue.enqueue(signingKey())).toBe(false);
        nowMs = 400_000 + 600_000;
        expect(queue.enqueue(signingKey())).toBe(true);
        await queue.stop();
    });

    it('resets the per-key backoff after a successful fetch and persist', async () => {
        jest.useFakeTimers();
        let nowMs = 0;
        let succeed = false;
        const fetchManifest: ManifestFetcher = async () =>
            succeed ? Result.ok(decodedManifest()) : Result.err(new ManifestRpcError('manifest_rpc_failed', 'boom'));
        const { queue } = createQueue({ fetchManifest, now: () => new Date(nowMs) });

        await queue.start();
        expect(queue.enqueue(signingKey())).toBe(true); // fails: window opens to 1_000ms
        await jest.runOnlyPendingTimersAsync();

        nowMs = 1_000;
        succeed = true;
        expect(queue.enqueue(signingKey())).toBe(true); // succeeds: backoff cleared
        await jest.runOnlyPendingTimersAsync();

        expect(queue.enqueue(signingKey())).toBe(true); // no wait required immediately after success
        await queue.stop();
    });

    it('does window bookkeeping and returns booleans without fetching when no rpc urls are configured', async () => {
        let nowMs = 0;
        const fetchManifest: ManifestFetcher = async () => {
            throw new Error('must not fetch with no configured rpc urls');
        };
        const { facts, queue } = createQueue({ fetchManifest, now: () => new Date(nowMs), rpcUrls: [] });

        expect(queue.enqueue(signingKey())).toBe(true);
        expect(queue.enqueue(signingKey())).toBe(false); // still inside the window: no fetch happened
        nowMs = 1_000;
        expect(queue.enqueue(signingKey())).toBe(true);

        expect(facts).toHaveLength(0);
    });

    it('stop waits for an in-flight fetch so an accepted manifest still reaches the writer', async () => {
        jest.useFakeTimers();
        let resolveFetch: (() => void) | undefined;
        const fetchManifest: ManifestFetcher = async () =>
            new Promise((resolve) => {
                resolveFetch = () => resolve(Result.ok(decodedManifest()));
            });
        const { facts, queue } = createQueue({ fetchManifest, now: () => new Date(0) });

        await queue.start();
        expect(queue.enqueue(signingKey())).toBe(true);
        await jest.advanceTimersByTimeAsync(0); // enter runOnce: the fetch is now in flight
        expect(resolveFetch).toBeDefined();

        // The component stops before the writer drains, so by the time stop() resolves any
        // accepted manifest changelog fact must already be enqueued.
        let factsWhenStopResolved = -1;
        const stopped = queue.stop().then(() => {
            factsWhenStopResolved = facts.length;
        });
        resolveFetch?.();
        await stopped;

        expect(factsWhenStopResolved).toBe(1);
    });

    it('propagates shutdown abort and suppresses a successful result that arrives after cancellation', async () => {
        jest.useFakeTimers();
        const controller = new AbortController();
        let seenSignal: AbortSignal | undefined;
        let resolveFetch: (() => void) | undefined;
        let warnings = 0;
        let errors = 0;
        const logger: Logger = {
            ...silentLogger,
            warn: () => {
                warnings++;
            },
            error: () => {
                errors++;
            },
        };
        const fetchManifest: ManifestFetcher = async (args) => {
            seenSignal = args.signal;
            return new Promise((resolve) => {
                resolveFetch = () => resolve(Result.ok(decodedManifest()));
            });
        };
        const { cache, facts, queue } = createQueue({ fetchManifest, logger, now: () => new Date(0) });

        await queue.start();
        expect(queue.enqueue(signingKey())).toBe(true);
        await jest.advanceTimersByTimeAsync(0);
        const stopped = queue.stop({ signal: controller.signal });
        controller.abort(new Error('shutdown deadline'));

        expect(seenSignal?.aborted).toBe(true);
        resolveFetch?.();
        await stopped;

        expect(facts).toHaveLength(0);
        expect(cache.resolve(signingKey())).toBeNull();
        expect(warnings).toBe(0);
        expect(errors).toBe(0);
        expect(queue.enqueue(secondSigningKey())).toBe(false);
    });

    it('owns an abort rejection and does not try the next RPC endpoint or log it as a failure', async () => {
        jest.useFakeTimers();
        const controller = new AbortController();
        const urls: string[] = [];
        let warnings = 0;
        let errors = 0;
        const logger: Logger = {
            ...silentLogger,
            warn: () => {
                warnings++;
            },
            error: () => {
                errors++;
            },
        };
        const fetchManifest: ManifestFetcher = async (args) => {
            urls.push(args.url);
            return new Promise((_resolve, reject) => {
                args.signal?.addEventListener('abort', () => reject(new Error('fetch aborted')), { once: true });
            });
        };
        const { queue } = createQueue({ fetchManifest, logger, now: () => new Date(0) });

        await queue.start();
        expect(queue.enqueue(signingKey())).toBe(true);
        await jest.advanceTimersByTimeAsync(0);
        const stopped = queue.stop({ signal: controller.signal });
        controller.abort();

        await expect(stopped).resolves.toBeUndefined();
        expect(urls).toEqual(['https://s1.example.test']);
        expect(warnings).toBe(0);
        expect(errors).toBe(0);
    });

    it('persists a successful manifest and warms the cache', async () => {
        jest.useFakeTimers();
        const fetchManifest: ManifestFetcher = async () => Result.ok(decodedManifest());
        const { cache, facts, queue } = createQueue({ fetchManifest, now: () => new Date(0) });
        const unresolvedSigningKey = signingKey();

        await queue.start();
        expect(queue.enqueue(unresolvedSigningKey)).toBe(true);
        await jest.runOnlyPendingTimersAsync();

        expect(facts).toHaveLength(1);
        expect(facts[0]).toMatchObject({
            factType: 'manifest',
            payload: {
                manifest: { masterKey: masterKeyValue, signingKey: signingKeyValue },
                reportingNodePublicKey: null,
            },
        });
        expect(cache.resolve(unresolvedSigningKey)?.masterKey).toBe(masterKeyValue);
        await queue.stop();
    });

    it('falls through after failure and logs the failed RPC only as a sanitized origin', async () => {
        jest.useFakeTimers();
        const failingUrl = 'https://user:password@s1.example.test/private?token=secret';
        const succeedingUrl = 'https://s2.example.test';
        const fetchManifest: ManifestFetcher = async (args) =>
            args.url === succeedingUrl
                ? Result.ok(decodedManifest())
                : Result.err(new ManifestRpcError('manifest_rpc_failed', 'boom'));
        const warnings: { data: Record<string, unknown> | undefined; msg: string }[] = [];
        const warnLogger: Logger = {
            debug() {},
            info() {},
            warn: (fields, msg) => warnings.push({ data: fields.data, msg }),
            error() {},
        };
        const facts: Fact[] = [];
        const cache = new SigningKeyResolverCache();
        const queue = new ManifestBackfillQueue({
            rpcUrls: [failingUrl, succeedingUrl],
            minIntervalMs: 1_000,
            timeoutMs: 10,
            writer: { enqueue: (fact) => facts.push(fact) },
            cache,
            logger: warnLogger,
            now: () => new Date(0),
            fetchManifest,
        });
        const unresolvedSigningKey = signingKey();

        await queue.start();
        expect(queue.enqueue(unresolvedSigningKey)).toBe(true);
        await jest.runOnlyPendingTimersAsync();

        // The success on the second url propagated: the manifest fact landed and the cache warmed.
        expect(facts).toHaveLength(1);
        expect(cache.resolve(unresolvedSigningKey)?.masterKey).toBe(masterKeyValue);
        // Exactly one warn identifies the failed first origin (the succeeding url must not warn).
        expect(warnings).toHaveLength(1);
        expect(warnings[0]?.msg).toBe('manifest RPC backfill failed');
        expect(warnings[0]?.data).toMatchObject({ endpoint: 'https://s1.example.test' });
        expect(JSON.stringify(warnings)).not.toMatch(/password|token=secret/);
        await queue.stop();
    });

    it('spaces the second pending key by the min interval before it fetches', async () => {
        jest.useFakeTimers();
        const minIntervalMs = 5_000;
        const fetched: string[] = [];
        const fetchManifest: ManifestFetcher = async (args) => {
            fetched.push(args.publicKey);
            return Result.err(new ManifestRpcError('manifest_rpc_failed', 'boom'));
        };
        // A single rpc url keeps one fetch per key, so `fetched` tracks key-level attempts directly.
        const { queue } = createQueue({
            fetchManifest,
            now: () => new Date(0),
            minIntervalMs,
            rpcUrls: ['https://s1.example.test'],
        });

        await queue.start();
        expect(queue.enqueue(signingKey())).toBe(true);
        expect(queue.enqueue(secondSigningKey())).toBe(true);

        // The first key runs on the zero-delay schedule.
        await jest.advanceTimersByTimeAsync(0);
        expect(fetched).toEqual([signingKeyValue]);

        // The second key is chained minIntervalMs behind the first: it must not fetch early.
        await jest.advanceTimersByTimeAsync(minIntervalMs - 1);
        expect(fetched).toEqual([signingKeyValue]);

        await jest.advanceTimersByTimeAsync(1);
        expect(fetched).toEqual([signingKeyValue, secondSigningKeyValue]);
        await queue.stop();
    });

    it('holds the min interval spacing across an emptied queue so a later key cannot fetch back-to-back', async () => {
        jest.useFakeTimers();
        const minIntervalMs = 5_000;
        let nowMs = 0;
        const fetched: string[] = [];
        const fetchManifest: ManifestFetcher = async (args) => {
            fetched.push(args.publicKey);
            return Result.err(new ManifestRpcError('manifest_rpc_failed', 'boom'));
        };
        const { queue } = createQueue({
            fetchManifest,
            now: () => new Date(nowMs),
            minIntervalMs,
            rpcUrls: ['https://s1.example.test'],
        });

        await queue.start();
        // The first key drains fully and empties the queue: its fetch completes at now = 0.
        expect(queue.enqueue(signingKey())).toBe(true);
        await jest.advanceTimersByTimeAsync(0);
        expect(fetched).toEqual([signingKeyValue]);

        // A second, distinct key arrives inside the interval (2_000ms of 5_000ms elapsed). The rate
        // limit is a promise to the RPC pool, so it must not fetch until the interval has passed since
        // the first fetch completed: 3_000ms of spacing remain.
        nowMs = 2_000;
        expect(queue.enqueue(secondSigningKey())).toBe(true);
        await jest.advanceTimersByTimeAsync(2_999);
        expect(fetched).toEqual([signingKeyValue]);

        // Crossing the boundary releases exactly one spaced fetch.
        await jest.advanceTimersByTimeAsync(1);
        expect(fetched).toEqual([signingKeyValue, secondSigningKeyValue]);
        await queue.stop();
    });

    it('fetches a later key immediately when the min interval has already elapsed since the last fetch', async () => {
        jest.useFakeTimers();
        const minIntervalMs = 5_000;
        let nowMs = 0;
        const fetched: string[] = [];
        const fetchManifest: ManifestFetcher = async (args) => {
            fetched.push(args.publicKey);
            return Result.err(new ManifestRpcError('manifest_rpc_failed', 'boom'));
        };
        const { queue } = createQueue({
            fetchManifest,
            now: () => new Date(nowMs),
            minIntervalMs,
            rpcUrls: ['https://s1.example.test'],
        });

        await queue.start();
        expect(queue.enqueue(signingKey())).toBe(true);
        await jest.advanceTimersByTimeAsync(0);
        expect(fetched).toEqual([signingKeyValue]);

        // The interval has fully elapsed since the first fetch completed, so the spacing floor is zero:
        // the second key must fetch without a gratuitous wait.
        nowMs = minIntervalMs + 1;
        expect(queue.enqueue(secondSigningKey())).toBe(true);
        await jest.advanceTimersByTimeAsync(0);
        expect(fetched).toEqual([signingKeyValue, secondSigningKeyValue]);
        await queue.stop();
    });

    it('rejects new keys once the pending cap is reached, without burning a backoff window on the rejected key', async () => {
        jest.useFakeTimers();
        const fetchManifest: ManifestFetcher = async () =>
            Result.err(new ManifestRpcError('manifest_rpc_failed', 'boom'));
        const { queue } = createQueue({ fetchManifest, now: () => new Date(0) });

        await queue.start();
        // Fill the pending list to its cap with unique keys. The drain timer is scheduled but fake
        // timers are not advanced, so nothing drains and the list stays full.
        for (let i = 0; i < 1024; i++) {
            expect(queue.enqueue(floodKey(i))).toBe(true);
        }
        const overflowKey = floodKey(1024);
        expect(queue.enqueue(overflowKey)).toBe(false); // cap reached: rejected without enqueueing

        // Draining one item frees a slot. The overflow key was never attempted, so no backoff window was
        // burned for it: it enqueues cleanly the moment there is room again.
        await jest.advanceTimersByTimeAsync(0);
        expect(queue.enqueue(overflowKey)).toBe(true);

        await queue.stop();
    });

    it('evicts the oldest backoff entry once the backoff map cap is exceeded, freeing that key to retry', () => {
        const fetchManifest: ManifestFetcher = async () => {
            throw new Error('must not fetch with no configured rpc urls');
        };
        // now stays at 0 so every recorded window (nextAllowedAtMs = minIntervalMs) is still closed.
        const { queue } = createQueue({ fetchManifest, now: () => new Date(0), rpcUrls: [] });

        // With no rpc urls, every unique key records a backoff entry. Push one past the cap so the
        // oldest entry is evicted by insertion order.
        for (let i = 0; i <= 4096; i++) {
            expect(queue.enqueue(floodKey(i))).toBe(true);
        }

        // A recent key is still inside its backoff window, so it is not retriable yet.
        expect(queue.enqueue(floodKey(4096))).toBe(false);
        // The oldest key's entry was evicted, so its window is gone: it is immediately retriable again.
        expect(queue.enqueue(floodKey(0))).toBe(true);
    });

    it('applies a cooldown on writer queue-full, suppressing immediate re-fetch without giving up the key', async () => {
        jest.useFakeTimers();
        let nowMs = 0;
        const fetchManifest: ManifestFetcher = async () => Result.ok(decodedManifest());
        const errors: unknown[] = [];
        const throwingLogger: Logger = {
            debug() {},
            info() {},
            warn() {},
            error: (fields) => {
                errors.push(fields.err);
            },
        };
        let enqueueCalls = 0;
        const facts: Fact[] = [];
        const cache = new SigningKeyResolverCache();
        const queue = new ManifestBackfillQueue({
            rpcUrls: ['https://s1.example.test'],
            minIntervalMs: 1_000,
            timeoutMs: 10,
            writer: {
                enqueue: (fact) => {
                    enqueueCalls++;
                    if (enqueueCalls === 1) {
                        throw new WriterQueueFullError({
                            factType: fact.factType,
                            shape: 'changelog',
                            queuedFacts: 10,
                            maxBufferedFacts: 10,
                        });
                    }
                    facts.push(fact);
                },
            },
            cache,
            logger: throwingLogger,
            now: () => new Date(nowMs),
            fetchManifest,
        });
        const unresolvedSigningKey = signingKey();

        await queue.start();
        expect(queue.enqueue(unresolvedSigningKey)).toBe(true);
        await jest.runOnlyPendingTimersAsync();

        expect(errors).toHaveLength(1);
        expect(errors[0]).toBeInstanceOf(WriterQueueFullError);
        expect(cache.resolve(unresolvedSigningKey)).toBeNull();
        expect(facts).toHaveLength(0);

        // Queue-full applied the per-key backoff (soft failure): the key must not re-fetch the RPC pool
        // immediately while the writer is saturated.
        expect(queue.enqueue(unresolvedSigningKey)).toBe(false);

        // The key was not given up: once the cooldown window expires it is eligible again, and this time
        // persistence succeeds.
        nowMs = 1_000;
        expect(queue.enqueue(unresolvedSigningKey)).toBe(true);
        await jest.runOnlyPendingTimersAsync();

        expect(facts).toHaveLength(1);
        expect(cache.resolve(unresolvedSigningKey)?.masterKey).toBe(masterKeyValue);
        await queue.stop();
    });
});
