import { nodePublicKeyToString } from '@vhs-plus/domain';
import type { CrawlData } from '@vhs-plus/xrpl';

// Listed-only key admission. Public hubs list a steady stream of ephemeral node identities minted
// per-connection by transient P2P tools (crawlers, scrapers, other observers). Interning each one
// would grow the forever `node` anchor table without bound and inflate every node census. A real
// node keeps one identity across restarts and is listed continuously, so requiring a second
// sighting (a later crawl, or two independent sources in one crawl) admits it one crawl cycle late
// and rejects one-shot identities entirely. Direct nodes are first-hand evidence and admit
// immediately. The observer's own probe identity is never a network node and is always dropped.

/** Dependencies for one gate instance. The loader seeds already-interned keys once, lazily. */
export interface ListedKeyGateDeps {
    /**
     * Keys already anchored in the DB. Seeding them keeps a restart from deferring long-known
     * listed-only keys, which would close and reopen their open peer-listing intervals.
     */
    readonly loadKnownNodeKeys: () => Promise<readonly string[]>;
    /** The observer's own identities (probe handshake key). Never admitted, never listed. */
    readonly ownNodeKeys: readonly string[];
    readonly now: () => Date;
    /** How long an unconfirmed first sighting stays staged before it is forgotten. */
    readonly stagingTtlMs: number;
}

/** One crawl's data after admission filtering, with counts for the worker's log line. */
export interface GatedCrawlData {
    readonly data: CrawlData;
    /** Unique listed-only keys seen this crawl and staged instead of admitted. */
    readonly deferredKeys: number;
    /** Unique sightings of the observer's own keys dropped from this crawl. */
    readonly droppedOwnKeys: number;
}

export interface ListedKeyGate {
    filterCrawlData(data: CrawlData): Promise<GatedCrawlData>;
}

export function createListedKeyGate(deps: ListedKeyGateDeps): ListedKeyGate {
    const own = new Set(deps.ownNodeKeys);
    const admitted = new Set<string>();
    // Staged first sightings: key -> last-seen epoch ms. Bounded by TTL eviction, so a sustained
    // stream of one-shot identities holds only one staging window of entries in memory.
    const staged = new Map<string, number>();
    let seeded = false;

    async function ensureSeeded(): Promise<void> {
        if (seeded) return;
        for (const key of await deps.loadKnownNodeKeys()) {
            admitted.add(key);
        }
        // Only mark seeded after a successful load, so a failed first crawl retries the seed.
        seeded = true;
    }

    async function filterCrawlData(data: CrawlData): Promise<GatedCrawlData> {
        await ensureSeeded();
        const nowMs = deps.now().getTime();
        evictStale(staged, nowMs - deps.stagingTtlMs);

        // Direct keys are first-hand evidence and admit immediately.
        for (const observation of data.observations) {
            if (observation.direct) {
                admitted.add(nodePublicKeyToString(observation.publicKey));
            }
        }

        // Count distinct listing sources per unadmitted listed key, dropping own keys as seen.
        const droppedOwn = new Set<string>();
        const sourcesByKey = new Map<string, Set<string>>();
        for (const snapshot of data.peerListings) {
            const source = nodePublicKeyToString(snapshot.sourceNodePublicKey);
            for (const listed of snapshot.listedNodePublicKeys) {
                const key = nodePublicKeyToString(listed);
                if (own.has(key)) {
                    droppedOwn.add(key);
                    continue;
                }
                if (admitted.has(key)) continue;
                let sources = sourcesByKey.get(key);
                if (!sources) {
                    sources = new Set();
                    sourcesByKey.set(key, sources);
                }
                sources.add(source);
            }
        }

        // A staged entry present before this crawl is an earlier sighting: the key recurred, admit it.
        // Otherwise two independent sources in this crawl corroborate it. A lone first sighting stages.
        let deferred = 0;
        for (const [key, sources] of sourcesByKey) {
            if (staged.has(key) || sources.size >= 2) {
                admitted.add(key);
                staged.delete(key);
            } else {
                staged.set(key, nowMs);
                deferred += 1;
            }
        }

        const keep = (key: string): boolean => !own.has(key) && admitted.has(key);
        const gated: CrawlData = {
            ...data,
            observations: data.observations.filter(
                (o) => o.direct || keep(nodePublicKeyToString(o.publicKey)),
            ),
            peerListings: data.peerListings.map((snapshot) => ({
                ...snapshot,
                listedNodePublicKeys: snapshot.listedNodePublicKeys.filter((key) =>
                    keep(nodePublicKeyToString(key)),
                ),
            })),
            streamCandidates: data.streamCandidates.filter(
                (candidate) => candidate.source === 'direct' || keep(nodePublicKeyToString(candidate.nodePublicKey)),
            ),
        };
        return { data: gated, deferredKeys: deferred, droppedOwnKeys: droppedOwn.size };
    }

    return { filterCrawlData };
}

function evictStale(staged: Map<string, number>, cutoffMs: number): void {
    for (const [key, lastSeenMs] of staged) {
        if (lastSeenMs < cutoffMs) {
            staged.delete(key);
        }
    }
}
