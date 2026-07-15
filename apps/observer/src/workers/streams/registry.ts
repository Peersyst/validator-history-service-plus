import type { StreamEndpointCandidate } from '@vhs-plus/xrpl';

/**
 * In-memory registry of crawl-discovered stream connection candidates. The crawl worker applies only
 * successful crawl snapshots. The stream supervisor reads the current candidate set on each reconcile
 * tick. No IO.
 */
export interface StreamCandidateRegistry {
    applyCrawlSnapshot(candidates: readonly StreamEndpointCandidate[]): void;
    snapshot(): readonly StreamEndpointCandidate[];
}

// A candidate absent from this many consecutive successful snapshots leaves the registry. This
// absorbs partial crawls: one failed hub fetch must not cancel reconnects for the slice of the
// graph it listed.
const MAX_CONSECUTIVE_MISSES = 3;

/** Build the registry, keeping one preferred public IP per node public key. */
export function createStreamCandidateRegistry(): StreamCandidateRegistry {
    const entries = new Map<string, { candidate: StreamEndpointCandidate; misses: number }>();

    return {
        /**
         * Merge one successful crawl snapshot into the registry. Snapshot contract: the snapshot carries at
         * most one candidate per node key. The crawler owns that guarantee: `recordCandidate` already
         * folds observations to one preferred IP per node key through `observationProvenanceReplaces`
         * (direct beats listed, latest wins), so the preference verdict has a single owner upstream and
         * must not be re-applied here. Re-folding would duplicate that policy silently, and a producer
         * that stopped deduplicating would be absorbed instead of noticed, so a duplicate key is a
         * broken contract we fail loudly on. Each present key resets its miss counter and takes the
         * snapshot's value outright (the newest sighting wins). Absent keys age out after
         * MAX_CONSECUTIVE_MISSES so a partial crawl does not evict the slice it failed to list.
         */
        applyCrawlSnapshot(candidates) {
            const present = new Set<string>();
            for (const candidate of candidates) {
                if (present.has(candidate.nodePublicKey)) {
                    throw new Error(
                        `duplicate stream candidate for node key ${candidate.nodePublicKey}: ` +
                            'the crawl producer must fold to one candidate per node key before applying a snapshot',
                    );
                }
                present.add(candidate.nodePublicKey);
                entries.set(candidate.nodePublicKey, { candidate, misses: 0 });
            }
            for (const [key, entry] of entries) {
                if (present.has(key)) {
                    continue;
                }
                entry.misses += 1;
                if (entry.misses >= MAX_CONSECUTIVE_MISSES) {
                    entries.delete(key);
                }
            }
        },

        snapshot() {
            return [...entries.values()].map((entry) => entry.candidate);
        },
    };
}
