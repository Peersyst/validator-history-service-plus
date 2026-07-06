import { endpointObservationReplaces } from '@vhs-plus/domain';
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
        applyCrawlSnapshot(candidates) {
            // Dedupe the incoming snapshot by node key: a direct crawl IP wins over a listed IP,
            // and the latest sighting wins within the same source strength.
            const incoming = new Map<string, StreamEndpointCandidate>();
            for (const candidate of candidates) {
                const existing = incoming.get(candidate.nodePublicKey);
                if (
                    existing !== undefined &&
                    !endpointObservationReplaces(
                        { direct: existing.source === 'direct' },
                        { direct: candidate.source === 'direct' },
                    )
                ) {
                    continue;
                }
                incoming.set(candidate.nodePublicKey, candidate);
            }

            for (const [key, candidate] of incoming) {
                entries.set(key, { candidate, misses: 0 });
            }
            for (const [key, entry] of entries) {
                if (incoming.has(key)) {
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
