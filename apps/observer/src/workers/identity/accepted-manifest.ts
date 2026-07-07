import type { ManifestObservation } from '@vhs-plus/domain';
import type { Fact } from '@vhs-plus/facts';

/** The narrow cache seam the accept-then-warm rule needs: apply one accepted manifest. */
export interface ManifestCacheSink {
    applyManifest(manifest: ManifestObservation): void;
}

interface FactSink {
    enqueue(fact: Fact): void;
}

/**
 * The accept-then-warm rule for the queued-fact paths: the signing-key cache may attribute
 * validations only to a manifest the write path has accepted. The enqueue runs first, so a throwing
 * writer (backpressure) structurally skips the warm and the cache never holds a mapping with no
 * queued evidence. Only a manifest fact carrying a non-null manifestHex warms the cache: the hex
 * marks it as decoded from a signature-verified blob, and unverified relayed claims must not poison
 * attribution. Any other fact is enqueued unchanged, so per-fact callers need no manifest
 * special-casing of their own.
 *
 * The same invariant has a second, transactional owner: the UNL snapshot path (writeSnapshot in
 * workers/unl/task.ts) warms the cache only after its store write succeeds. Reordering either side
 * breaks the invariant, keep both in mind.
 */
export function enqueueFactThenWarmCache(writer: FactSink, cache: ManifestCacheSink, fact: Fact): void {
    writer.enqueue(fact);
    if (fact.table === 'manifest' && fact.payload.manifestHex !== null) {
        cache.applyManifest(fact.payload);
    }
}
