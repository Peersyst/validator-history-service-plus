import type { VerifiedManifestObservation } from '@vhs-plus/domain';
import { FactType, type Fact } from '@vhs-plus/facts';

/** The narrow cache interface the accept-then-warm rule needs: apply one accepted manifest. */
export interface ManifestCacheSink {
    applyManifest(manifest: VerifiedManifestObservation): void;
}

interface FactSink {
    enqueue(fact: Fact): void;
}

/**
 * The accept-then-warm rule for the queued-fact paths: the signing-key cache may attribute
 * validations only to a manifest the write path has accepted. The enqueue runs first, so a throwing
 * writer (backpressure) structurally skips the warm and the cache never holds a mapping with no
 * queued evidence. Only an explicitly verified manifest warms the cache. Unverified relayed claims
 * must not poison attribution. Any other fact is enqueued unchanged, so per-fact callers need no manifest
 * special-casing of their own.
 *
 * The same rule has a second, transactional owner: the UNL snapshot path (writeSnapshot in
 * workers/unl/task.ts) warms the cache only after its store write succeeds. Reordering either side
 * breaks the rule, keep both in mind.
 */
export function enqueueFactThenWarmCache(writer: FactSink, cache: ManifestCacheSink, fact: Fact): void {
    writer.enqueue(fact);
    if (fact.factType === FactType.manifest && fact.payload.manifest.evidence === 'verified') {
        cache.applyManifest(fact.payload.manifest);
    }
}
