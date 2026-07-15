import type {
    ValidatorMasterPublicKey,
    ValidatorSigningPublicKey,
    VerifiedManifestObservation,
} from '@vhs-plus/domain';

/**
 * The streams worker's narrow view of the validator-identity subsystem: the interfaces the fact
 * converter reads to attribute a validation to its canonical master key, and the manifest evidence
 * shape they exchange. Held apart from the converter so the attribution policy (attribution.ts) and the
 * converter (facts.ts) can both depend on these contracts without importing each other. Mirrors the per-worker
 * store.ts pattern. This maps signing key to validator master only. Node identity is never involved.
 */

// Read-only by design: the converter never mutates signing-key attribution, so this interface cannot
// express a cache write. The mutation half lives in ManifestCacheSink (identity/accepted-manifest.ts)
// and only the accept-then-warm paths hold it.
export interface SigningKeyResolver {
    resolve(signingKey: ValidatorSigningPublicKey): { readonly masterKey: ValidatorMasterPublicKey } | null;
}

export interface ManifestBackfill {
    // Returns true when the key opened a NEW attempt window (not already pending, not in flight,
    // per-key backoff window expired), false otherwise. An empty rpcUrls config still does the
    // window bookkeeping and returns the same boolean, it just skips fetching.
    enqueue(signingKey: ValidatorSigningPublicKey): boolean;
}

export type ValidationManifestEvidence =
    | { readonly kind: 'none' }
    | { readonly kind: 'verified'; readonly manifest: VerifiedManifestObservation }
    | { readonly kind: 'rejected'; readonly reason: string };
