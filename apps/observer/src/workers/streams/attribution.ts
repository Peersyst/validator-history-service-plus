import { parseValidatorMasterPublicKey, Result, type ValidatorMasterPublicKey } from '@vhs-plus/domain';
import type { RawValidationMessage } from '@vhs-plus/xrpl';
import type { ValidationManifestEvidence } from './identity.ts';

/**
 * The validator identity attribution policy: maps a validation's transient signing key to the
 * canonical validator master key it belongs to, under a strict evidence precedence where verified
 * evidence always outranks the unverified wire claim.
 *
 *   1. the signature-verified signing-key cache (a master learned from a verified manifest),
 *   2. a signature-verified manifest carried on this validation whose signing key matches it,
 *   3. the validation public key itself when `master_key` is absent or explicitly matches it.
 *
 * A distinct wire `master_key` without verified evidence remains unresolved. This function is pure and
 * IO-free: the streams worker owns backfill, diagnostics, and dedup release for unresolved decisions.
 * This maps signing key to validator master only; node identity is never involved.
 */
export type AttributionDecision =
    | {
          readonly kind: 'accepted';
          readonly masterKey: ValidatorMasterPublicKey;
          readonly mismatch: { readonly claimedMasterKey: ValidatorMasterPublicKey } | null;
      }
    | { readonly kind: 'unresolved' }
    | { readonly kind: 'rejected'; readonly reason: 'invalid_master_key' };

/** Decide the canonical master key using only signature-verified identity evidence or a self-signed key. */
export function resolveValidatorMasterKey(
    raw: RawValidationMessage,
    validationManifest: ValidationManifestEvidence,
    cachedMasterKey: ValidatorMasterPublicKey | null,
): AttributionDecision {
    // Verified manifest evidence outranks relayed claims: when the signature-verified cache maps this
    // signing key, attribution always uses the cached master. The wire master_key is only an unverified
    // relayer claim, so it cannot establish a distinct signing-key relationship on its own.
    if (cachedMasterKey !== null) {
        return acceptWithVerifiedMaster(raw, cachedMasterKey);
    }

    if (validationManifest.kind === 'verified' && validationManifest.manifest.signingKey === raw.validationPublicKey) {
        return acceptWithVerifiedMaster(raw, validationManifest.manifest.masterKey);
    }

    if (raw.masterKey !== null) {
        const masterKey = parseValidatorMasterPublicKey(raw.masterKey);
        if (Result.isError(masterKey)) {
            return { kind: 'rejected', reason: 'invalid_master_key' };
        }
        const validationMasterKey = validationPublicKeyAsMasterKey(raw);
        if (validationMasterKey === masterKey.value) {
            return { kind: 'accepted', masterKey: masterKey.value, mismatch: null };
        }

        return { kind: 'unresolved' };
    }

    return { kind: 'accepted', masterKey: validationPublicKeyAsMasterKey(raw), mismatch: null };
}

function validationPublicKeyAsMasterKey(raw: RawValidationMessage): ValidatorMasterPublicKey {
    const masterKey = parseValidatorMasterPublicKey(raw.validationPublicKey);
    if (Result.isError(masterKey)) {
        throw new Error('parsed validation public key failed validator master key parse');
    }
    return masterKey.value;
}

// Attribute to the master proven by verified evidence (the signing-key cache or a verified manifest).
// A valid wire master_key that diverges from it only feeds the post-dedup mismatch diagnostic, never
// the attribution; a null, invalid, or matching claim yields a clean accept. Shared by the cache and
// manifest branches so the "verified evidence wins, the claim only annotates" rule cannot diverge
// between them.
function acceptWithVerifiedMaster(
    raw: RawValidationMessage,
    verifiedMasterKey: ValidatorMasterPublicKey,
): AttributionDecision {
    if (raw.masterKey !== null) {
        const claimed = parseValidatorMasterPublicKey(raw.masterKey);
        if (!Result.isError(claimed) && claimed.value !== verifiedMasterKey) {
            return {
                kind: 'accepted',
                masterKey: verifiedMasterKey,
                mismatch: { claimedMasterKey: claimed.value },
            };
        }
    }
    return { kind: 'accepted', masterKey: verifiedMasterKey, mismatch: null };
}
