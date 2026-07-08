import { parseValidatorMasterPublicKey, Result, type ValidatorMasterPublicKey } from '@vhs-plus/domain';
import type { Fact } from '@vhs-plus/facts';
import type { RawValidationMessage } from '@vhs-plus/xrpl';
import type { ManifestBackfill, SigningKeyResolver, ValidationManifestEvidence } from './identity.ts';

/**
 * The validator identity attribution policy: maps a validation's transient signing key to the
 * canonical validator master key it belongs to, under a strict evidence precedence where verified
 * evidence always outranks the unverified wire claim.
 *
 *   1. the signature-verified signing-key cache (a master learned from a verified manifest),
 *   2. a signature-verified manifest carried on this validation whose signing key matches it,
 *   3. the validation public key itself as a self-signed fallback when no distinct master claim exists,
 *   4. a distinct unverified wire `master_key`, used only as a fallback when no verified mapping exists yet;
 *      that fallback also warms a manifest backfill so later copies resolve from verified evidence.
 *
 * Pure and IO-free: it decides attribution and which diagnostics to emit, but never persists, never
 * mutates the cache, and never logs on its own. Reject facts are produced through an injected seam so
 * the converter keeps ownership of their shape and warn logging. This maps signing key to validator
 * master only; node identity is never involved.
 */
export type Attribution =
    | {
          readonly kind: 'accepted';
          readonly masterKey: ValidatorMasterPublicKey;
          readonly mismatch: { readonly claimedMasterKey: ValidatorMasterPublicKey } | null;
      }
    | { readonly kind: 'rejected'; readonly facts: readonly Fact[] };

export interface AttributionDeps {
    readonly signingKeys?: SigningKeyResolver | undefined;
    readonly manifestBackfill?: ManifestBackfill | undefined;
    // Emit a validation-stream reject fact for a stable reason. Injected so this policy owns only WHEN
    // and WHY to reject; the converter owns the reject fact shape and its warn log.
    readonly rejectValidation: (reason: string) => Fact;
}

export function resolveValidatorMasterKey(
    raw: RawValidationMessage,
    validationManifest: ValidationManifestEvidence,
    deps: AttributionDeps,
): Attribution {
    // Verified manifest evidence outranks relayed claims: when the signature-verified cache maps this
    // signing key, attribution always uses the cached master. The wire master_key is an unverified
    // relayer claim, used only as a fallback when no verified mapping exists yet.
    const cached = deps.signingKeys?.resolve(raw.validationPublicKey) ?? null;
    if (cached !== null) {
        return acceptWithVerifiedMaster(raw, cached.masterKey);
    }

    if (validationManifest.kind === 'verified' && validationManifest.manifest.signingKey === raw.validationPublicKey) {
        return acceptWithVerifiedMaster(raw, validationManifest.manifest.masterKey);
    }

    if (raw.masterKey !== null) {
        const masterKey = parseValidatorMasterPublicKey(raw.masterKey);
        if (Result.isError(masterKey)) {
            return { kind: 'rejected', facts: [deps.rejectValidation('invalid_master_key')] };
        }
        const validationMasterKey = validationPublicKeyAsMasterKey(raw);
        if (validationMasterKey === masterKey.value) {
            return { kind: 'accepted', masterKey: masterKey.value, mismatch: null };
        }

        // No verified mapping yet and the relayed claim is distinct from the validation key: attribute to
        // the claim (best available evidence) and warm the verified mapping for future validations. The
        // enqueue is silent, no diagnostic here.
        deps.manifestBackfill?.enqueue(raw.validationPublicKey);
        return { kind: 'accepted', masterKey: masterKey.value, mismatch: null };
    }

    // With no verified mapping and no wire claim, treat the validation key as a self-signed master key.
    // Public streams commonly omit master_key for this shape, so this stays accepted without a backfill.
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
// manifest branches so the "verified evidence wins, the claim only annotates" invariant cannot diverge
// between them.
function acceptWithVerifiedMaster(raw: RawValidationMessage, verifiedMasterKey: ValidatorMasterPublicKey): Attribution {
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
