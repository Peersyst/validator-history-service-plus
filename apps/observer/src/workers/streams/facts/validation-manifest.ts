import { Result, type ValidatorMasterPublicKey } from '@vhs-plus/domain';
import { decodeValidatorManifest, type RawValidationMessage } from '@vhs-plus/xrpl';
import type { ValidationManifestEvidence } from '../identity.ts';

export function decodeValidationManifest(
    raw: RawValidationMessage,
    ctx: { readonly arrivalTime: Date },
    cachedMasterKey: ValidatorMasterPublicKey | null,
): ValidationManifestEvidence {
    if (raw.manifest === null) {
        return { kind: 'none' };
    }
    // O(1) short-circuit ahead of the decode, which runs up to two ~2.5ms signature verifies (see
    // decodeValidatorManifest in packages/xrpl) on EVERY relayed copy that carries a manifest. When the
    // signing-key cache already attributes this validation's signing key, that mapping was warmed only
    // from a signature-verified manifest the write path already accepted, and a signing key belongs to
    // one master, so an attached manifest for the same signing key is at best a replay of accepted
    // evidence and adds nothing. A genuine key rotation arrives under a NEW signing key that misses the
    // cache, so it still decodes and verifies below. This keeps attached-manifest crypto off the same
    // per-window CPU budget the post-dedup validation verify protects.
    if (cachedMasterKey !== null) {
        return { kind: 'none' };
    }
    const decoded = decodeValidatorManifest(raw.manifest);
    if (Result.isError(decoded)) {
        return { kind: 'rejected', reason: decoded.error.reason };
    }
    return { kind: 'verified', manifest: { ...decoded.value, observedAt: ctx.arrivalTime } };
}
