import {
    classifyManifestSequence,
    parseValidatorMasterPublicKey,
    parseValidatorSigningPublicKey,
    Result,
    type ManifestObservation,
} from '@vhs-plus/domain';
import { IdentityIngestionEventReason, type Fact } from '@vhs-plus/facts';
import { decodeValidatorManifest, normalizeStreamManifest, type RawManifestMessage } from '@vhs-plus/xrpl';
import {
    identityIngestionDiscarded,
    MANIFEST_RECEIVED_STREAM_TYPE,
    networkMismatched,
    reject,
    type RejectionContext,
} from './diagnostics.ts';

export interface ManifestFactContext extends RejectionContext {
    readonly expectedNetworkId: number | null;
}

export function manifestToFacts(raw: RawManifestMessage, ctx: ManifestFactContext): readonly Fact[] {
    if (networkMismatched(raw.networkId, ctx.expectedNetworkId)) {
        return [reject(ctx, MANIFEST_RECEIVED_STREAM_TYPE, 'network_id_mismatch')];
    }

    let manifestObservation: ManifestObservation;
    if (raw.kind === 'blob') {
        const decoded = decodeValidatorManifest(raw.manifest);
        if (Result.isError(decoded)) {
            return [reject(ctx, MANIFEST_RECEIVED_STREAM_TYPE, decoded.error.reason)];
        }
        // The signature-verified blob is authoritative: persist the manifest keyed by the VERIFIED
        // master and ignore the untrusted wire master_key claim, so a lying relayer cannot suppress a
        // legitimate manifest by attaching a wrong master_key. Only a blob that fails to verify is
        // rejected (handled above). A valid-but-divergent wire claim only feeds a low-severity mismatch
        // diagnostic. The manifest fact is still emitted under the verified key.
        // The converter never mutates signing-key attribution: the supervisor applies the manifest to the
        // cache only after the writer accepts the fact, and only when the explicit evidence discriminator
        // marks it as signature-verified. Unverified relayed claims must not poison attribution.
        manifestObservation = { ...decoded.value, observedAt: ctx.arrivalTime };
        const facts: Fact[] = [{ table: 'manifest', payload: manifestObservation }];
        const claimedMaster = raw.masterKey === null ? null : parseValidatorMasterPublicKey(raw.masterKey);
        if (
            claimedMaster !== null &&
            !Result.isError(claimedMaster) &&
            claimedMaster.value !== decoded.value.masterKey
        ) {
            facts.push(
                identityIngestionDiscarded(ctx, {
                    streamType: MANIFEST_RECEIVED_STREAM_TYPE,
                    masterKey: claimedMaster.value,
                    reason: IdentityIngestionEventReason.manifestMasterMismatch,
                    message: 'stream manifest wire master_key mismatch',
                }),
            );
        }
        const claimedSigningKey = raw.signingKey === null ? null : parseValidatorSigningPublicKey(raw.signingKey);
        const claimMismatch =
            (raw.seq !== null && raw.seq !== decoded.value.seq) ||
            (claimedSigningKey !== null &&
                !Result.isError(claimedSigningKey) &&
                claimedSigningKey.value !== decoded.value.signingKey) ||
            (raw.domain !== null && raw.domain !== decoded.value.domain);
        if (claimMismatch) {
            facts.push(
                identityIngestionDiscarded(ctx, {
                    streamType: MANIFEST_RECEIVED_STREAM_TYPE,
                    masterKey: decoded.value.masterKey,
                    reason: IdentityIngestionEventReason.manifestClaimMismatch,
                    message: 'stream manifest outer claim mismatch',
                }),
            );
        }
        return facts;
    }

    const normalized = normalizeStreamManifest(raw);
    if (Result.isError(normalized)) {
        return [reject(ctx, MANIFEST_RECEIVED_STREAM_TYPE, 'invalid_manifest')];
    }
    const masterKey = parseValidatorMasterPublicKey(normalized.value.masterKey);
    if (Result.isError(masterKey)) {
        return [reject(ctx, MANIFEST_RECEIVED_STREAM_TYPE, 'invalid_master_key')];
    }
    let signingKey = null;
    if (normalized.value.signingKey !== null) {
        const parsed = parseValidatorSigningPublicKey(normalized.value.signingKey);
        if (Result.isError(parsed)) {
            return [reject(ctx, MANIFEST_RECEIVED_STREAM_TYPE, 'invalid_signing_key')];
        }
        signingKey = parsed.value;
    }
    // seq arrives branded from the wire parser (the single owner of the UInt32 rule and the invalid_seq
    // rejection), so it is used directly with no converter-side re-parse.
    const sequence = classifyManifestSequence(normalized.value.sequence);
    const claim = {
        evidence: 'claim' as const,
        masterKey: masterKey.value,
        observedAt: ctx.arrivalTime,
        domain: normalized.value.domain,
    };
    manifestObservation = sequence.revoked
        ? { ...claim, seq: sequence.seq, signingKey: null, revoked: true }
        : { ...claim, seq: sequence.seq, signingKey, revoked: false };
    return [{ table: 'manifest', payload: manifestObservation }];
}
