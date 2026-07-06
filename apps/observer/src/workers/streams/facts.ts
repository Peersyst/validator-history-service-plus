import {
    flagLedgerIndexForValidation,
    isPreFlagLedgerValidation,
    parseAmendmentId,
    parseLedgerHash,
    parseLedgerIndex,
    parseManifestSequence,
    parseValidatorMasterPublicKey,
    parseValidatorSigningPublicKey,
    parseXrplServerVersion,
    Result,
    validatorMasterPublicKeyToString,
    type AmendmentId,
    type ManifestObservation,
    type ValidatorMasterPublicKey,
    type ValidatorSigningPublicKey,
} from '@vhs-plus/domain';
import {
    IdentityIngestionEventReason,
    makeIdentityIngestionRejectedEvent,
    makeStreamMessageRejectedEvent,
    type Fact,
} from '@vhs-plus/facts';
import {
    decodeValidatorManifest,
    normalizeStreamManifest,
    rippleTimeToDate,
    verifyValidationSignature,
    type RawLedgerClosedMessage,
    type RawManifestMessage,
    type RawValidationMessage,
    type VerifiedValidation,
    type XrplStreamMessage,
    type XrplValidationVerifyError,
} from '@vhs-plus/xrpl';
import type { Logger } from '../../runtime/logger.ts';
import type { ValidationDeduper } from './deduper.ts';
import { VALIDATION_AHEAD_SLACK_LEDGERS } from './ledger-quorum.ts';

const VALIDATION_RECEIVED_STREAM_TYPE = 'validationReceived';
const LEDGER_CLOSED_STREAM_TYPE = 'ledgerClosed';
const MANIFEST_RECEIVED_STREAM_TYPE = 'manifestReceived';

export interface SigningKeyResolver {
    resolve(signingKey: ValidatorSigningPublicKey): { readonly masterKey: ValidatorMasterPublicKey } | null;
    applyManifest(manifest: ManifestObservation): void;
}

// Injectable seam for validation signature verification: real crypto in production (the default),
// a stub in observer tests so they need not carry signed blobs. Verification lives in packages/xrpl,
// the layer that owns wire trust.
export type ValidationVerifier = (raw: RawValidationMessage) => Result<VerifiedValidation, XrplValidationVerifyError>;

export interface ManifestBackfill {
    // Returns true when the key opened a NEW attempt window (not already pending, not in flight,
    // per-key backoff window expired), false otherwise. An empty rpcUrls config still does the
    // window bookkeeping and returns the same boolean, it just skips fetching.
    enqueue(signingKey: ValidatorSigningPublicKey): boolean;
}

/** Convert one parsed stream message into writer facts. Rejections produce collector diagnostics. */
export function streamMessageToFacts(args: {
    readonly message: XrplStreamMessage;
    readonly arrivalTime: Date;
    readonly deduper: ValidationDeduper;
    readonly logger: Logger;
    readonly expectedNetworkId?: number | null;
    readonly latestLedgerIndex?: number | null;
    readonly validationMaxLedgerLag?: number | null;
    readonly signingKeys?: SigningKeyResolver;
    readonly manifestBackfill?: ManifestBackfill;
    readonly verifyValidation?: ValidationVerifier | undefined;
}): readonly Fact[] {
    switch (args.message.type) {
        case 'validation':
            return validationToFacts(args.message.raw, args);
        case 'ledger':
            return ledgerToFacts(args.message.raw, args);
        case 'manifest':
            return manifestToFacts(args.message.raw, args);
    }
}

interface ConvertContext {
    readonly arrivalTime: Date;
    readonly deduper: ValidationDeduper;
    readonly logger: Logger;
    readonly expectedNetworkId?: number | null;
    readonly latestLedgerIndex?: number | null;
    readonly validationMaxLedgerLag?: number | null;
    readonly signingKeys?: SigningKeyResolver;
    readonly manifestBackfill?: ManifestBackfill;
    readonly verifyValidation?: ValidationVerifier | undefined;
}

type ValidationManifestEvidence =
    | { readonly kind: 'none' }
    | { readonly kind: 'verified'; readonly manifest: ManifestObservation }
    | { readonly kind: 'rejected'; readonly reason: string };

function validationToFacts(raw: RawValidationMessage, ctx: ConvertContext): readonly Fact[] {
    if (networkMismatched(raw.networkId, ctx.expectedNetworkId)) {
        return [reject(ctx, VALIDATION_RECEIVED_STREAM_TYPE, 'network_id_mismatch')];
    }
    const ledgerIndex = parseLedgerIndex(raw.ledgerIndex);
    if (Result.isError(ledgerIndex)) {
        return [reject(ctx, VALIDATION_RECEIVED_STREAM_TYPE, 'invalid_ledger_index')];
    }
    if (isStaleValidationLedger(ledgerIndex.value, ctx.latestLedgerIndex, ctx.validationMaxLedgerLag)) {
        ctx.logger.debug(
            {
                module: 'streams',
                data: {
                    streamType: VALIDATION_RECEIVED_STREAM_TYPE,
                    reason: 'stale_validation_ledger',
                    ledgerIndex: ledgerIndex.value,
                    latestLedgerIndex: ctx.latestLedgerIndex,
                },
            },
            'stream validation ignored',
        );
        return [];
    }
    // Cheap pre-filter protecting the deduper, not the admission owner. The supervisor's admitValidation
    // gate stays the admission gate with node-attributed diagnostics; this only stops an index far above
    // the tip from claiming a dedup slot that the tip-anchored prune could never reclaim, so a hostile
    // node cannot poison dedup memory with far-future indexes before that gate later drops the fact. A
    // null tip keeps current behavior (no upper bound), mirroring the stale check.
    if (isFarFutureValidationLedger(ledgerIndex.value, ctx.latestLedgerIndex)) {
        ctx.logger.debug(
            {
                module: 'streams',
                data: {
                    streamType: VALIDATION_RECEIVED_STREAM_TYPE,
                    reason: 'far_future_validation_ledger',
                    ledgerIndex: ledgerIndex.value,
                    latestLedgerIndex: ctx.latestLedgerIndex,
                },
            },
            'stream validation ignored',
        );
        return [];
    }

    const validationManifest = decodeValidationManifest(raw, ctx);
    const attribution = resolveValidatorMasterKey(raw, ctx, validationManifest);
    if (attribution.kind === 'rejected') {
        return validationManifest.kind === 'rejected'
            ? [reject(ctx, VALIDATION_RECEIVED_STREAM_TYPE, validationManifest.reason), ...attribution.facts]
            : attribution.facts;
    }

    const ledgerHash = parseLedgerHash(raw.ledgerHash.toUpperCase());
    if (Result.isError(ledgerHash)) {
        return [reject(ctx, VALIDATION_RECEIVED_STREAM_TYPE, 'invalid_ledger_hash')];
    }

    const status = raw.full ? 'full' : 'partial';
    // Validate first, dedup last: a rejected message must not burn the dedup key for a valid copy
    // arriving later from another node. The transient validation public key never leaves this scope.
    const dedupKey = {
        validationPublicKey: raw.validationPublicKey,
        ledgerIndex: ledgerIndex.value,
        ledgerHash: ledgerHash.value,
        status,
    } as const;
    // Pruning is anchored to the corroborated tip, never to this message's own unauthenticated index.
    const accepted = ctx.deduper.firstSeen(dedupKey, ctx.latestLedgerIndex ?? null);
    if (!accepted) {
        return validationManifest.kind === 'verified'
            ? [{ table: 'manifest', payload: validationManifest.manifest }]
            : [];
    }

    // Signature verification runs AFTER dedup, not before, on purpose. A secp256k1/ed25519 verify is
    // ~2.5ms on this machine (~400 ops/sec), and the honest worst case relays each validation from up
    // to 25 connections (~130 validations/ledger => ~3250 messages per 3-4s window). Verifying every
    // copy would need ~8s of CPU per window and fall behind; verifying only the first-seen copy needs
    // ~130 verifies (~0.35s). To keep the forged-first-arrival guarantee, a copy that wins the dedup
    // slot but fails verification is evicted, so an honest copy of the same validation can still land.
    // Processing is synchronous per message, so the evict-and-reject completes before any later copy
    // is handled: a forgery never masks the honest copy's arrival timing.
    const verify = ctx.verifyValidation ?? verifyValidationSignature;
    const verified = verify(raw);
    if (Result.isError(verified)) {
        ctx.deduper.evict(dedupKey);
        return [reject(ctx, VALIDATION_RECEIVED_STREAM_TYPE, verified.error.reason)];
    }

    // Consume the authenticated signing time from the verified blob, not the untrusted JSON echo.
    const signingTime = verified.value.signingTime === null ? null : rippleTimeToDate(verified.value.signingTime);
    const changedAt = signingTime ?? ctx.arrivalTime;
    const facts: Fact[] = [
        {
            table: 'validation',
            payload: {
                validatorMasterKey: attribution.masterKey,
                ledgerIndex: ledgerIndex.value,
                ledgerHash: ledgerHash.value,
                status,
                signingTime,
                // First observer receive time for the accepted dedup key, not writer flush time.
                arrivalTime: ctx.arrivalTime,
            },
        },
    ];
    if (validationManifest.kind === 'verified') {
        facts.push({ table: 'manifest', payload: validationManifest.manifest });
    } else if (validationManifest.kind === 'rejected') {
        facts.push(reject(ctx, VALIDATION_RECEIVED_STREAM_TYPE, validationManifest.reason));
    }
    if (attribution.mismatch !== null) {
        const reason = IdentityIngestionEventReason.signingKeyMasterMismatch;
        ctx.logger.warn(
            { module: 'streams', data: { streamType: VALIDATION_RECEIVED_STREAM_TYPE, reason } },
            'stream validation attribution mismatch',
        );
        facts.push(
            makeIdentityIngestionRejectedEvent({
                observedAt: ctx.arrivalTime,
                subject: validatorMasterPublicKeyToString(attribution.mismatch.claimedMasterKey),
                reason,
            }),
        );
    }

    if (!raw.full) {
        return facts;
    }

    // The amendment vote set is read from the authenticated blob, not the relayer-editable JSON echo.
    const voteSet = verified.value.amendments;
    const preFlag = isPreFlagLedgerValidation(ledgerIndex.value);
    if (!preFlag && (raw.serverVersion !== null || voteSet !== null)) {
        facts.push(flagSignalDiscarded(ctx, attribution.masterKey, IdentityIngestionEventReason.offCadenceFlagSignal));
        return facts;
    }
    if (!preFlag) {
        return facts;
    }

    const flagLedgerIndex = flagLedgerIndexForValidation(ledgerIndex.value);
    if (raw.serverVersion !== null) {
        const version = parseXrplServerVersion(raw.serverVersion);
        if (Result.isError(version)) {
            facts.push(
                flagSignalDiscarded(ctx, attribution.masterKey, IdentityIngestionEventReason.invalidServerVersion),
            );
        } else {
            facts.push({
                table: 'validator_status',
                payload: {
                    validatorMasterKey: attribution.masterKey,
                    changedAt,
                    version: version.value,
                    flagLedgerIndex,
                },
            });
        }
    }

    // A full pre-flag validation always carries a vote decision, even when it is a vote for nothing:
    // rippled omits the Amendments field when the set is empty, so an absent set (null) is emitted as
    // an empty vote observation, not skipped. Emitting the empty set lets the deriver record yes -> no
    // transitions when a validator drops a previously-held vote. One malformed id still quarantines the
    // whole set: blob entries are codec-validated hashes, so this is a defensive backstop.
    const amendmentIds: AmendmentId[] = [];
    for (const rawAmendment of voteSet ?? []) {
        const amendmentId = parseAmendmentId(rawAmendment);
        if (Result.isError(amendmentId)) {
            facts.push(flagSignalDiscarded(ctx, attribution.masterKey, IdentityIngestionEventReason.invalidAmendmentId));
            return facts;
        }
        amendmentIds.push(amendmentId.value);
    }
    facts.push({
        table: 'amendment_vote',
        payload: {
            validatorMasterKey: attribution.masterKey,
            amendmentIds,
            changedAt,
            flagLedgerIndex,
        },
    });

    return facts;
}

function ledgerToFacts(raw: RawLedgerClosedMessage, ctx: ConvertContext): readonly Fact[] {
    if (networkMismatched(raw.networkId, ctx.expectedNetworkId)) {
        return [reject(ctx, LEDGER_CLOSED_STREAM_TYPE, 'network_id_mismatch')];
    }
    const ledgerIndex = parseLedgerIndex(raw.ledgerIndex);
    if (Result.isError(ledgerIndex)) {
        return [reject(ctx, LEDGER_CLOSED_STREAM_TYPE, 'invalid_ledger_index')];
    }
    const ledgerHash = parseLedgerHash(raw.ledgerHash.toUpperCase());
    if (Result.isError(ledgerHash)) {
        return [reject(ctx, LEDGER_CLOSED_STREAM_TYPE, 'invalid_ledger_hash')];
    }

    return [
        {
            table: 'ledger',
            payload: {
                ledgerIndex: ledgerIndex.value,
                closeTime: rippleTimeToDate(raw.ledgerTime),
                ledgerHash: ledgerHash.value,
                txnCount: raw.txnCount,
            },
        },
    ];
}

function manifestToFacts(raw: RawManifestMessage, ctx: ConvertContext): readonly Fact[] {
    if (networkMismatched(raw.networkId, ctx.expectedNetworkId)) {
        return [reject(ctx, MANIFEST_RECEIVED_STREAM_TYPE, 'network_id_mismatch')];
    }

    let manifestObservation: ManifestObservation;
    if (raw.manifest !== null) {
        const decoded = decodeValidatorManifest(raw.manifest, { verifySignatures: true });
        if (Result.isError(decoded)) {
            return [reject(ctx, MANIFEST_RECEIVED_STREAM_TYPE, decoded.error.reason)];
        }
        // The signature-verified blob is authoritative: persist the manifest keyed by the VERIFIED
        // master and ignore the untrusted wire master_key claim, so a lying relayer cannot suppress a
        // legitimate manifest by attaching a wrong master_key. Only a blob that fails to verify is
        // rejected (handled above). A valid-but-divergent wire claim only feeds a low-severity mismatch
        // diagnostic; the manifest fact is still emitted under the verified key.
        // The converter never mutates signing-key attribution: the supervisor applies the manifest to the
        // cache only after the writer accepts the fact, and only when a non-null manifestHex marks it as
        // decoded from a signature-verified blob. Unverified relayed claims must not poison attribution.
        manifestObservation = { ...decoded.value, observedAt: ctx.arrivalTime };
        const facts: Fact[] = [{ table: 'manifest', payload: manifestObservation }];
        const claimedMaster = raw.masterKey === null ? null : parseValidatorMasterPublicKey(raw.masterKey);
        if (claimedMaster !== null && !Result.isError(claimedMaster) && claimedMaster.value !== decoded.value.masterKey) {
            const reason = IdentityIngestionEventReason.manifestMasterMismatch;
            ctx.logger.warn(
                { module: 'streams', data: { streamType: MANIFEST_RECEIVED_STREAM_TYPE, reason } },
                'stream manifest wire master_key mismatch',
            );
            facts.push(
                makeIdentityIngestionRejectedEvent({
                    observedAt: ctx.arrivalTime,
                    subject: validatorMasterPublicKeyToString(claimedMaster.value),
                    reason,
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
    const seq = parseManifestSequence(normalized.value.sequence);
    if (Result.isError(seq)) {
        return [reject(ctx, MANIFEST_RECEIVED_STREAM_TYPE, 'invalid_seq')];
    }
    manifestObservation = {
        masterKey: masterKey.value,
        seq: seq.value,
        observedAt: ctx.arrivalTime,
        signingKey,
        domain: normalized.value.domain,
        revoked: normalized.value.revoked,
        manifestHex: null,
    };
    return [{ table: 'manifest', payload: manifestObservation }];
}

function decodeValidationManifest(raw: RawValidationMessage, ctx: ConvertContext): ValidationManifestEvidence {
    if (raw.manifest === null) {
        return { kind: 'none' };
    }
    const decoded = decodeValidatorManifest(raw.manifest, { verifySignatures: true });
    if (Result.isError(decoded)) {
        return { kind: 'rejected', reason: decoded.error.reason };
    }
    return { kind: 'verified', manifest: { ...decoded.value, observedAt: ctx.arrivalTime } };
}

type Attribution =
    | {
          readonly kind: 'accepted';
          readonly masterKey: ValidatorMasterPublicKey;
          readonly mismatch: { readonly claimedMasterKey: ValidatorMasterPublicKey } | null;
      }
    | { readonly kind: 'rejected'; readonly facts: readonly Fact[] };

function resolveValidatorMasterKey(
    raw: RawValidationMessage,
    ctx: ConvertContext,
    validationManifest: ValidationManifestEvidence,
): Attribution {
    // Verified manifest evidence outranks relayed claims: when the signature-verified cache maps this
    // signing key, attribution always uses the cached master. The wire master_key is an unverified
    // relayer claim, used only as a fallback when no verified mapping exists yet.
    const cached = ctx.signingKeys?.resolve(raw.validationPublicKey) ?? null;
    if (cached !== null) {
        if (raw.masterKey !== null) {
            const claimed = parseValidatorMasterPublicKey(raw.masterKey);
            if (!Result.isError(claimed) && claimed.value !== cached.masterKey) {
                // Attribute to the cache; the claim only feeds the post-dedup mismatch diagnostic.
                return {
                    kind: 'accepted',
                    masterKey: cached.masterKey,
                    mismatch: { claimedMasterKey: claimed.value },
                };
            }
        }
        return { kind: 'accepted', masterKey: cached.masterKey, mismatch: null };
    }

    if (validationManifest.kind === 'verified' && validationManifest.manifest.signingKey === raw.validationPublicKey) {
        if (raw.masterKey !== null) {
            const claimed = parseValidatorMasterPublicKey(raw.masterKey);
            if (!Result.isError(claimed) && claimed.value !== validationManifest.manifest.masterKey) {
                return {
                    kind: 'accepted',
                    masterKey: validationManifest.manifest.masterKey,
                    mismatch: { claimedMasterKey: claimed.value },
                };
            }
        }
        return { kind: 'accepted', masterKey: validationManifest.manifest.masterKey, mismatch: null };
    }

    if (raw.masterKey !== null) {
        const masterKey = parseValidatorMasterPublicKey(raw.masterKey);
        if (Result.isError(masterKey)) {
            return { kind: 'rejected', facts: [reject(ctx, VALIDATION_RECEIVED_STREAM_TYPE, 'invalid_master_key')] };
        }
        // No verified mapping yet: attribute to the claim (best available evidence) and warm the
        // verified mapping for future validations. The enqueue is silent, no diagnostic here.
        ctx.manifestBackfill?.enqueue(raw.validationPublicKey);
        return { kind: 'accepted', masterKey: masterKey.value, mismatch: null };
    }

    // Unresolved: no verified mapping and no claim. Enqueue a backfill attempt and emit the
    // diagnostic only once per backoff window (enqueue returns true only for a new attempt window),
    // so an uncached masterless validator does not flood one event per relayed copy.
    if (ctx.manifestBackfill === undefined || !ctx.manifestBackfill.enqueue(raw.validationPublicKey)) {
        return { kind: 'rejected', facts: [] };
    }
    return {
        kind: 'rejected',
        facts: [reject(ctx, VALIDATION_RECEIVED_STREAM_TYPE, IdentityIngestionEventReason.unresolvedSigningKey)],
    };
}

function networkMismatched(actual: number | null, expected: number | null | undefined): boolean {
    return actual !== null && expected !== null && expected !== undefined && actual !== expected;
}

function isStaleValidationLedger(
    ledgerIndex: number,
    latestLedgerIndex: number | null | undefined,
    validationMaxLedgerLag: number | null | undefined,
): boolean {
    return (
        latestLedgerIndex !== null &&
        latestLedgerIndex !== undefined &&
        validationMaxLedgerLag !== null &&
        validationMaxLedgerLag !== undefined &&
        ledgerIndex < latestLedgerIndex - validationMaxLedgerLag
    );
}

// The upper-bound twin of the stale check. Shares VALIDATION_AHEAD_SLACK_LEDGERS with the supervisor's
// admission gate so the ahead-of-tip tolerance cannot diverge between the two. A null tip has no bound.
function isFarFutureValidationLedger(ledgerIndex: number, latestLedgerIndex: number | null | undefined): boolean {
    return (
        latestLedgerIndex !== null &&
        latestLedgerIndex !== undefined &&
        ledgerIndex > latestLedgerIndex + VALIDATION_AHEAD_SLACK_LEDGERS
    );
}

function reject(ctx: ConvertContext, streamType: string, reason: string): Fact {
    ctx.logger.warn({ module: 'streams', data: { streamType, reason } }, 'stream message rejected by fact converter');
    return makeStreamMessageRejectedEvent({ observedAt: ctx.arrivalTime, streamType, reason });
}

// A flag signal is discarded while the base validation fact is still stored, so this is not a
// rejection: it emits an identity diagnostic keyed on the attributed master, not stream_message_rejected.
function flagSignalDiscarded(ctx: ConvertContext, masterKey: ValidatorMasterPublicKey, reason: string): Fact {
    ctx.logger.warn(
        { module: 'streams', data: { streamType: VALIDATION_RECEIVED_STREAM_TYPE, reason } },
        'flag signal discarded from stored validation',
    );
    return makeIdentityIngestionRejectedEvent({
        observedAt: ctx.arrivalTime,
        subject: validatorMasterPublicKeyToString(masterKey),
        reason,
    });
}
