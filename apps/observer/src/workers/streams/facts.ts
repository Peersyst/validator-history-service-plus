import {
    classifyManifestSequence,
    flagLedgerIndexForValidation,
    isPreFlagLedgerValidation,
    parseAmendmentId,
    parseLedgerHash,
    parseLedgerIndex,
    parseValidatorMasterPublicKey,
    parseValidatorSigningPublicKey,
    parseXrplServerVersion,
    Result,
    validatorMasterPublicKeyToString,
    type AmendmentId,
    type LedgerClose,
    type ManifestObservation,
    type NodePublicKey,
    type ValidatorMasterPublicKey,
} from '@vhs-plus/domain';
import {
    IdentityIngestionEventReason,
    makeIdentityIngestionRejectedEvent,
    makeStreamMessageRejectedEvent,
    makeStreamValidationRejectedEvent,
    type Fact,
    type FactForTable,
} from '@vhs-plus/facts';
import {
    decodeValidatorManifest,
    normalizeStreamManifest,
    rippleTimeToDate,
    verifyValidationSignature,
    type RawManifestMessage,
    type RawValidationMessage,
    type VerifiedValidation,
    type XrplStreamMessage,
    type XrplValidationVerifyError,
} from '@vhs-plus/xrpl';
import type { Logger } from '../../runtime/logger.ts';
import { resolveValidatorMasterKey } from './attribution.ts';
import type { ManifestBackfill, SigningKeyResolver, ValidationManifestEvidence } from './identity.ts';
import type { ValidationDeduper } from './deduper.ts';
import { VALIDATION_AHEAD_SLACK_LEDGERS } from './ledger-quorum.ts';

const VALIDATION_RECEIVED_STREAM_TYPE = 'validationReceived';
const LEDGER_CLOSED_STREAM_TYPE = 'ledgerClosed';
const MANIFEST_RECEIVED_STREAM_TYPE = 'manifestReceived';

// Injectable seam for validation signature verification: real crypto in production (the default),
// a stub in observer tests so they need not carry signed blobs. Verification lives in packages/xrpl,
// the layer that owns wire trust.
export type ValidationVerifier = (raw: RawValidationMessage) => Result<VerifiedValidation, XrplValidationVerifyError>;

type FactStreamMessage = Exclude<XrplStreamMessage, { readonly type: 'ledger' }>;

/** Outcome of normalizing one parsed ledger stream message before observer corroboration. */
export type LedgerMessageToCloseResult =
    | { readonly kind: 'close'; readonly close: LedgerClose }
    | { readonly kind: 'rejected'; readonly fact: FactForTable<'collector_event'> };

/** Convert one parsed stream message into writer facts. Rejections produce collector diagnostics. */
export function streamMessageToFacts(args: {
    readonly message: FactStreamMessage;
    // The reporting connection. Only validation conversion uses it, to attribute the pre-quorum drop
    // diagnostic that replaces the gated validation fact to its source.
    readonly node: NodePublicKey;
    readonly arrivalTime: Date;
    readonly deduper: ValidationDeduper;
    readonly logger: Logger;
    // null is a real runtime state (no configured network filter), not an absent argument.
    readonly expectedNetworkId: number | null;
    // null before the first quorum forms; every production caller passes the current agreed index.
    readonly agreedLedgerIndex: number | null;
    readonly validationMaxLedgerLag: number;
    readonly signingKeys: SigningKeyResolver;
    readonly manifestBackfill: ManifestBackfill;
    // Optional test seam. Undefined in production, where the converter falls back to real crypto.
    readonly verifyValidation?: ValidationVerifier | undefined;
}): readonly Fact[] {
    switch (args.message.type) {
        case 'validation':
            return validationToFacts(args.message.raw, args);
        case 'manifest':
            return manifestToFacts(args.message.raw, args);
    }
}

/** Normalize one parsed ledger stream message without claiming that its branch is corroborated. */
export function streamLedgerMessageToClose(args: {
    readonly message: Extract<XrplStreamMessage, { readonly type: 'ledger' }>;
    readonly arrivalTime: Date;
    readonly expectedNetworkId: number | null;
    readonly logger: Logger;
}): LedgerMessageToCloseResult {
    const raw = args.message.raw;
    if (networkMismatched(raw.networkId, args.expectedNetworkId)) {
        return { kind: 'rejected', fact: reject(args, LEDGER_CLOSED_STREAM_TYPE, 'network_id_mismatch') };
    }
    const ledgerIndex = parseLedgerIndex(raw.ledgerIndex);
    if (Result.isError(ledgerIndex)) {
        return { kind: 'rejected', fact: reject(args, LEDGER_CLOSED_STREAM_TYPE, 'invalid_ledger_index') };
    }
    const ledgerHash = parseLedgerHash(raw.ledgerHash.toUpperCase());
    if (Result.isError(ledgerHash)) {
        return { kind: 'rejected', fact: reject(args, LEDGER_CLOSED_STREAM_TYPE, 'invalid_ledger_hash') };
    }

    return {
        kind: 'close',
        close: {
            ledgerIndex: ledgerIndex.value,
            closeTime: rippleTimeToDate(raw.ledgerTime),
            ledgerHash: ledgerHash.value,
            txnCount: raw.txnCount,
        },
    };
}

interface ConvertContext {
    readonly node: NodePublicKey;
    readonly arrivalTime: Date;
    readonly deduper: ValidationDeduper;
    readonly logger: Logger;
    readonly expectedNetworkId: number | null;
    readonly agreedLedgerIndex: number | null;
    readonly validationMaxLedgerLag: number;
    readonly signingKeys: SigningKeyResolver;
    readonly manifestBackfill: ManifestBackfill;
    readonly verifyValidation?: ValidationVerifier | undefined;
}

function validationToFacts(raw: RawValidationMessage, ctx: ConvertContext): readonly Fact[] {
    if (networkMismatched(raw.networkId, ctx.expectedNetworkId)) {
        return [reject(ctx, VALIDATION_RECEIVED_STREAM_TYPE, 'network_id_mismatch')];
    }
    const ledgerIndex = parseLedgerIndex(raw.ledgerIndex);
    if (Result.isError(ledgerIndex)) {
        return [reject(ctx, VALIDATION_RECEIVED_STREAM_TYPE, 'invalid_ledger_index')];
    }
    if (isStaleValidationLedger(ledgerIndex.value, ctx.agreedLedgerIndex, ctx.validationMaxLedgerLag)) {
        ctx.logger.debug(
            {
                module: 'streams',
                data: {
                    streamType: VALIDATION_RECEIVED_STREAM_TYPE,
                    reason: 'stale_validation_ledger',
                    ledgerIndex: ledgerIndex.value,
                    agreedLedgerIndex: ctx.agreedLedgerIndex,
                },
            },
            'stream validation ignored',
        );
        return [];
    }
    // This far-future cut and the stale cut above ARE the validation admission decision in production.
    // Both run first, in this same synchronous tick, off the same agreed ledger index the supervisor's
    // admitValidation gate reads later, and config pins validationMaxLedgerLag <= hotWindow (see
    // config.ts), so the converter's admitted window always sits at or inside the gate's: every index the
    // gate would reject as outside_hot_window is already dropped here (with a debug log, no diagnostic
    // fact). The gate is a partition-protection backstop, not the admission owner (see admitValidation).
    // This far-future twin also keeps the deduper honest: it stops an index far above the agreed ledger
    // index from claiming a dedup slot the quorum-anchored prune could never reclaim, so a hostile node
    // cannot poison dedup memory with far-future indexes. A null agreed index has no bound here, mirroring
    // the stale check, but is not admitted either: the pre-quorum drop below rejects every validation until
    // a quorum agrees an index, so this branch only shapes admission once one exists.
    if (isFarFutureValidationLedger(ledgerIndex.value, ctx.agreedLedgerIndex)) {
        ctx.logger.debug(
            {
                module: 'streams',
                data: {
                    streamType: VALIDATION_RECEIVED_STREAM_TYPE,
                    reason: 'far_future_validation_ledger',
                    ledgerIndex: ledgerIndex.value,
                    agreedLedgerIndex: ctx.agreedLedgerIndex,
                },
            },
            'stream validation ignored',
        );
        return [];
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
    // Pruning is anchored to the agreed ledger index, never to this message's own unauthenticated index.
    const accepted = ctx.deduper.firstSeen(dedupKey, ctx.agreedLedgerIndex ?? null);
    if (!accepted) {
        const cachedMasterKey = ctx.signingKeys.resolve(raw.validationPublicKey)?.masterKey ?? null;
        const validationManifest = decodeValidationManifest(raw, ctx, cachedMasterKey);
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
    // is handled: a forgery never masks the honest copy's arrival timing. Attached manifests are decoded
    // only after this verification. Duplicate validations may still contribute an independently verified
    // manifest, without paying another validation signature verify.
    const verify = ctx.verifyValidation ?? verifyValidationSignature;
    const verified = verify(raw);
    if (Result.isError(verified)) {
        ctx.deduper.evict(dedupKey);
        return [reject(ctx, VALIDATION_RECEIVED_STREAM_TYPE, verified.error.reason)];
    }

    const cachedMasterKey = ctx.signingKeys.resolve(raw.validationPublicKey)?.masterKey ?? null;
    const validationManifest = decodeValidationManifest(raw, ctx, cachedMasterKey);
    const attribution = resolveValidatorMasterKey(raw, validationManifest, cachedMasterKey);
    if (attribution.kind !== 'accepted') {
        ctx.deduper.evict(dedupKey);
        const facts: Fact[] = [];
        if (validationManifest.kind === 'verified') {
            facts.push({ table: 'manifest', payload: validationManifest.manifest });
        } else if (validationManifest.kind === 'rejected') {
            facts.push(reject(ctx, VALIDATION_RECEIVED_STREAM_TYPE, validationManifest.reason));
        }
        if (attribution.kind === 'unresolved') {
            const attemptWindowOpened = ctx.manifestBackfill.enqueue(raw.validationPublicKey);
            if (attemptWindowOpened) {
                ctx.logger.debug(
                    {
                        module: 'streams',
                        data: { streamType: VALIDATION_RECEIVED_STREAM_TYPE, reason: 'unresolved_signing_key' },
                    },
                    'stream validation attribution pending manifest backfill',
                );
                facts.push(
                    makeStreamMessageRejectedEvent({
                        observedAt: ctx.arrivalTime,
                        streamType: VALIDATION_RECEIVED_STREAM_TYPE,
                        reason: 'unresolved_signing_key',
                    }),
                );
            }
            return facts;
        }
        facts.push(reject(ctx, VALIDATION_RECEIVED_STREAM_TYPE, attribution.reason));
        return facts;
    }

    // Consume the authenticated signing time from the verified blob, not the untrusted JSON echo.
    const signingTime = verified.value.signingTime === null ? null : rippleTimeToDate(verified.value.signingTime);
    const changedAt = signingTime ?? ctx.arrivalTime;
    // Pre-quorum admission drop. Conversion runs to here on purpose (verify + attribution), so any
    // independently valid manifest, validator_status, and amendment_vote facts this message carries are
    // preserved: only the validation row is gated, matching the pre-existing dispatch gate that rejected
    // just the validation and left its attached facts intact. Until a ledger quorum agrees an index there
    // is no hot window to place the validation row in, so the validation fact is replaced by the same
    // node-specific stream_validation_rejected diagnostic the gate used to emit. The dedup key firstSeen
    // claimed above is intentionally kept: it collapses relayed pre-quorum copies onto one signature verify
    // and one diagnostic instead of re-verifying and re-diagnosing every relay. The deduper releases all
    // startup-phase claims on the first quorum-agreed index (see createValidationDeduper), so an honest
    // relay arriving after quorum forms is still admitted rather than suppressed as a duplicate.
    // admitValidation stays as a partition-safety backstop for the same verdict.
    const facts: Fact[] = [];
    if (ctx.agreedLedgerIndex === null) {
        ctx.logger.debug(
            {
                module: 'streams',
                data: {
                    streamType: VALIDATION_RECEIVED_STREAM_TYPE,
                    reason: 'no_agreed_ledger_index',
                    ledgerIndex: ledgerIndex.value,
                },
            },
            'stream validation dropped before agreed ledger index',
        );
        facts.push(
            makeStreamValidationRejectedEvent({
                observedAt: ctx.arrivalTime,
                nodePublicKey: ctx.node,
                reason: 'no_agreed_ledger_index',
                ledgerIndex: ledgerIndex.value,
            }),
        );
    } else {
        facts.push({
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
        });
    }
    if (validationManifest.kind === 'verified') {
        facts.push({ table: 'manifest', payload: validationManifest.manifest });
    } else if (validationManifest.kind === 'rejected') {
        facts.push(reject(ctx, VALIDATION_RECEIVED_STREAM_TYPE, validationManifest.reason));
    }
    if (attribution.mismatch !== null) {
        facts.push(
            identityIngestionDiscarded(ctx, {
                streamType: VALIDATION_RECEIVED_STREAM_TYPE,
                masterKey: attribution.mismatch.claimedMasterKey,
                reason: IdentityIngestionEventReason.signingKeyMasterMismatch,
                message: 'stream validation attribution mismatch',
            }),
        );
    }

    if (!raw.full) {
        return facts;
    }

    // The amendment vote set and server version are read from the authenticated blob, not the
    // relayer-editable JSON echo, so both the off-cadence discard and the persisted status reflect what
    // the validator signed.
    const voteSet = verified.value.amendments;
    const serverVersion = verified.value.serverVersion;
    const preFlag = isPreFlagLedgerValidation(ledgerIndex.value);
    if (!preFlag && (serverVersion !== null || voteSet !== null)) {
        facts.push(
            identityIngestionDiscarded(ctx, {
                streamType: VALIDATION_RECEIVED_STREAM_TYPE,
                masterKey: attribution.masterKey,
                reason: IdentityIngestionEventReason.offCadenceFlagSignal,
                message: 'flag signal discarded from stored validation',
            }),
        );
        return facts;
    }
    if (!preFlag) {
        return facts;
    }

    const flagLedgerIndex = flagLedgerIndexForValidation(ledgerIndex.value);
    if (serverVersion !== null) {
        const version = parseXrplServerVersion(serverVersion);
        if (Result.isError(version)) {
            facts.push(
                identityIngestionDiscarded(ctx, {
                    streamType: VALIDATION_RECEIVED_STREAM_TYPE,
                    masterKey: attribution.masterKey,
                    reason: IdentityIngestionEventReason.invalidServerVersion,
                    message: 'flag signal discarded from stored validation',
                }),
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
    // transitions when a validator drops a previously-held vote. One malformed id still rejects the
    // whole set: blob entries are codec-validated hashes, so this is a defensive backstop.
    const amendmentIds: AmendmentId[] = [];
    for (const rawAmendment of voteSet ?? []) {
        const amendmentId = parseAmendmentId(rawAmendment);
        if (Result.isError(amendmentId)) {
            facts.push(
                identityIngestionDiscarded(ctx, {
                    streamType: VALIDATION_RECEIVED_STREAM_TYPE,
                    masterKey: attribution.masterKey,
                    reason: IdentityIngestionEventReason.invalidAmendmentId,
                    message: 'flag signal discarded from stored validation',
                }),
            );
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

function manifestToFacts(raw: RawManifestMessage, ctx: ConvertContext): readonly Fact[] {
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
        // diagnostic; the manifest fact is still emitted under the verified key.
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

function decodeValidationManifest(
    raw: RawValidationMessage,
    ctx: ConvertContext,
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

function networkMismatched(actual: number | null, expected: number | null): boolean {
    return actual !== null && expected !== null && actual !== expected;
}

function isStaleValidationLedger(
    ledgerIndex: number,
    agreedLedgerIndex: number | null,
    validationMaxLedgerLag: number,
): boolean {
    return agreedLedgerIndex !== null && ledgerIndex < agreedLedgerIndex - validationMaxLedgerLag;
}

// The upper-bound twin of the stale check. Shares VALIDATION_AHEAD_SLACK_LEDGERS with the supervisor's
// admission gate so the ahead-of-quorum tolerance cannot diverge between the two. A null agreed ledger
// index has no bound.
function isFarFutureValidationLedger(ledgerIndex: number, agreedLedgerIndex: number | null): boolean {
    return agreedLedgerIndex !== null && ledgerIndex > agreedLedgerIndex + VALIDATION_AHEAD_SLACK_LEDGERS;
}

function reject(
    ctx: { readonly arrivalTime: Date; readonly logger: Logger },
    streamType: string,
    reason: string,
): FactForTable<'collector_event'> {
    ctx.logger.warn({ module: 'streams', data: { streamType, reason } }, 'stream message rejected by fact converter');
    return makeStreamMessageRejectedEvent({ observedAt: ctx.arrivalTime, streamType, reason });
}

// A discarded flag signal or a mismatched identity claim leaves the base fact of the message stored,
// so this is not a message rejection: it warns and emits an identity diagnostic keyed on the
// implicated master, not stream_message_rejected.
function identityIngestionDiscarded(
    ctx: { readonly arrivalTime: Date; readonly logger: Logger },
    args: {
        readonly streamType: string;
        readonly masterKey: ValidatorMasterPublicKey;
        readonly reason: string;
        readonly message: string;
    },
): Fact {
    ctx.logger.warn({ module: 'streams', data: { streamType: args.streamType, reason: args.reason } }, args.message);
    return makeIdentityIngestionRejectedEvent({
        observedAt: ctx.arrivalTime,
        subject: validatorMasterPublicKeyToString(args.masterKey),
        reason: args.reason,
    });
}
