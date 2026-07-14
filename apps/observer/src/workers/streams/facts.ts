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
    type LedgerHash,
    type LedgerIndex,
    type ManifestObservation,
    type NodePublicKey,
    type ValidationStatus,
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
import type { ValidationDedupKey, ValidationDeduper } from './deduper.ts';
import { isLedgerAboveValidationWindow, isLedgerBelowValidationWindow } from './validation-window.ts';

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
    readonly logRejection?: (rejection: {
        readonly streamType: string;
        readonly reason: string;
        readonly message: string;
    }) => void;
    // null is a real runtime state (no configured network filter), not an absent argument.
    readonly expectedNetworkId: number | null;
    // null before the first quorum forms. Every production caller passes the current agreed index.
    readonly agreedLedgerIndex: LedgerIndex | null;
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
    readonly logRejection?: (rejection: {
        readonly streamType: string;
        readonly reason: string;
        readonly message: string;
    }) => void;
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
    readonly logRejection?: (rejection: {
        readonly streamType: string;
        readonly reason: string;
        readonly message: string;
    }) => void;
    readonly expectedNetworkId: number | null;
    readonly agreedLedgerIndex: LedgerIndex | null;
    readonly validationMaxLedgerLag: number;
    readonly signingKeys: SigningKeyResolver;
    readonly manifestBackfill: ManifestBackfill;
    readonly verifyValidation?: ValidationVerifier | undefined;
}

function validationToFacts(raw: RawValidationMessage, ctx: ConvertContext): readonly Fact[] {
    const admission = admitValidation(raw, ctx);
    if (admission.kind === 'stop') {
        return admission.facts;
    }

    const identity = resolveValidationIdentity(raw, admission.dedupKey, ctx);
    if (identity.kind === 'stop') {
        return identity.facts;
    }

    // Consume the authenticated signing time from the verified blob, not the untrusted JSON echo.
    const signingTime =
        admission.verified.signingTime === null ? null : rippleTimeToDate(admission.verified.signingTime);
    const changedAt = signingTime ?? ctx.arrivalTime;
    const facts: Fact[] = [];

    // Pre-quorum admission drops only the validation row. Independently valid identity and flag-signal
    // facts still follow it in the same order as an admitted validation.
    if (ctx.agreedLedgerIndex === null) {
        ctx.logger.debug(
            {
                module: 'streams',
                data: {
                    streamType: VALIDATION_RECEIVED_STREAM_TYPE,
                    reason: 'no_agreed_ledger_index',
                    ledgerIndex: admission.ledgerIndex,
                },
            },
            'stream validation dropped before agreed ledger index',
        );
        facts.push(
            makeStreamValidationRejectedEvent({
                observedAt: ctx.arrivalTime,
                nodePublicKey: ctx.node,
                reason: 'no_agreed_ledger_index',
                ledgerIndex: admission.ledgerIndex,
            }),
        );
    } else {
        facts.push({
            table: 'validation',
            payload: {
                validatorMasterKey: identity.masterKey,
                ledgerIndex: admission.ledgerIndex,
                ledgerHash: admission.ledgerHash,
                status: admission.status,
                signingTime,
                // First observer receive time for the accepted dedup key, not writer flush time.
                arrivalTime: ctx.arrivalTime,
            },
        });
    }

    facts.push(...identity.facts);
    facts.push(
        ...projectValidationFlagFacts({
            raw,
            verified: admission.verified,
            ledgerIndex: admission.ledgerIndex,
            masterKey: identity.masterKey,
            changedAt,
            ctx,
        }),
    );
    return facts;
}

type ValidationAdmissionDecision =
    | {
          readonly kind: 'accepted';
          readonly ledgerIndex: LedgerIndex;
          readonly ledgerHash: LedgerHash;
          readonly status: ValidationStatus;
          readonly dedupKey: ValidationDedupKey;
          readonly verified: VerifiedValidation;
      }
    | { readonly kind: 'stop'; readonly facts: readonly Fact[] };

function admitValidation(raw: RawValidationMessage, ctx: ConvertContext): ValidationAdmissionDecision {
    if (networkMismatched(raw.networkId, ctx.expectedNetworkId)) {
        return { kind: 'stop', facts: [reject(ctx, VALIDATION_RECEIVED_STREAM_TYPE, 'network_id_mismatch')] };
    }
    const ledgerIndex = parseLedgerIndex(raw.ledgerIndex);
    if (Result.isError(ledgerIndex)) {
        return { kind: 'stop', facts: [reject(ctx, VALIDATION_RECEIVED_STREAM_TYPE, 'invalid_ledger_index')] };
    }
    if (isLedgerBelowValidationWindow(ledgerIndex.value, ctx.agreedLedgerIndex, ctx.validationMaxLedgerLag)) {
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
        return { kind: 'stop', facts: [] };
    }
    // The stale and far-future cuts are the production admission decision. They run synchronously from the
    // same agreed index as the supervisor backstop and before dedup, so rejected indexes cannot claim slots.
    if (isLedgerAboveValidationWindow(ledgerIndex.value, ctx.agreedLedgerIndex)) {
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
        return { kind: 'stop', facts: [] };
    }

    const ledgerHash = parseLedgerHash(raw.ledgerHash.toUpperCase());
    if (Result.isError(ledgerHash)) {
        return { kind: 'stop', facts: [reject(ctx, VALIDATION_RECEIVED_STREAM_TYPE, 'invalid_ledger_hash')] };
    }

    const status = raw.full ? 'full' : 'partial';
    const dedupKey: ValidationDedupKey = {
        validationPublicKey: raw.validationPublicKey,
        ledgerIndex: ledgerIndex.value,
        ledgerHash: ledgerHash.value,
        status,
    };
    // Pruning is anchored to the agreed ledger index, never to this message's own unauthenticated index.
    const accepted = ctx.deduper.firstSeen(dedupKey, ctx.agreedLedgerIndex ?? null);
    if (!accepted) {
        const cachedMasterKey = ctx.signingKeys.resolve(raw.validationPublicKey)?.masterKey ?? null;
        const validationManifest = decodeValidationManifest(raw, ctx, cachedMasterKey);
        return {
            kind: 'stop',
            facts:
                validationManifest.kind === 'verified'
                    ? [{ table: 'manifest', payload: validationManifest.manifest }]
                    : [],
        };
    }

    // Signature verification runs after dedup to keep relayed-copy crypto bounded. A failed first arrival is
    // evicted synchronously so a later honest copy can still claim the same slot.
    const verify = ctx.verifyValidation ?? verifyValidationSignature;
    const verified = verify(raw);
    if (Result.isError(verified)) {
        ctx.deduper.evict(dedupKey);
        return { kind: 'stop', facts: [reject(ctx, VALIDATION_RECEIVED_STREAM_TYPE, verified.error.reason)] };
    }

    return {
        kind: 'accepted',
        ledgerIndex: ledgerIndex.value,
        ledgerHash: ledgerHash.value,
        status,
        dedupKey,
        verified: verified.value,
    };
}

type ValidationIdentityDecision =
    | {
          readonly kind: 'accepted';
          readonly masterKey: ValidatorMasterPublicKey;
          readonly facts: readonly Fact[];
      }
    | { readonly kind: 'stop'; readonly facts: readonly Fact[] };

function resolveValidationIdentity(
    raw: RawValidationMessage,
    dedupKey: ValidationDedupKey,
    ctx: ConvertContext,
): ValidationIdentityDecision {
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
            return { kind: 'stop', facts };
        }
        facts.push(reject(ctx, VALIDATION_RECEIVED_STREAM_TYPE, attribution.reason));
        return { kind: 'stop', facts };
    }

    const facts: Fact[] = [];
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

    return { kind: 'accepted', masterKey: attribution.masterKey, facts };
}

function projectValidationFlagFacts(args: {
    readonly raw: RawValidationMessage;
    readonly verified: VerifiedValidation;
    readonly ledgerIndex: LedgerIndex;
    readonly masterKey: ValidatorMasterPublicKey;
    readonly changedAt: Date;
    readonly ctx: ConvertContext;
}): readonly Fact[] {
    if (!args.raw.full) {
        return [];
    }

    // Amendment votes and server versions come from the authenticated blob, not the relayer-editable echo.
    const voteSet = args.verified.amendments;
    const serverVersion = args.verified.serverVersion;
    const preFlag = isPreFlagLedgerValidation(args.ledgerIndex);
    if (!preFlag && (serverVersion !== null || voteSet !== null)) {
        return [
            identityIngestionDiscarded(args.ctx, {
                streamType: VALIDATION_RECEIVED_STREAM_TYPE,
                masterKey: args.masterKey,
                reason: IdentityIngestionEventReason.offCadenceFlagSignal,
                message: 'flag signal discarded from stored validation',
            }),
        ];
    }
    if (!preFlag) {
        return [];
    }

    const facts: Fact[] = [];
    const flagLedgerIndex = flagLedgerIndexForValidation(args.ledgerIndex);
    if (serverVersion !== null) {
        const version = parseXrplServerVersion(serverVersion);
        if (Result.isError(version)) {
            facts.push(
                identityIngestionDiscarded(args.ctx, {
                    streamType: VALIDATION_RECEIVED_STREAM_TYPE,
                    masterKey: args.masterKey,
                    reason: IdentityIngestionEventReason.invalidServerVersion,
                    message: 'flag signal discarded from stored validation',
                }),
            );
        } else {
            facts.push({
                table: 'validator_status',
                payload: {
                    validatorMasterKey: args.masterKey,
                    changedAt: args.changedAt,
                    version: version.value,
                    flagLedgerIndex,
                },
            });
        }
    }

    // A full pre-flag validation always carries a vote decision. rippled omits an empty Amendments set, so
    // null becomes an empty observation and can record yes -> no transitions. One malformed id rejects the set.
    const amendmentIds: AmendmentId[] = [];
    for (const rawAmendment of voteSet ?? []) {
        const amendmentId = parseAmendmentId(rawAmendment);
        if (Result.isError(amendmentId)) {
            facts.push(
                identityIngestionDiscarded(args.ctx, {
                    streamType: VALIDATION_RECEIVED_STREAM_TYPE,
                    masterKey: args.masterKey,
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
            validatorMasterKey: args.masterKey,
            amendmentIds,
            changedAt: args.changedAt,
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

function reject(
    ctx: {
        readonly arrivalTime: Date;
        readonly logger: Logger;
        readonly logRejection?: (rejection: {
            readonly streamType: string;
            readonly reason: string;
            readonly message: string;
        }) => void;
    },
    streamType: string,
    reason: string,
): FactForTable<'collector_event'> {
    const message = 'stream message rejected by fact converter';
    if (ctx.logRejection === undefined) {
        ctx.logger.warn({ module: 'streams', data: { streamType, reason } }, message);
    } else {
        ctx.logRejection({ streamType, reason, message });
    }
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
