import { describe, expect, it } from '@jest/globals';
import { parseLedgerIndex, Result, type LedgerIndex, type NodePublicKey } from '@vhs-plus/domain';
import { IdentityIngestionEventReason, identityIngestionRejection } from '@vhs-plus/facts';
import { parseStreamMessage, XrplValidationVerifyError, type XrplStreamMessage } from '@vhs-plus/xrpl';
import type { ErrorLogFields, Logger } from '../../../src/runtime/logger.ts';
import {
    streamLedgerMessageToClose,
    streamMessageToFacts,
    type ValidationVerifier,
} from '../../../src/workers/streams/facts.ts';
import { createValidationDeduper } from '../../../src/workers/streams/deduper.ts';
import type { ManifestBackfill, SigningKeyResolver } from '../../../src/workers/streams/identity.ts';
import { SigningKeyResolverCache } from '../../../src/workers/identity/signing-key.ts';
import type { ManifestCacheSink } from '../../../src/workers/identity/accepted-manifest.ts';

// The captured validations in this suite carry no signed `data` blob, so verification is stubbed.
// A real verifier decodes signingTime, amendments, and serverVersion from the signed STValidation blob;
// the raw envelope deliberately no longer carries those relayer-editable echoes, so the stub synthesizes
// the decoded values directly. signingTime is the captured fixture's signing time; amendments and
// serverVersion default to an omitted (null) signed set and are overridden per test to model exactly what
// the validator signed, independent of any envelope echo. Real crypto is exercised in packages/xrpl.
const CAPTURED_SIGNING_TIME = 836253972;

function index(value: number): LedgerIndex {
    const parsed = parseLedgerIndex(value);
    if (Result.isError(parsed)) {
        throw parsed.error;
    }
    return parsed.value;
}

function acceptingVerifierWith(
    signed: { readonly amendments?: readonly string[] | null; readonly serverVersion?: string | null } = {},
): ValidationVerifier {
    return (raw) =>
        Result.ok({
            signingPublicKey: raw.validationPublicKey,
            ledgerIndex: raw.ledgerIndex,
            ledgerHash: raw.ledgerHash.toUpperCase(),
            full: raw.full,
            signingTime: CAPTURED_SIGNING_TIME,
            amendments: signed.amendments ?? null,
            serverVersion: signed.serverVersion ?? null,
        });
}

const acceptingVerifier: ValidationVerifier = acceptingVerifierWith();

const rejectingVerifier: ValidationVerifier = () =>
    Result.err(new XrplValidationVerifyError('signature_invalid', 'stubbed forgery'));

// Captured payloads from a real public XRPL node (wss://xrplcluster.com, 2026-07-01). The manifest
// is a documented-shape fixture (none arrived during capture) reusing captured validator keys.
const capturedValidation = {
    cookie: '0',
    flags: 2147483648,
    full: false,
    ledger_hash: 'D382A045346FC1BA91E0D7DECFA5B0FA5D6B7B024BEAC2F64931C57014E4F01E',
    ledger_index: '105308231',
    master_key: 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf',
    network_id: 0,
    signing_time: 836253972,
    type: 'validationReceived',
    validation_public_key: 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc',
} as const;

const capturedLedgerClosed = {
    fee_base: 10,
    ledger_hash: 'D382A045346FC1BA91E0D7DECFA5B0FA5D6B7B024BEAC2F64931C57014E4F01E',
    ledger_index: 105308231,
    ledger_time: 836253971,
    network_id: 0,
    reserve_base: 1000000,
    reserve_inc: 200000,
    txn_count: 31,
    type: 'ledgerClosed',
    validated_ledgers: '32570-105308231',
} as const;

const documentedShapeManifest = {
    type: 'manifestReceived',
    master_key: 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf',
    seq: 2,
    signing_key: 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc',
    domain: 'example.com',
} as const;

const signedManifestRevocation =
    'JP////9xIe2UFwJFeuJpuQ8SEr+rEkx/UpV89oWt6bLoZK8ZeqVfjHASQNBZNE0pzvAmKVf6uvL1CdZCnYijpM+qJrXy5v/QXxS3RZqBe5VSYJ8j7VFaUWG24WIVmweXcyfCPelCspc4SAQ=';

const signedManifestFixture = {
    masterKey: 'nHBWa56Vr7csoFcCnEPzCCKVvnDQw3L28mATgHYQMGtbEfUjuYyB',
    signingKey: 'n94a894ARPe5RdcaRgdMBB9gG9ukS5mqsd7q2oNmC1NKqtZqEJnb',
    manifest:
        'JAAAAAFxIe0Tqvy2qHvLXQk8LvN/BEMcKREm1nQpMwUVLZd2xquk1nMhA9RioHJW8Kz6IjnHOOktbvbaHsZqwJb8otgoIu+4' +
        '6QbWdkYwRAIgE0pz8HpSKrUsJ8E390K8KCwmvExB00jLvqPv9LZr6roCIAl9zLWeIRSsBRIaOl5alblYMYMXrpbxJZ7t+jtb' +
        'iT9Ldwd4cnAudmV0cBJADEZOQPQJcWj0zPjulcvH1o8WhQ9jrKzWV/mkXSHGjmzIiekkOzUcEnzmJXwJYWZZnA0jTLE30OYm' +
        'xCRXfCm9Bg==',
} as const;

const arrivalTime = new Date('2026-07-01T21:00:00.000Z');

// The reporting connection every conversion runs as. Only the pre-quorum drop diagnostic attributes to it.
const sourceNode = 'N1' as NodePublicKey;

function parsed(json: unknown): XrplStreamMessage {
    const result = parseStreamMessage(json);
    if (result.kind !== 'message') {
        throw new Error(`expected a stream message, got ${result.kind}`);
    }
    return result.message;
}

function parsedFactMessage(json: unknown): Exclude<XrplStreamMessage, { readonly type: 'ledger' }> {
    const message = parsed(json);
    if (message.type === 'ledger') {
        throw new Error('expected a validation or manifest stream message');
    }
    return message;
}

function parsedLedgerMessage(json: unknown): Extract<XrplStreamMessage, { readonly type: 'ledger' }> {
    const message = parsed(json);
    if (message.type !== 'ledger') {
        throw new Error('expected a ledger stream message');
    }
    return message;
}

interface RecordedWarn {
    readonly fields: ErrorLogFields;
    readonly message: string;
}

function recordingLogger(): { logger: Logger; warns: RecordedWarn[] } {
    const warns: RecordedWarn[] = [];
    return {
        logger: {
            debug() {},
            info() {},
            warn(fields, message) {
                warns.push({ fields, message });
            },
            error() {},
        },
        warns,
    };
}

function tamperManifestSignature(serializedManifest: string): string {
    const manifestHex = Buffer.from(serializedManifest, 'base64').toString('hex').toUpperCase();
    const tampered = manifestHex.replace('630440220134A', '630440220124A');
    if (tampered === manifestHex) {
        throw new Error('manifest signature fixture was not tampered');
    }
    return tampered;
}

function identityRejectionPayload(args: Parameters<typeof identityIngestionRejection>[0]) {
    const payload = identityIngestionRejection(args);
    return expect.objectContaining({
        observedAt: payload.observedAt,
        kind: payload.kind,
        subject: payload.subject,
        reason: payload.reason,
    });
}

// The converter requires all five wiring inputs; production always passes them. Only expectedNetworkId
// and agreedLedgerIndex are genuinely nullable at runtime (no configured network filter, no quorum yet).
const nullSigningKeys: SigningKeyResolver = { resolve: () => null };
const capturedSigningKeys = new SigningKeyResolverCache();
capturedSigningKeys.seed([
    {
        signingKey: capturedValidation.validation_public_key,
        masterKey: capturedValidation.master_key,
        seq: 2,
        domain: null,
        revoked: false,
        manifestHex: 'AA',
    },
]);
const decliningManifestBackfill: ManifestBackfill = { enqueue: () => false };

type ConvertOverrides = {
    readonly expectedNetworkId?: number | null;
    readonly agreedLedgerIndex?: number | null;
    readonly validationMaxLedgerLag?: number;
    readonly signingKeys?: SigningKeyResolver;
    readonly manifestBackfill?: ManifestBackfill;
    readonly verifyValidation?: ValidationVerifier;
};

// A default admission context that admits every fixture index in this suite (the captured index and the
// low pre-flag indexes), so conversion tests need not restate admission: the lag floors the lower bound at
// 0 and the upper bound is the captured index + slack. A quorum is presumed to have agreed an index, since
// the pre-quorum drop otherwise rejects every validation. Admission-boundary and pre-quorum-drop tests
// override agreedLedgerIndex (and validationMaxLedgerLag) explicitly; an explicit null is preserved.
const ADMITTING_AGREED_INDEX = 105308231;
const ADMITTING_MAX_LAG = 105308231;

// Production-like defaults so unrelated conversion tests exercise a validation whose signing mapping was
// already learned from a verified manifest. Identity cold-cache tests opt into nullSigningKeys explicitly.
function makeConvertContext(overrides: ConvertOverrides = {}) {
    const agreedLedgerIndex = 'agreedLedgerIndex' in overrides ? overrides.agreedLedgerIndex : ADMITTING_AGREED_INDEX;
    return {
        expectedNetworkId: overrides.expectedNetworkId ?? null,
        agreedLedgerIndex:
            agreedLedgerIndex === null || agreedLedgerIndex === undefined ? null : index(agreedLedgerIndex),
        validationMaxLedgerLag: overrides.validationMaxLedgerLag ?? ADMITTING_MAX_LAG,
        signingKeys: overrides.signingKeys ?? capturedSigningKeys,
        manifestBackfill: overrides.manifestBackfill ?? decliningManifestBackfill,
        verifyValidation: overrides.verifyValidation ?? acceptingVerifier,
    };
}

function convert(json: unknown, deduper = createValidationDeduper(), overrides: ConvertOverrides = {}) {
    const logs = recordingLogger();
    const facts = streamMessageToFacts({
        message: parsedFactMessage(json),
        node: sourceNode,
        arrivalTime,
        deduper,
        logger: logs.logger,
        ...makeConvertContext(overrides),
    });
    return { facts, warns: logs.warns, deduper };
}

function convertLedger(json: unknown, expectedNetworkId: number | null = null) {
    const logs = recordingLogger();
    const result = streamLedgerMessageToClose({
        message: parsedLedgerMessage(json),
        arrivalTime,
        expectedNetworkId,
        logger: logs.logger,
    });
    return { result, warns: logs.warns };
}

function withoutNetworkId<T extends { readonly network_id?: unknown }>(input: T): Omit<T, 'network_id'> {
    const { network_id: ignoredNetworkId, ...rest } = input;
    void ignoredNetworkId;
    return rest;
}

describe('streamMessageToFacts', () => {
    it('converts a captured validation into one fact with callback-stamped arrival time', () => {
        const { facts } = convert(capturedValidation);

        expect(facts).toHaveLength(1);
        expect(facts[0]).toMatchObject({
            table: 'validation',
            payload: {
                validatorMasterKey: 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf',
                ledgerIndex: 105308231,
                ledgerHash: 'D382A045346FC1BA91E0D7DECFA5B0FA5D6B7B024BEAC2F64931C57014E4F01E',
                status: 'partial',
                signingTime: new Date('2026-07-01T20:46:12.000Z'),
                arrivalTime,
            },
        });
        // The transient validation public key is dedup input only and is never persisted.
        expect(facts[0] !== undefined && 'validationPublicKey' in facts[0].payload).toBe(false);
    });

    it('suppresses duplicates through the deduper, keeping the first arrival only', () => {
        const deduper = createValidationDeduper();
        const first = convert(capturedValidation, deduper);
        const second = convert(capturedValidation, deduper);

        expect(first.facts).toHaveLength(1);
        expect(second.facts).toHaveLength(0);
    });

    it('rejects a forged validation before dedup can mask the honest copy, then ingests the honest copy', () => {
        const deduper = createValidationDeduper();
        const enqueued: string[] = [];
        const manifestBackfill: ManifestBackfill = {
            enqueue: (key) => {
                enqueued.push(key);
                return true;
            },
        };

        // A forged copy wins first arrival but fails signature verification: no validation fact, a
        // rate-limited diagnostic, and the dedup slot is evicted so it cannot mask the honest copy.
        const forged = convert(capturedValidation, deduper, {
            signingKeys: nullSigningKeys,
            manifestBackfill,
            verifyValidation: rejectingVerifier,
        });
        expect(forged.facts).toEqual([
            expect.objectContaining({
                table: 'collector_event',
                payload: expect.objectContaining({
                    kind: 'stream_message_rejected',
                    subject: 'validationReceived',
                    reason: 'signature_invalid',
                }),
            }),
        ]);
        expect(forged.facts.some((f) => f.table === 'validation')).toBe(false);
        expect(forged.warns).toHaveLength(1);
        expect(enqueued).toEqual([]);

        // The honest copy of the same validation still lands as first-seen: the forgery did not burn
        // the dedup key.
        const honest = convert(capturedValidation, deduper);
        expect(honest.facts).toHaveLength(1);
        expect(honest.facts[0]).toMatchObject({ table: 'validation' });
    });

    it('relayed copies of an honest validation dedup without re-verification', () => {
        const deduper = createValidationDeduper();
        let verifies = 0;
        const countingVerifier: ValidationVerifier = (raw) => {
            verifies++;
            return acceptingVerifier(raw);
        };
        const agreed = { agreedLedgerIndex: 105308231, verifyValidation: countingVerifier };

        const first = convert(capturedValidation, deduper, agreed);
        expect(first.facts.map((f) => f.table)).toEqual(['validation']);

        // Every relayed copy from other connections collapses on the dedup key before the ~2.5ms
        // signature verify runs: one verification total, no facts for the copies.
        for (let i = 0; i < 5; i++) {
            expect(convert(capturedValidation, deduper, agreed).facts).toHaveLength(0);
        }
        expect(verifies).toBe(1);
    });

    it('a junk far-future validation is pre-filtered before it can touch the deduper or verification', () => {
        const deduper = createValidationDeduper();
        const junkLedgerIndex = 4_000_000_000;
        let verifies = 0;
        const countingVerifier: ValidationVerifier = (raw) => {
            verifies++;
            return acceptingVerifier(raw);
        };
        const agreed = { agreedLedgerIndex: 105308231, verifyValidation: countingVerifier };

        const honest = convert(capturedValidation, deduper, agreed);
        expect(honest.facts.map((f) => f.table)).toEqual(['validation']);
        expect(verifies).toBe(1);

        // The junk copy sits far above the agreed index + slack. The converter pre-filter drops it before
        // the deduper and before the ~2.5ms verify, so it can neither claim a dedup slot the quorum-anchored
        // prune could not reclaim nor cost a signature check. This is the cheap guard in front of the
        // admission gate.
        const junk = convert({ ...capturedValidation, ledger_index: String(junkLedgerIndex) }, deduper, agreed);
        expect(junk.facts).toEqual([]);
        expect(verifies).toBe(1);

        // The honest validation's dedup memory is intact: a relayed copy is still deduped with no reverify.
        const relayed = convert(capturedValidation, deduper, agreed);
        expect(relayed.facts).toHaveLength(0);
        expect(verifies).toBe(1);
    });

    it('drops a far-future validation above the agreed ledger index plus the ahead slack', () => {
        const agreedIndex = 105308231;
        // Slack is 16 ledgers, so agreed + 17 is one past the shared ahead-of-quorum bound.
        const farFuture = convert(
            { ...capturedValidation, ledger_index: String(agreedIndex + 17) },
            createValidationDeduper(),
            {
                agreedLedgerIndex: agreedIndex,
                validationMaxLedgerLag: 256,
            },
        );
        // Mirrors the stale drop: no fact and no warn, only a debug log. The converter owns this production
        // admission decision. The supervisor gate remains defense in depth for partition safety.
        expect(farFuture.facts).toEqual([]);
        expect(farFuture.warns).toEqual([]);
    });

    it('admits a validation exactly at the agreed ledger index plus the ahead slack', () => {
        const agreedIndex = 105308231;
        const atSlack = convert(
            { ...capturedValidation, ledger_index: String(agreedIndex + 16) },
            createValidationDeduper(),
            {
                agreedLedgerIndex: agreedIndex,
                validationMaxLedgerLag: 256,
            },
        );
        expect(atSlack.facts[0]).toMatchObject({ table: 'validation' });
    });

    it('drops a pre-quorum validation and releases its dedup key, then admits an identical copy after quorum forms', () => {
        const deduper = createValidationDeduper();
        let verifies = 0;
        const countingVerifier: ValidationVerifier = (raw) => {
            verifies++;
            return acceptingVerifier(raw);
        };

        // No agreed index yet: the validation cannot be placed in a hot window, so only the validation row
        // is gated. Conversion still runs through signature verification, so the trust boundary is
        // preserved, and the dedup key firstSeen claimed is kept (released later when quorum forms). The
        // node-specific stream_validation_rejected diagnostic replaces the validation fact and is attributed
        // to the node.
        const preQuorum = convert(capturedValidation, deduper, {
            agreedLedgerIndex: null,
            verifyValidation: countingVerifier,
        });
        expect(preQuorum.facts).toEqual([
            expect.objectContaining({
                table: 'collector_event',
                payload: expect.objectContaining({
                    kind: 'stream_validation_rejected',
                    reason: 'no_agreed_ledger_index',
                    subject: sourceNode,
                    ledgerIndex: 105308231,
                }),
            }),
        ]);
        expect(preQuorum.facts.some((f) => f.table === 'validation')).toBe(false);
        expect(verifies).toBe(1);

        // Once a quorum agrees an index, the identical copy is still first-seen: the deduper releases the
        // startup-phase claims on the first quorum-agreed index, so the honest relay lands as a validation
        // fact rather than being suppressed as a duplicate.
        const postQuorum = convert(capturedValidation, deduper, {
            agreedLedgerIndex: 105308231,
            verifyValidation: countingVerifier,
        });
        expect(postQuorum.facts.map((f) => f.table)).toEqual(['validation']);
        expect(verifies).toBe(2);
    });

    it('collapses many pre-quorum relays onto one verify and diagnostic, then admits after quorum and dedups', () => {
        const deduper = createValidationDeduper();
        let verifies = 0;
        const countingVerifier: ValidationVerifier = (raw) => {
            verifies++;
            return acceptingVerifier(raw);
        };
        const preQuorumCtx = { agreedLedgerIndex: null, verifyValidation: countingVerifier };

        // The first pre-quorum copy claims the dedup key, pays the single signature verify, and emits the
        // node-specific stream_validation_rejected diagnostic in place of the gated validation row.
        const firstPreQuorum = convert(capturedValidation, deduper, preQuorumCtx);
        expect(firstPreQuorum.facts).toEqual([
            expect.objectContaining({
                table: 'collector_event',
                payload: expect.objectContaining({
                    kind: 'stream_validation_rejected',
                    reason: 'no_agreed_ledger_index',
                    subject: sourceNode,
                    ledgerIndex: 105308231,
                }),
            }),
        ]);

        // Every relayed pre-quorum copy from other connections collapses on the retained dedup key: no
        // second verify, no repeated diagnostic, no facts. This is the amplification the fix removes.
        for (let i = 0; i < 20; i++) {
            expect(convert(capturedValidation, deduper, preQuorumCtx).facts).toHaveLength(0);
        }
        expect(verifies).toBe(1);

        // The first quorum-agreed index releases the startup-phase claims before checking the incoming key,
        // so the identical copy is admitted as a validation fact and pays its own verify.
        const postQuorumCtx = { agreedLedgerIndex: 105308231, verifyValidation: countingVerifier };
        const postQuorum = convert(capturedValidation, deduper, postQuorumCtx);
        expect(postQuorum.facts.map((f) => f.table)).toEqual(['validation']);
        expect(verifies).toBe(2);

        // Normal post-quorum dedup is unchanged: later duplicates of the admitted validation stay
        // suppressed without a further verify.
        for (let i = 0; i < 3; i++) {
            expect(convert(capturedValidation, deduper, postQuorumCtx).facts).toHaveLength(0);
        }
        expect(verifies).toBe(2);
    });

    it('preserves attached manifest, status, and ballot facts while gating only the validation row pre-quorum', () => {
        const deduper = createValidationDeduper();
        // A full pre-flag validation carrying a manifest whose signing key misses the cold cache, so the
        // attached manifest decodes, plus a signed vote set and server version.
        const fullPreFlag = {
            ...capturedValidation,
            master_key: signedManifestFixture.masterKey,
            validation_public_key: signedManifestFixture.signingKey,
            manifest: signedManifestFixture.manifest,
            full: true,
            ledger_index: '255',
            amendments: ['0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF'],
            server_version: '1745990418282389504',
        };
        const signedBlob = { amendments: fullPreFlag.amendments, serverVersion: fullPreFlag.server_version };

        const preQuorum = convert(fullPreFlag, deduper, {
            agreedLedgerIndex: null,
            signingKeys: nullSigningKeys,
            verifyValidation: acceptingVerifierWith(signedBlob),
        });

        // Only the validation row is gated: the independently valid manifest, validator_status, and
        // amendment_vote facts all survive alongside exactly one rejection diagnostic, and no validation
        // fact is emitted.
        expect(preQuorum.facts.map((f) => f.table)).toEqual([
            'collector_event',
            'manifest',
            'validator_status',
            'amendment_vote',
        ]);
        expect(preQuorum.facts.some((f) => f.table === 'validation')).toBe(false);
        expect(preQuorum.facts[0]).toMatchObject({
            table: 'collector_event',
            payload: expect.objectContaining({
                kind: 'stream_validation_rejected',
                reason: 'no_agreed_ledger_index',
                subject: sourceNode,
                ledgerIndex: 255,
            }),
        });
        expect(preQuorum.facts[1]).toMatchObject({
            table: 'manifest',
            payload: { masterKey: signedManifestFixture.masterKey, signingKey: signedManifestFixture.signingKey },
        });
        expect(preQuorum.facts[2]).toMatchObject({ table: 'validator_status', payload: { flagLedgerIndex: 256 } });
        expect(preQuorum.facts[3]).toMatchObject({ table: 'amendment_vote', payload: { flagLedgerIndex: 256 } });

        // The first quorum-agreed call clears retained startup-phase dedup claims before checking this
        // identical copy, so it persists once quorum forms.
        const postQuorum = convert(fullPreFlag, deduper, {
            agreedLedgerIndex: 105308231,
            signingKeys: nullSigningKeys,
            verifyValidation: acceptingVerifierWith(signedBlob),
        });
        expect(postQuorum.facts.filter((f) => f.table === 'validation')).toHaveLength(1);
        expect(postQuorum.facts[0]).toMatchObject({
            table: 'validation',
            payload: { validatorMasterKey: signedManifestFixture.masterKey, ledgerIndex: 255, status: 'full' },
        });
    });

    it('emits a verified validation-carried manifest from a duplicate without a second validation fact', () => {
        const deduper = createValidationDeduper();
        const validationWithoutManifest = {
            ...capturedValidation,
            master_key: signedManifestFixture.signingKey,
            validation_public_key: signedManifestFixture.signingKey,
        };
        const validationWithManifest = { ...validationWithoutManifest, manifest: signedManifestFixture.manifest };

        const first = convert(validationWithoutManifest, deduper);
        const second = convert(validationWithManifest, deduper);

        expect(first.facts.map((f) => f.table)).toEqual(['validation']);
        expect(second.facts.map((f) => f.table)).toEqual(['manifest']);
        expect(second.facts[0]).toMatchObject({
            table: 'manifest',
            payload: {
                masterKey: signedManifestFixture.masterKey,
                seq: 1,
                signingKey: signedManifestFixture.signingKey,
                domain: 'xrp.vet',
                revoked: false,
                manifestHex: expect.any(String),
            },
        });
        expect(second.warns).toEqual([]);
    });

    it('skips the attached-manifest decode when the signing-key cache already resolves the validation', () => {
        // A relayed copy carries a manifest for a signing key the cache already attributes from
        // previously accepted evidence. The decode (up to two ~2.5ms signature verifies) is redundant and
        // must be short-circuited. The manifest here is tampered: if the decoder ran it would emit a
        // signature_verification_failed reject, so its ABSENCE proves the verify was skipped.
        const relayedReplay = {
            ...capturedValidation,
            master_key: signedManifestFixture.masterKey,
            validation_public_key: signedManifestFixture.signingKey,
            manifest: tamperManifestSignature(signedManifestFixture.manifest),
        };
        const signingKeys = new SigningKeyResolverCache();
        signingKeys.seed([
            {
                signingKey: signedManifestFixture.signingKey,
                masterKey: signedManifestFixture.masterKey,
                seq: 1,
                domain: null,
                revoked: false,
                manifestHex: 'AA',
            },
        ]);

        const { facts, warns } = convert(relayedReplay, createValidationDeduper(), { signingKeys });

        // Only the validation fact: no manifest fact and no reject diagnostic, so the tampered blob was
        // never decoded or verified.
        expect(facts.map((f) => f.table)).toEqual(['validation']);
        expect(facts[0]).toMatchObject({
            table: 'validation',
            payload: { validatorMasterKey: signedManifestFixture.masterKey },
        });
        expect(warns).toEqual([]);
    });

    it('still decodes and emits an attached manifest whose signing key the cache does not resolve', () => {
        // A real key rotation arrives under a NEW signing key that misses the cache (here the cache
        // resolves only an unrelated signing key), so the attached manifest is still decoded, verified,
        // and emitted: the short-circuit must not suppress genuinely new identity evidence.
        const rotation = {
            ...capturedValidation,
            master_key: signedManifestFixture.masterKey,
            validation_public_key: signedManifestFixture.signingKey,
            manifest: signedManifestFixture.manifest,
        };
        const signingKeys = new SigningKeyResolverCache();
        signingKeys.seed([
            {
                signingKey: capturedValidation.validation_public_key,
                masterKey: capturedValidation.master_key,
                seq: 2,
                domain: null,
                revoked: false,
                manifestHex: 'AA',
            },
        ]);

        const { facts, warns } = convert(rotation, createValidationDeduper(), { signingKeys });

        expect(facts.map((f) => f.table)).toEqual(['validation', 'manifest']);
        expect(facts[0]).toMatchObject({
            table: 'validation',
            payload: { validatorMasterKey: signedManifestFixture.masterKey },
        });
        expect(facts[1]).toMatchObject({
            table: 'manifest',
            payload: {
                masterKey: signedManifestFixture.masterKey,
                signingKey: signedManifestFixture.signingKey,
                manifestHex: expect.any(String),
            },
        });
        expect(warns).toEqual([]);
    });

    it('accepts a no-master-key validation as self-signed without requesting backfill', () => {
        const withoutMasterKey: Record<string, unknown> = { ...capturedValidation };
        delete withoutMasterKey.master_key;
        const enqueued: string[] = [];
        const manifestBackfill: ManifestBackfill = {
            enqueue: (key) => {
                enqueued.push(key);
                return true;
            },
        };

        const { facts, warns } = convert(withoutMasterKey, createValidationDeduper(), {
            signingKeys: nullSigningKeys,
            manifestBackfill,
        });

        expect(facts.map((fact) => fact.table)).toEqual(['validation']);
        expect(facts[0]).toMatchObject({
            table: 'validation',
            payload: { validatorMasterKey: capturedValidation.validation_public_key },
        });
        expect(enqueued).toEqual([]);
        expect(warns).toEqual([]);
    });

    it('does not enqueue manifest backfill when wire master_key matches the validation key', () => {
        const selfSigned = { ...capturedValidation, master_key: capturedValidation.validation_public_key };
        const enqueued: string[] = [];
        const manifestBackfill: ManifestBackfill = {
            enqueue: (key) => {
                enqueued.push(key);
                return true;
            },
        };

        const { facts, warns } = convert(selfSigned, createValidationDeduper(), {
            signingKeys: nullSigningKeys,
            manifestBackfill,
        });

        expect(facts.map((f) => f.table)).toEqual(['validation']);
        expect(facts[0]).toMatchObject({
            table: 'validation',
            payload: { validatorMasterKey: capturedValidation.validation_public_key },
        });
        expect(enqueued).toEqual([]);
        expect(warns).toEqual([]);
    });

    it('rejects an unverified distinct master claim and releases dedup for a later verified copy', () => {
        const deduper = createValidationDeduper();
        const signingKeys = new SigningKeyResolverCache();
        const withDerivedFacts = {
            ...capturedValidation,
            full: true,
            ledger_index: '255',
        };
        const verifyValidation = acceptingVerifierWith({
            amendments: ['0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF'],
            serverVersion: '1745990418282389504',
        });
        const enqueued: string[] = [];
        const manifestBackfill: ManifestBackfill = {
            enqueue: (key) => {
                enqueued.push(key);
                return true;
            },
        };

        const first = convert(withDerivedFacts, deduper, { signingKeys, manifestBackfill, verifyValidation });

        expect(first.facts).toEqual([
            expect.objectContaining({
                table: 'collector_event',
                payload: expect.objectContaining({
                    kind: 'stream_message_rejected',
                    subject: 'validationReceived',
                    reason: 'unresolved_signing_key',
                }),
            }),
        ]);
        expect(enqueued).toEqual([capturedValidation.validation_public_key]);
        expect(first.warns).toEqual([]);

        signingKeys.seed([
            {
                signingKey: capturedValidation.validation_public_key,
                masterKey: capturedValidation.master_key,
                seq: 2,
                domain: null,
                revoked: false,
                manifestHex: 'AA',
            },
        ]);
        const second = convert(withDerivedFacts, deduper, { signingKeys, manifestBackfill, verifyValidation });
        expect(second.facts.map((fact) => fact.table)).toEqual(['validation', 'validator_status', 'amendment_vote']);
    });

    it('emits one unresolved-key diagnostic per new manifest-backfill attempt window', () => {
        const deduper = createValidationDeduper();
        const signingKeys = new SigningKeyResolverCache();
        const enqueued: string[] = [];
        const manifestBackfill: ManifestBackfill = {
            enqueue: (key) => {
                enqueued.push(key);
                return enqueued.length === 1;
            },
        };

        const first = convert(capturedValidation, deduper, { signingKeys, manifestBackfill });
        const relayedCopy = convert(capturedValidation, deduper, { signingKeys, manifestBackfill });

        expect(first.facts).toEqual([
            expect.objectContaining({
                table: 'collector_event',
                payload: expect.objectContaining({
                    kind: 'stream_message_rejected',
                    subject: 'validationReceived',
                    reason: 'unresolved_signing_key',
                }),
            }),
        ]);
        expect(first.warns).toEqual([]);
        expect(relayedCopy.facts).toEqual([]);
        expect(relayedCopy.warns).toEqual([]);
        // Every unresolved copy asks the backfill seam, so a later copy can open a new window after backoff.
        expect(enqueued).toEqual([capturedValidation.validation_public_key, capturedValidation.validation_public_key]);
    });

    it('uses a verified validation-carried manifest for attribution without backfill', () => {
        const withoutMasterKey: Record<string, unknown> = {
            ...capturedValidation,
            validation_public_key: signedManifestFixture.signingKey,
            manifest: signedManifestFixture.manifest,
        };
        delete withoutMasterKey.master_key;
        const enqueued: string[] = [];
        const manifestBackfill: ManifestBackfill = {
            enqueue: (key) => {
                enqueued.push(key);
                return true;
            },
        };

        const { facts, warns } = convert(withoutMasterKey, createValidationDeduper(), { manifestBackfill });

        expect(facts.map((f) => f.table)).toEqual(['validation', 'manifest']);
        expect(facts[0]).toMatchObject({
            table: 'validation',
            payload: { validatorMasterKey: signedManifestFixture.masterKey },
        });
        expect(facts[1]).toMatchObject({
            table: 'manifest',
            payload: {
                masterKey: signedManifestFixture.masterKey,
                seq: 1,
                signingKey: signedManifestFixture.signingKey,
                domain: 'xrp.vet',
                revoked: false,
                manifestHex: expect.any(String),
            },
        });
        expect(enqueued).toEqual([]);
        expect(warns).toEqual([]);
    });

    it('emits an unrelated verified attached manifest while keeping a no-master validation self-signed', () => {
        // The verified manifest's signing key does not match this validation's signing key, so it cannot
        // resolve attribution. The independent manifest is still stored while the validation follows the
        // no-master-key self-signed contract, without opening a backfill window.
        const withUnrelatedManifest: Record<string, unknown> = {
            ...capturedValidation,
            manifest: signedManifestFixture.manifest,
        };
        delete withUnrelatedManifest.master_key;
        const enqueued: string[] = [];
        const manifestBackfill: ManifestBackfill = {
            enqueue: (key) => {
                enqueued.push(key);
                return true;
            },
        };

        const { facts, warns } = convert(withUnrelatedManifest, createValidationDeduper(), {
            signingKeys: nullSigningKeys,
            manifestBackfill,
        });

        expect(facts.map((f) => f.table)).toEqual(['validation', 'manifest']);
        expect(facts[0]).toMatchObject({
            table: 'validation',
            payload: { validatorMasterKey: capturedValidation.validation_public_key },
        });
        expect(facts[1]).toMatchObject({
            table: 'manifest',
            payload: { masterKey: signedManifestFixture.masterKey, signingKey: signedManifestFixture.signingKey },
        });
        expect(enqueued).toEqual([]);
        expect(warns).toEqual([]);
    });

    it('attributes to the verified manifest master and flags a conflicting wire master_key', () => {
        const conflictingMasterKey = documentedShapeManifest.master_key;
        const withConflictingClaim = {
            ...capturedValidation,
            validation_public_key: signedManifestFixture.signingKey,
            master_key: conflictingMasterKey,
            manifest: signedManifestFixture.manifest,
        };
        const enqueued: string[] = [];
        const manifestBackfill: ManifestBackfill = {
            enqueue: (key) => {
                enqueued.push(key);
                return true;
            },
        };

        const { facts, warns } = convert(withConflictingClaim, createValidationDeduper(), { manifestBackfill });

        // The verified manifest outranks the wire claim: attribution uses the blob's master (M1),
        // while the conflicting claim (M2) only feeds the mismatch diagnostic.
        expect(facts.map((f) => f.table)).toEqual(['validation', 'manifest', 'collector_event']);
        expect(facts[0]).toMatchObject({
            table: 'validation',
            payload: { validatorMasterKey: signedManifestFixture.masterKey },
        });
        expect(facts[1]).toMatchObject({
            table: 'manifest',
            payload: { masterKey: signedManifestFixture.masterKey, signingKey: signedManifestFixture.signingKey },
        });
        expect(facts[2]).toMatchObject({
            table: 'collector_event',
            payload: identityRejectionPayload({
                observedAt: arrivalTime,
                subject: conflictingMasterKey,
                reason: IdentityIngestionEventReason.signingKeyMasterMismatch,
            }),
        });
        // Verified manifest evidence resolves attribution, so no backfill window is opened.
        expect(enqueued).toEqual([]);
        expect(warns).toHaveLength(1);
        expect(warns[0]?.message).toBe('stream validation attribution mismatch');
    });

    it('records a diagnostic for a bad validation-carried manifest without dropping the validation', () => {
        const withBadManifest = {
            ...capturedValidation,
            master_key: capturedValidation.validation_public_key,
            manifest: 'not-a-manifest',
        };

        const { facts, warns } = convert(withBadManifest, createValidationDeduper(), {
            signingKeys: nullSigningKeys,
        });

        expect(facts.map((f) => f.table)).toEqual(['validation', 'collector_event']);
        expect(facts[0]).toMatchObject({
            table: 'validation',
            payload: { validatorMasterKey: capturedValidation.validation_public_key },
        });
        expect(facts[1]).toMatchObject({
            table: 'collector_event',
            payload: {
                kind: 'stream_message_rejected',
                subject: 'validationReceived',
                reason: 'invalid_manifest_binary',
            },
        });
        expect(warns).toHaveLength(1);
    });

    it('resolves a validation without master_key through the signing-key cache', () => {
        const withoutMasterKey: Record<string, unknown> = { ...capturedValidation };
        delete withoutMasterKey.master_key;
        const signingKeys = new SigningKeyResolverCache();
        signingKeys.seed([
            {
                signingKey: capturedValidation.validation_public_key,
                masterKey: capturedValidation.master_key,
                seq: 2,
                domain: null,
                revoked: false,
                manifestHex: 'AA',
            },
        ]);

        const { facts } = convert(withoutMasterKey, createValidationDeduper(), { signingKeys });

        expect(facts).toHaveLength(1);
        expect(facts[0]).toMatchObject({
            table: 'validation',
            payload: { validatorMasterKey: capturedValidation.master_key },
        });
    });

    it('resolves through the signing-key cache and cleanly accepts when the wire master_key is malformed', () => {
        // The seeded cache resolves the signing key, so verified evidence attributes the validation. The
        // malformed wire master_key cannot be parsed, so the mismatch check finds nothing to compare and
        // the accept stays clean: attribution uses the cache master, with no mismatch diagnostic and no
        // rejection. A cold cache would instead reject this same blob as invalid_master_key.
        const malformedClaim = { ...capturedValidation, master_key: 'not-a-key' };
        const signingKeys = new SigningKeyResolverCache();
        signingKeys.seed([
            {
                signingKey: capturedValidation.validation_public_key,
                masterKey: capturedValidation.master_key,
                seq: 2,
                domain: null,
                revoked: false,
                manifestHex: 'AA',
            },
        ]);

        const { facts, warns } = convert(malformedClaim, createValidationDeduper(), { signingKeys });

        expect(facts).toHaveLength(1);
        expect(facts[0]).toMatchObject({
            table: 'validation',
            payload: { validatorMasterKey: capturedValidation.master_key },
        });
        expect(facts.some((f) => f.table === 'collector_event')).toBe(false);
        expect(warns).toHaveLength(0);
    });

    it('records a first-seen validation when signing-key attribution disagrees with the claimed master', () => {
        const claimedMasterKey = signedManifestFixture.masterKey;
        const mismatchedValidation = { ...capturedValidation, master_key: claimedMasterKey };
        const deduper = createValidationDeduper();
        const signingKeys = new SigningKeyResolverCache();
        signingKeys.seed([
            {
                signingKey: capturedValidation.validation_public_key,
                masterKey: capturedValidation.master_key,
                seq: 2,
                domain: null,
                revoked: false,
                manifestHex: 'AA',
            },
        ]);

        const first = convert(mismatchedValidation, deduper, { signingKeys });
        const second = convert(mismatchedValidation, deduper, { signingKeys });

        // Verified cache wins attribution (M1); the claimed master (M2) only feeds the diagnostic.
        expect(first.facts).toEqual([
            expect.objectContaining({
                table: 'validation',
                payload: expect.objectContaining({ validatorMasterKey: capturedValidation.master_key }),
            }),
            expect.objectContaining({
                table: 'collector_event',
                payload: identityRejectionPayload({
                    observedAt: arrivalTime,
                    subject: claimedMasterKey,
                    reason: IdentityIngestionEventReason.signingKeyMasterMismatch,
                }),
            }),
        ]);
        expect(first.warns).toHaveLength(1);
        expect(first.warns[0]?.message).toBe('stream validation attribution mismatch');
        expect(first.warns[0]?.fields).toMatchObject({
            module: 'streams',
            data: {
                streamType: 'validationReceived',
                reason: IdentityIngestionEventReason.signingKeyMasterMismatch,
            },
        });
        expect(second.facts).toHaveLength(0);
        expect(second.warns).toHaveLength(0);
    });

    it('does not mutate the signing-key cache from a blobless manifest', () => {
        const withoutMasterKey: Record<string, unknown> = { ...capturedValidation };
        delete withoutMasterKey.master_key;
        const signingKeys = new SigningKeyResolverCache();
        signingKeys.seed([
            {
                signingKey: capturedValidation.validation_public_key,
                masterKey: capturedValidation.master_key,
                seq: 2,
                domain: null,
                revoked: false,
                manifestHex: 'AA',
            },
        ]);
        const { facts: manifestFacts } = convert(
            { ...documentedShapeManifest, seq: 3, signing_key: 'n94a894ARPe5RdcaRgdMBB9gG9ukS5mqsd7q2oNmC1NKqtZqEJnb' },
            createValidationDeduper(),
            { signingKeys },
        );
        expect(manifestFacts[0]).toMatchObject({ table: 'manifest' });

        const { facts } = convert(withoutMasterKey, createValidationDeduper(), { signingKeys });

        expect(facts).toHaveLength(1);
        expect(facts[0]).toMatchObject({
            table: 'validation',
            payload: { validatorMasterKey: capturedValidation.master_key },
        });
    });

    it('rejects a validation with an invalid master key without burning the dedup key', () => {
        const deduper = createValidationDeduper();
        const bad = convert({ ...capturedValidation, master_key: 'not-a-key' }, deduper, {
            signingKeys: nullSigningKeys,
        });
        expect(bad.facts[0]).toMatchObject({
            table: 'collector_event',
            payload: { kind: 'stream_message_rejected', reason: 'invalid_master_key' },
        });

        // A valid copy of the same validation from another node is still recorded.
        const good = convert(capturedValidation, deduper);
        expect(good.facts[0]).toMatchObject({ table: 'validation' });
    });

    it('rejects stream messages for another network when network_id is present', () => {
        const validation = convert({ ...capturedValidation, network_id: 1 }, createValidationDeduper(), {
            expectedNetworkId: 0,
        });
        expect(validation.facts[0]).toMatchObject({
            table: 'collector_event',
            payload: { kind: 'stream_message_rejected', subject: 'validationReceived', reason: 'network_id_mismatch' },
        });

        const ledger = convertLedger({ ...capturedLedgerClosed, network_id: 1 }, 0);
        expect(ledger.result).toMatchObject({
            kind: 'rejected',
            fact: {
                table: 'collector_event',
                payload: { kind: 'stream_message_rejected', subject: 'ledgerClosed', reason: 'network_id_mismatch' },
            },
        });
    });

    it('accepts validation, ledger, and manifest messages when network_id is missing', () => {
        const validation = convert(withoutNetworkId(capturedValidation), createValidationDeduper(), {
            expectedNetworkId: 0,
        });
        expect(validation.facts[0]).toMatchObject({ table: 'validation' });

        const ledger = convertLedger(withoutNetworkId(capturedLedgerClosed), 0);
        expect(ledger.result).toMatchObject({ kind: 'close' });

        const manifest = convert(documentedShapeManifest, createValidationDeduper(), { expectedNetworkId: 0 });
        expect(manifest.facts[0]).toMatchObject({ table: 'manifest' });
    });

    it('ignores stale validations behind the latest observed ledger window', () => {
        const stale = convert({ ...capturedValidation, ledger_index: '105307000' }, createValidationDeduper(), {
            agreedLedgerIndex: 105308231,
            validationMaxLedgerLag: 256,
        });
        expect(stale.facts).toEqual([]);
        expect(stale.warns).toEqual([]);

        const current = convert(capturedValidation, createValidationDeduper(), {
            agreedLedgerIndex: 105308231,
            validationMaxLedgerLag: 256,
        });
        expect(current.facts[0]).toMatchObject({ table: 'validation' });
    });

    it('uppercases a lowercase ledger hash before validation and persistence', () => {
        const lowercase = { ...capturedValidation, ledger_hash: capturedValidation.ledger_hash.toLowerCase() };

        const { facts } = convert(lowercase);

        expect(facts[0]).toMatchObject({
            table: 'validation',
            payload: { ledgerHash: capturedValidation.ledger_hash },
        });
    });

    it('converts a captured ledger close, ignoring fee and reserve fields', () => {
        const { result } = convertLedger(capturedLedgerClosed);

        expect(result).toMatchObject({
            kind: 'close',
            close: {
                ledgerIndex: 105308231,
                closeTime: new Date('2026-07-01T20:46:11.000Z'),
                ledgerHash: 'D382A045346FC1BA91E0D7DECFA5B0FA5D6B7B024BEAC2F64931C57014E4F01E',
                txnCount: 31,
                // `ledgerClosed` carries no parent hash, so a live close is normalized with a null parent.
            },
        });
        if (result.kind !== 'close') throw new Error('expected a normalized ledger close');
        expect('firstCorroboratedAt' in result.close).toBe(false);
        expect('feeBase' in result.close).toBe(false);
        expect('reserveBase' in result.close).toBe(false);
    });

    it('dedups a lowercase hash copy against its uppercase original', () => {
        const deduper = createValidationDeduper();
        const lowercase = { ...capturedValidation, ledger_hash: capturedValidation.ledger_hash.toLowerCase() };

        const first = convert(lowercase, deduper);
        const second = convert(capturedValidation, deduper);

        expect(first.facts).toHaveLength(1);
        expect(second.facts).toHaveLength(0);
    });

    it('converts a verified signed manifest blob into a changelog fact and leaves attribution to the supervisor', () => {
        const applied: unknown[] = [];
        const signingKeys: SigningKeyResolver & ManifestCacheSink = {
            resolve: () => null,
            applyManifest: (manifest) => applied.push(manifest),
        };

        const { facts } = convert(
            {
                type: 'manifestReceived',
                master_key: signedManifestFixture.masterKey,
                signing_key: signedManifestFixture.signingKey,
                seq: 1,
                manifest: signedManifestFixture.manifest,
            },
            createValidationDeduper(),
            { signingKeys },
        );

        expect(facts).toHaveLength(1);
        expect(facts[0]).toMatchObject({
            table: 'manifest',
            payload: {
                masterKey: signedManifestFixture.masterKey,
                seq: 1,
                observedAt: arrivalTime,
                signingKey: signedManifestFixture.signingKey,
                domain: 'xrp.vet',
                revoked: false,
                manifestHex: expect.any(String),
            },
        });
        // Post-enqueue application is the supervisor's job; the converter only marks verified
        // evidence with a non-null manifestHex.
        expect(applied).toHaveLength(0);
    });

    it('converts a verified signed manifest revocation blob from the stream', () => {
        const { facts } = convert(
            { type: 'manifestReceived', manifest: signedManifestRevocation },
            createValidationDeduper(),
        );

        expect(facts).toEqual([
            expect.objectContaining({
                table: 'manifest',
                payload: expect.objectContaining({
                    evidence: 'verified',
                    seq: 0xffffffff,
                    signingKey: null,
                    revoked: true,
                    manifestHex: expect.any(String),
                }),
            }),
        ]);
    });

    it('uses a verified blob when redundant outer manifest fields are omitted', () => {
        const { facts } = convert(
            { type: 'manifestReceived', manifest: signedManifestFixture.manifest },
            createValidationDeduper(),
        );

        expect(facts).toEqual([
            expect.objectContaining({
                table: 'manifest',
                payload: expect.objectContaining({
                    evidence: 'verified',
                    masterKey: signedManifestFixture.masterKey,
                    seq: 1,
                    signingKey: signedManifestFixture.signingKey,
                }),
            }),
        ]);
    });

    it('uses verified blob fields when optional outer claims are malformed', () => {
        const { facts } = convert(
            {
                type: 'manifestReceived',
                manifest: signedManifestFixture.manifest,
                master_key: { malformed: true },
                seq: 'not-a-sequence',
            },
            createValidationDeduper(),
        );

        expect(facts).toEqual([
            expect.objectContaining({
                table: 'manifest',
                payload: expect.objectContaining({
                    evidence: 'verified',
                    masterKey: signedManifestFixture.masterKey,
                    seq: 1,
                }),
            }),
        ]);
    });

    it('rejects a verified manifest from another configured network', () => {
        const { facts } = convert(
            { type: 'manifestReceived', manifest: signedManifestFixture.manifest, network_id: 1 },
            createValidationDeduper(),
            { expectedNetworkId: 0 },
        );

        expect(facts).toEqual([
            expect.objectContaining({
                table: 'collector_event',
                payload: expect.objectContaining({
                    kind: 'stream_message_rejected',
                    subject: 'manifestReceived',
                    reason: 'network_id_mismatch',
                }),
            }),
        ]);
    });

    it('keeps verified manifest evidence and diagnoses a parseable divergent outer claim', () => {
        const { facts } = convert(
            {
                type: 'manifestReceived',
                manifest: signedManifestFixture.manifest,
                seq: 2,
            },
            createValidationDeduper(),
        );

        expect(facts.map((fact) => fact.table)).toEqual(['manifest', 'collector_event']);
        expect(facts[1]).toMatchObject({
            payload: {
                kind: 'identity_ingestion_rejected',
                reason: IdentityIngestionEventReason.manifestClaimMismatch,
            },
        });
    });

    it('rejects a tampered signed manifest blob without applying attribution', () => {
        const applied: unknown[] = [];
        const signingKeys: SigningKeyResolver & ManifestCacheSink = {
            resolve: () => null,
            applyManifest: (manifest) => applied.push(manifest),
        };

        const { facts, warns } = convert(
            {
                type: 'manifestReceived',
                master_key: signedManifestFixture.masterKey,
                signing_key: signedManifestFixture.signingKey,
                seq: 1,
                manifest: tamperManifestSignature(signedManifestFixture.manifest),
            },
            createValidationDeduper(),
            { signingKeys },
        );

        expect(facts).toEqual([
            expect.objectContaining({
                table: 'collector_event',
                payload: expect.objectContaining({
                    kind: 'stream_message_rejected',
                    subject: 'manifestReceived',
                    reason: 'signature_verification_failed',
                }),
            }),
        ]);
        expect(warns).toHaveLength(1);
        expect(applied).toHaveLength(0);
    });

    it('stores a verified manifest under its verified master and flags a divergent wire master_key', () => {
        const applied: unknown[] = [];
        const signingKeys: SigningKeyResolver & ManifestCacheSink = {
            resolve: () => null,
            applyManifest: (manifest) => applied.push(manifest),
        };

        const { facts, warns } = convert(
            {
                type: 'manifestReceived',
                // A valid master key that is not the one the signature-verified blob decodes to. The
                // verified blob is authoritative: a lying relayer must not suppress a legitimate manifest.
                master_key: documentedShapeManifest.master_key,
                signing_key: signedManifestFixture.signingKey,
                seq: 1,
                manifest: signedManifestFixture.manifest,
            },
            createValidationDeduper(),
            { signingKeys },
        );

        // The manifest is stored under the VERIFIED master, and the divergent wire claim only feeds a
        // low-severity mismatch diagnostic keyed on the claimed master.
        expect(facts.map((f) => f.table)).toEqual(['manifest', 'collector_event']);
        expect(facts[0]).toMatchObject({
            table: 'manifest',
            payload: { masterKey: signedManifestFixture.masterKey, signingKey: signedManifestFixture.signingKey },
        });
        expect(facts[1]).toMatchObject({
            table: 'collector_event',
            payload: identityRejectionPayload({
                observedAt: arrivalTime,
                subject: documentedShapeManifest.master_key,
                reason: IdentityIngestionEventReason.manifestMasterMismatch,
            }),
        });
        expect(warns).toHaveLength(1);
        expect(warns[0]?.message).toBe('stream manifest wire master_key mismatch');
        // Attribution stays the supervisor's job: the converter never applies the manifest to the cache.
        expect(applied).toHaveLength(0);
    });

    it('converts a blobless normalized manifest into a changelog fact without applying attribution', () => {
        const applied: unknown[] = [];
        const signingKeys: SigningKeyResolver & ManifestCacheSink = {
            resolve: () => null,
            applyManifest: (manifest) => applied.push(manifest),
        };

        const { facts } = convert(documentedShapeManifest, createValidationDeduper(), { signingKeys });

        expect(facts).toHaveLength(1);
        expect(facts[0]).toMatchObject({
            table: 'manifest',
            payload: {
                masterKey: 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf',
                seq: 2,
                observedAt: arrivalTime,
                signingKey: 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc',
                domain: 'example.com',
                revoked: false,
            },
        });
        expect(applied).toHaveLength(0);
    });

    it('stores a revocation manifest with a null signing key', () => {
        const revocation = {
            type: 'manifestReceived',
            master_key: documentedShapeManifest.master_key,
            seq: 4294967295,
        };

        const { facts } = convert(revocation);

        expect(facts[0]).toMatchObject({
            table: 'manifest',
            payload: { seq: 4294967295, signingKey: null, revoked: true },
        });
    });

    it('stores a partial blobless manifest as an unverified claim', () => {
        const missingSigningKey = { type: 'manifestReceived', master_key: documentedShapeManifest.master_key, seq: 3 };

        const { facts, warns } = convert(missingSigningKey);

        expect(facts[0]).toMatchObject({
            table: 'manifest',
            payload: { evidence: 'claim', seq: 3, signingKey: null, revoked: false },
        });
        expect(warns).toHaveLength(0);
    });

    it('emits validator status and amendment yes-vote facts from full pre-flag validations', () => {
        const withBallot = {
            ...capturedValidation,
            full: true,
            ledger_index: '255',
            amendments: ['0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF'],
            base_fee: 10,
            reserve_base: 1000000,
            reserve_inc: 200000,
            server_version: '1745990418282389504',
        };

        // The signed blob decodes the same vote set and version the fixture declares.
        const { facts } = convert(withBallot, createValidationDeduper(), {
            verifyValidation: acceptingVerifierWith({
                amendments: withBallot.amendments,
                serverVersion: withBallot.server_version,
            }),
        });

        expect(facts.map((f) => f.table)).toEqual(['validation', 'validator_status', 'amendment_vote']);
        expect(facts[1]).toMatchObject({
            table: 'validator_status',
            payload: { version: '1745990418282389504', flagLedgerIndex: 256 },
        });
        expect(facts[2]).toMatchObject({
            table: 'amendment_vote',
            payload: {
                amendmentIds: ['0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF'],
                flagLedgerIndex: 256,
            },
        });
    });

    it('emits an empty-set amendment vote when a full pre-flag validation omits Amendments', () => {
        // rippled omits the Amendments field when the validator votes for nothing. On a full pre-flag
        // validation that absence is a vote for nothing, so the observation must carry an empty set,
        // letting the deriver flip a prior yes to no.
        const withoutBallot = {
            ...capturedValidation,
            full: true,
            ledger_index: '255',
        };

        const { facts } = convert(withoutBallot);

        expect(facts.map((f) => f.table)).toEqual(['validation', 'amendment_vote']);
        expect(facts[1]).toMatchObject({
            table: 'amendment_vote',
            payload: {
                amendmentIds: [],
                flagLedgerIndex: 256,
            },
        });
    });

    it('does not emit an amendment vote for a non-pre-flag full validation without Amendments', () => {
        // Absent Amendments on a full validation that is not pre-flag is "no signal", not an empty
        // vote set: only pre-flag validations carry a vote decision.
        const nonPreFlag = {
            ...capturedValidation,
            full: true,
            ledger_index: '105308230',
        };

        const { facts } = convert(nonPreFlag);

        expect(facts.map((f) => f.table)).toEqual(['validation']);
        expect(facts.some((f) => f.table === 'amendment_vote')).toBe(false);
    });

    it('does not emit an amendment vote for a partial validation without Amendments', () => {
        const { facts } = convert({ ...capturedValidation, ledger_index: '255' });

        expect(facts.map((f) => f.table)).toEqual(['validation']);
        expect(facts.some((f) => f.table === 'amendment_vote')).toBe(false);
    });

    it('reports invalid server versions without dropping the base validation', () => {
        const withInvalidVersion = {
            ...capturedValidation,
            full: true,
            ledger_index: '255',
            server_version: 'not-a-decimal',
        };

        const { facts } = convert(withInvalidVersion, createValidationDeduper(), {
            verifyValidation: acceptingVerifierWith({ serverVersion: withInvalidVersion.server_version }),
        });

        // The invalid version is discarded but the base validation is stored, and a full pre-flag
        // validation with no Amendments still emits its empty vote set.
        expect(facts.map((f) => f.table)).toEqual(['validation', 'collector_event', 'amendment_vote']);
        expect(facts.some((f) => f.table === 'validator_status')).toBe(false);
        // The base validation is stored, so this is an identity diagnostic keyed on the master, not
        // a stream_message_rejected.
        expect(facts[1]).toMatchObject({
            payload: {
                kind: 'identity_ingestion_rejected',
                subject: capturedValidation.master_key,
                reason: IdentityIngestionEventReason.invalidServerVersion,
            },
        });
    });

    it('reports invalid amendment ids and returns facts built before the bad amendment', () => {
        const withInvalidAmendment = {
            ...capturedValidation,
            full: true,
            ledger_index: '255',
            amendments: ['not-an-amendment'],
            server_version: '1745990418282389504',
        };

        const { facts } = convert(withInvalidAmendment, createValidationDeduper(), {
            verifyValidation: acceptingVerifierWith({
                amendments: withInvalidAmendment.amendments,
                serverVersion: withInvalidAmendment.server_version,
            }),
        });

        expect(facts.map((f) => f.table)).toEqual(['validation', 'validator_status', 'collector_event']);
        expect(facts.some((f) => f.table === 'amendment_vote')).toBe(false);
        expect(facts[2]).toMatchObject({
            payload: {
                kind: 'identity_ingestion_rejected',
                subject: capturedValidation.master_key,
                reason: IdentityIngestionEventReason.invalidAmendmentId,
            },
        });
    });

    it('reports off-cadence flag signals without dropping the base validation', () => {
        const withBallot = {
            ...capturedValidation,
            full: true,
            amendments: ['0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF'],
            server_version: '1745990418282389504',
        };

        // The signed blob carries a vote set and version on a non-pre-flag validation: off-cadence.
        const { facts } = convert(withBallot, createValidationDeduper(), {
            verifyValidation: acceptingVerifierWith({
                amendments: withBallot.amendments,
                serverVersion: withBallot.server_version,
            }),
        });

        expect(facts.map((f) => f.table)).toEqual(['validation', 'collector_event']);
        expect(facts[1]).toMatchObject({
            payload: {
                kind: 'identity_ingestion_rejected',
                subject: capturedValidation.master_key,
                reason: 'off_cadence_flag_signal',
            },
        });
    });

    it('builds validator status from the verified server version, ignoring a divergent envelope echo', () => {
        const verifiedVersion = '1745990418282389504';
        const withForgedEcho = {
            ...capturedValidation,
            full: true,
            ledger_index: '255',
            // A relayer echo that disagrees with the signed blob: it is now dropped at the parser as a
            // tolerated-unknown wire key and never reaches raw, and the status fact is built from the blob.
            server_version: '999999999999999999',
        };

        const { facts } = convert(withForgedEcho, createValidationDeduper(), {
            verifyValidation: acceptingVerifierWith({ serverVersion: verifiedVersion }),
        });

        expect(facts.map((f) => f.table)).toEqual(['validation', 'validator_status', 'amendment_vote']);
        expect(facts[1]).toMatchObject({
            table: 'validator_status',
            payload: { version: verifiedVersion, flagLedgerIndex: 256 },
        });
    });

    it('emits no validator status when the verified blob omits the version despite an envelope echo', () => {
        const withEchoOnly = {
            ...capturedValidation,
            full: true,
            ledger_index: '255',
            server_version: '1745990418282389504',
        };

        const { facts } = convert(withEchoOnly, createValidationDeduper(), {
            verifyValidation: acceptingVerifierWith({ serverVersion: null }),
        });

        // Pre-flag full validation with no verified version: the empty vote set still lands, but no
        // validator_status fact is built from the untrusted echo.
        expect(facts.map((f) => f.table)).toEqual(['validation', 'amendment_vote']);
        expect(facts.some((f) => f.table === 'validator_status')).toBe(false);
    });

    it('does not flag off-cadence when the envelope echoes a version the verified blob omits', () => {
        // The off-cadence discard is decided on the verified blob, not the relayer echo: a non-pre-flag
        // validation whose blob carries no version and no amendments is clean, even if the envelope lies.
        const nonPreFlagWithEcho = {
            ...capturedValidation,
            full: true,
            server_version: '1745990418282389504',
        };

        const { facts } = convert(nonPreFlagWithEcho, createValidationDeduper(), {
            verifyValidation: acceptingVerifierWith({ serverVersion: null }),
        });

        expect(facts.map((f) => f.table)).toEqual(['validation']);
        expect(facts.some((f) => f.table === 'collector_event')).toBe(false);
    });
});
