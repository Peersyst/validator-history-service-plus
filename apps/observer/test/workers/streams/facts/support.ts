import { expect } from '@jest/globals';
import { parseLedgerIndex, Result, type LedgerIndex, type NodePublicKey } from '@vhs-plus/domain';
import { identityIngestionRejection } from '@vhs-plus/facts';
import { parseStreamMessage, XrplValidationVerifyError, type XrplStreamMessage } from '@vhs-plus/xrpl';
import type { ErrorLogFields, Logger } from '../../../../src/runtime/logger.ts';
import {
    streamLedgerMessageToClose,
    streamMessageToFacts,
    type ValidationVerifier,
} from '../../../../src/workers/streams/facts.ts';
import { createValidationDeduper } from '../../../../src/workers/streams/deduper.ts';
import type { ManifestBackfill, SigningKeyResolver } from '../../../../src/workers/streams/identity.ts';
import { SigningKeyResolverCache } from '../../../../src/workers/identity/signing-key.ts';

// The captured validations in this suite carry no signed `data` blob, so verification is stubbed.
// A real verifier decodes signingTime, amendments, and serverVersion from the signed STValidation blob.
// The raw envelope deliberately no longer carries those relayer-editable echoes, so the stub synthesizes
// the decoded values directly. signingTime is the captured fixture's signing time. Amendments and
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

export function acceptingVerifierWith(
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

export const acceptingVerifier: ValidationVerifier = acceptingVerifierWith();

export const rejectingVerifier: ValidationVerifier = () =>
    Result.err(new XrplValidationVerifyError('signature_invalid', 'stubbed forgery'));

// Captured payloads from a real public XRPL node (wss://xrplcluster.com, 2026-07-01). The manifest
// is a documented-shape fixture (none arrived during capture) reusing captured validator keys.
export const capturedValidation = {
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

export const capturedLedgerClosed = {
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

export const documentedShapeManifest = {
    type: 'manifestReceived',
    master_key: 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf',
    seq: 2,
    signing_key: 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc',
    domain: 'example.com',
} as const;

export const signedManifestRevocation =
    'JP////9xIe2UFwJFeuJpuQ8SEr+rEkx/UpV89oWt6bLoZK8ZeqVfjHASQNBZNE0pzvAmKVf6uvL1CdZCnYijpM+qJrXy5v/QXxS3RZqBe5VSYJ8j7VFaUWG24WIVmweXcyfCPelCspc4SAQ=';

export const signedManifestFixture = {
    masterKey: 'nHBWa56Vr7csoFcCnEPzCCKVvnDQw3L28mATgHYQMGtbEfUjuYyB',
    signingKey: 'n94a894ARPe5RdcaRgdMBB9gG9ukS5mqsd7q2oNmC1NKqtZqEJnb',
    manifest:
        'JAAAAAFxIe0Tqvy2qHvLXQk8LvN/BEMcKREm1nQpMwUVLZd2xquk1nMhA9RioHJW8Kz6IjnHOOktbvbaHsZqwJb8otgoIu+4' +
        '6QbWdkYwRAIgE0pz8HpSKrUsJ8E390K8KCwmvExB00jLvqPv9LZr6roCIAl9zLWeIRSsBRIaOl5alblYMYMXrpbxJZ7t+jtb' +
        'iT9Ldwd4cnAudmV0cBJADEZOQPQJcWj0zPjulcvH1o8WhQ9jrKzWV/mkXSHGjmzIiekkOzUcEnzmJXwJYWZZnA0jTLE30OYm' +
        'xCRXfCm9Bg==',
} as const;

export const arrivalTime = new Date('2026-07-01T21:00:00.000Z');

// The reporting connection every conversion runs as. Only the pre-quorum drop diagnostic attributes to it.
export const sourceNode = 'N1' as NodePublicKey;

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

export interface RecordedWarn {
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

export function tamperManifestSignature(serializedManifest: string): string {
    const manifestHex = Buffer.from(serializedManifest, 'base64').toString('hex').toUpperCase();
    const tampered = manifestHex.replace('630440220134A', '630440220124A');
    if (tampered === manifestHex) {
        throw new Error('manifest signature fixture was not tampered');
    }
    return tampered;
}

export function identityRejectionPayload(args: Parameters<typeof identityIngestionRejection>[0]) {
    const payload = identityIngestionRejection(args);
    return expect.objectContaining({
        observedAt: payload.observedAt,
        kind: payload.kind,
        subject: payload.subject,
        reason: payload.reason,
    });
}

// The converter requires all five wiring inputs. Production always passes them. Only expectedNetworkId
// and agreedLedgerIndex are genuinely nullable at runtime (no configured network filter, no quorum yet).
export const nullSigningKeys: SigningKeyResolver = { resolve: () => null };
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

export type ConvertOverrides = {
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
// override agreedLedgerIndex (and validationMaxLedgerLag) explicitly. An explicit null is preserved.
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

export function convert(json: unknown, deduper = createValidationDeduper(), overrides: ConvertOverrides = {}) {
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

export function convertLedger(json: unknown, expectedNetworkId: number | null = null) {
    const logs = recordingLogger();
    const result = streamLedgerMessageToClose({
        message: parsedLedgerMessage(json),
        arrivalTime,
        expectedNetworkId,
        logger: logs.logger,
    });
    return { result, warns: logs.warns };
}

export function withoutNetworkId<T extends { readonly network_id?: unknown }>(input: T): Omit<T, 'network_id'> {
    const { network_id: ignoredNetworkId, ...rest } = input;
    void ignoredNetworkId;
    return rest;
}
