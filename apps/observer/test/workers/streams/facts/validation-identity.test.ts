import { describe, expect, it } from '@jest/globals';
import { IdentityIngestionEventReason } from '@vhs-plus/facts';
import { createValidationDeduper } from '../../../../src/workers/streams/deduper.ts';
import type { ManifestBackfill } from '../../../../src/workers/streams/identity.ts';
import { SigningKeyResolverCache } from '../../../../src/workers/identity/signing-key.ts';
import {
    acceptingVerifierWith,
    arrivalTime,
    capturedValidation,
    convert,
    documentedShapeManifest,
    identityRejectionPayload,
    nullSigningKeys,
    signedManifestFixture,
    sourceNode,
    tamperManifestSignature,
} from './support.ts';

describe('stream validation identity fact conversion', () => {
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

        expect(first.facts.map((f) => f.factType)).toEqual(['validation']);
        expect(second.facts.map((f) => f.factType)).toEqual(['manifest']);
        expect(second.facts[0]).toMatchObject({
            factType: 'manifest',
            payload: {
                manifest: {
                    masterKey: signedManifestFixture.masterKey,
                    seq: 1,
                    signingKey: signedManifestFixture.signingKey,
                    domain: 'xrp.vet',
                    revoked: false,
                    manifestHex: expect.any(String),
                },
                reportingNodePublicKey: sourceNode,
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
        expect(facts.map((f) => f.factType)).toEqual(['validation']);
        expect(facts[0]).toMatchObject({
            factType: 'validation',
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

        expect(facts.map((f) => f.factType)).toEqual(['validation', 'manifest']);
        expect(facts[0]).toMatchObject({
            factType: 'validation',
            payload: { validatorMasterKey: signedManifestFixture.masterKey },
        });
        expect(facts[1]).toMatchObject({
            factType: 'manifest',
            payload: {
                manifest: {
                    masterKey: signedManifestFixture.masterKey,
                    signingKey: signedManifestFixture.signingKey,
                    manifestHex: expect.any(String),
                },
                reportingNodePublicKey: sourceNode,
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

        expect(facts.map((fact) => fact.factType)).toEqual(['validation']);
        expect(facts[0]).toMatchObject({
            factType: 'validation',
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

        expect(facts.map((f) => f.factType)).toEqual(['validation']);
        expect(facts[0]).toMatchObject({
            factType: 'validation',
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
                factType: 'collector_event',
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
        expect(second.facts.map((fact) => fact.factType)).toEqual(['validation', 'validator_status', 'amendment_vote']);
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
                factType: 'collector_event',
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
        // Every unresolved copy asks the backfill queue, so a later copy can open a new window after backoff.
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

        expect(facts.map((f) => f.factType)).toEqual(['validation', 'manifest']);
        expect(facts[0]).toMatchObject({
            factType: 'validation',
            payload: { validatorMasterKey: signedManifestFixture.masterKey },
        });
        expect(facts[1]).toMatchObject({
            factType: 'manifest',
            payload: {
                manifest: {
                    masterKey: signedManifestFixture.masterKey,
                    seq: 1,
                    signingKey: signedManifestFixture.signingKey,
                    domain: 'xrp.vet',
                    revoked: false,
                    manifestHex: expect.any(String),
                },
                reportingNodePublicKey: sourceNode,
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

        expect(facts.map((f) => f.factType)).toEqual(['validation', 'manifest']);
        expect(facts[0]).toMatchObject({
            factType: 'validation',
            payload: { validatorMasterKey: capturedValidation.validation_public_key },
        });
        expect(facts[1]).toMatchObject({
            factType: 'manifest',
            payload: {
                manifest: {
                    masterKey: signedManifestFixture.masterKey,
                    signingKey: signedManifestFixture.signingKey,
                },
                reportingNodePublicKey: sourceNode,
            },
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
        expect(facts.map((f) => f.factType)).toEqual(['validation', 'manifest', 'collector_event']);
        expect(facts[0]).toMatchObject({
            factType: 'validation',
            payload: { validatorMasterKey: signedManifestFixture.masterKey },
        });
        expect(facts[1]).toMatchObject({
            factType: 'manifest',
            payload: {
                manifest: {
                    masterKey: signedManifestFixture.masterKey,
                    signingKey: signedManifestFixture.signingKey,
                },
                reportingNodePublicKey: sourceNode,
            },
        });
        expect(facts[2]).toMatchObject({
            factType: 'collector_event',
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

        expect(facts.map((f) => f.factType)).toEqual(['validation', 'collector_event']);
        expect(facts[0]).toMatchObject({
            factType: 'validation',
            payload: { validatorMasterKey: capturedValidation.validation_public_key },
        });
        expect(facts[1]).toMatchObject({
            factType: 'collector_event',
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
            factType: 'validation',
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
            factType: 'validation',
            payload: { validatorMasterKey: capturedValidation.master_key },
        });
        expect(facts.some((f) => f.factType === 'collector_event')).toBe(false);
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

        // Verified cache wins attribution (M1). The claimed master (M2) only feeds the diagnostic.
        expect(first.facts).toEqual([
            expect.objectContaining({
                factType: 'validation',
                payload: expect.objectContaining({ validatorMasterKey: capturedValidation.master_key }),
            }),
            expect.objectContaining({
                factType: 'collector_event',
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
        expect(manifestFacts[0]).toMatchObject({ factType: 'manifest' });

        const { facts } = convert(withoutMasterKey, createValidationDeduper(), { signingKeys });

        expect(facts).toHaveLength(1);
        expect(facts[0]).toMatchObject({
            factType: 'validation',
            payload: { validatorMasterKey: capturedValidation.master_key },
        });
    });

    it('rejects a validation with an invalid master key without burning the dedup key', () => {
        const deduper = createValidationDeduper();
        const bad = convert({ ...capturedValidation, master_key: 'not-a-key' }, deduper, {
            signingKeys: nullSigningKeys,
        });
        expect(bad.facts[0]).toMatchObject({
            factType: 'collector_event',
            payload: { kind: 'stream_message_rejected', reason: 'invalid_master_key' },
        });

        // A valid copy of the same validation from another node is still recorded.
        const good = convert(capturedValidation, deduper);
        expect(good.facts[0]).toMatchObject({ factType: 'validation' });
    });
});
