import { describe, expect, it } from '@jest/globals';
import { IdentityIngestionEventReason } from '@vhs-plus/facts';
import { createValidationDeduper } from '../../../../src/workers/streams/deduper.ts';
import type { SigningKeyResolver } from '../../../../src/workers/streams/identity.ts';
import type { ManifestCacheSink } from '../../../../src/workers/identity/accepted-manifest.ts';
import {
    arrivalTime,
    convert,
    documentedShapeManifest,
    identityRejectionPayload,
    signedManifestFixture,
    signedManifestRevocation,
    sourceNode,
    tamperManifestSignature,
} from './support.ts';

describe('stream manifest fact conversion', () => {
    it('converts a verified signed manifest blob with its reporting connection without warming the cache', () => {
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
            factType: 'manifest',
            payload: {
                manifest: {
                    masterKey: signedManifestFixture.masterKey,
                    seq: 1,
                    observedAt: arrivalTime,
                    signingKey: signedManifestFixture.signingKey,
                    domain: 'xrp.vet',
                    revoked: false,
                    manifestHex: expect.any(String),
                },
                reportingNodePublicKey: sourceNode,
            },
        });
        // Post-enqueue application is the supervisor's job. The converter only marks verified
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
                factType: 'manifest',
                payload: {
                    manifest: expect.objectContaining({
                        evidence: 'verified',
                        seq: 0xffffffff,
                        signingKey: null,
                        revoked: true,
                        manifestHex: expect.any(String),
                    }),
                    reportingNodePublicKey: sourceNode,
                },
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
                factType: 'manifest',
                payload: {
                    manifest: expect.objectContaining({
                        evidence: 'verified',
                        masterKey: signedManifestFixture.masterKey,
                        seq: 1,
                        signingKey: signedManifestFixture.signingKey,
                    }),
                    reportingNodePublicKey: sourceNode,
                },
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
                factType: 'manifest',
                payload: {
                    manifest: expect.objectContaining({
                        evidence: 'verified',
                        masterKey: signedManifestFixture.masterKey,
                        seq: 1,
                    }),
                    reportingNodePublicKey: sourceNode,
                },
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

        expect(facts.map((fact) => fact.factType)).toEqual(['manifest', 'collector_event']);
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
                factType: 'collector_event',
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
        expect(facts.map((f) => f.factType)).toEqual(['manifest', 'collector_event']);
        expect(facts[0]).toMatchObject({
            factType: 'manifest',
            payload: {
                manifest: {
                    masterKey: signedManifestFixture.masterKey,
                    signingKey: signedManifestFixture.signingKey,
                },
                reportingNodePublicKey: sourceNode,
            },
        });
        expect(facts[1]).toMatchObject({
            factType: 'collector_event',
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
            factType: 'manifest',
            payload: {
                manifest: {
                    masterKey: 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf',
                    seq: 2,
                    observedAt: arrivalTime,
                    signingKey: 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc',
                    domain: 'example.com',
                    revoked: false,
                },
                reportingNodePublicKey: sourceNode,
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
            factType: 'manifest',
            payload: {
                manifest: { seq: 4294967295, signingKey: null, revoked: true },
                reportingNodePublicKey: sourceNode,
            },
        });
    });

    it('stores a partial blobless manifest as an unverified claim', () => {
        const missingSigningKey = { type: 'manifestReceived', master_key: documentedShapeManifest.master_key, seq: 3 };

        const { facts, warns } = convert(missingSigningKey);

        expect(facts[0]).toMatchObject({
            factType: 'manifest',
            payload: {
                manifest: { evidence: 'claim', seq: 3, signingKey: null, revoked: false },
                reportingNodePublicKey: sourceNode,
            },
        });
        expect(warns).toHaveLength(0);
    });
});
