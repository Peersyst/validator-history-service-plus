import { describe, expect, it } from '@jest/globals';
import type { ValidationVerifier } from '../../../../src/workers/streams/facts.ts';
import { createValidationDeduper } from '../../../../src/workers/streams/deduper.ts';
import type { ManifestBackfill } from '../../../../src/workers/streams/identity.ts';
import {
    acceptingVerifier,
    acceptingVerifierWith,
    arrivalTime,
    capturedValidation,
    convert,
    nullSigningKeys,
    rejectingVerifier,
    signedManifestFixture,
    sourceNode,
} from './support.ts';

describe('stream validation fact conversion', () => {
    it('converts a captured validation into one fact with callback-stamped arrival time', () => {
        const { facts } = convert(capturedValidation);

        expect(facts).toHaveLength(1);
        expect(facts[0]).toMatchObject({
            factType: 'validation',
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
                factType: 'collector_event',
                payload: expect.objectContaining({
                    kind: 'stream_message_rejected',
                    subject: 'validationReceived',
                    reason: 'signature_invalid',
                }),
            }),
        ]);
        expect(forged.facts.some((f) => f.factType === 'validation')).toBe(false);
        expect(forged.warns).toHaveLength(1);
        expect(enqueued).toEqual([]);

        // The honest copy of the same validation still lands as first-seen: the forgery did not burn
        // the dedup key.
        const honest = convert(capturedValidation, deduper);
        expect(honest.facts).toHaveLength(1);
        expect(honest.facts[0]).toMatchObject({ factType: 'validation' });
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
        expect(first.facts.map((f) => f.factType)).toEqual(['validation']);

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
        expect(honest.facts.map((f) => f.factType)).toEqual(['validation']);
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
        expect(atSlack.facts[0]).toMatchObject({ factType: 'validation' });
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
                factType: 'collector_event',
                payload: expect.objectContaining({
                    kind: 'stream_validation_rejected',
                    reason: 'no_agreed_ledger_index',
                    subject: sourceNode,
                    ledgerIndex: 105308231,
                }),
            }),
        ]);
        expect(preQuorum.facts.some((f) => f.factType === 'validation')).toBe(false);
        expect(verifies).toBe(1);

        // Once a quorum agrees an index, the identical copy is still first-seen: the deduper releases the
        // startup-phase claims on the first quorum-agreed index, so the honest relay lands as a validation
        // fact rather than being suppressed as a duplicate.
        const postQuorum = convert(capturedValidation, deduper, {
            agreedLedgerIndex: 105308231,
            verifyValidation: countingVerifier,
        });
        expect(postQuorum.facts.map((f) => f.factType)).toEqual(['validation']);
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
                factType: 'collector_event',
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
        expect(postQuorum.facts.map((f) => f.factType)).toEqual(['validation']);
        expect(verifies).toBe(2);

        // Normal post-quorum dedup is unchanged: later duplicates of the admitted validation stay
        // suppressed without a further verify.
        for (let i = 0; i < 3; i++) {
            expect(convert(capturedValidation, deduper, postQuorumCtx).facts).toHaveLength(0);
        }
        expect(verifies).toBe(2);
    });

    it('preserves attached manifest, status, and vote set facts while gating only the validation row pre-quorum', () => {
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
        expect(preQuorum.facts.map((f) => f.factType)).toEqual([
            'collector_event',
            'manifest',
            'validator_status',
            'amendment_vote',
        ]);
        expect(preQuorum.facts.some((f) => f.factType === 'validation')).toBe(false);
        expect(preQuorum.facts[0]).toMatchObject({
            factType: 'collector_event',
            payload: expect.objectContaining({
                kind: 'stream_validation_rejected',
                reason: 'no_agreed_ledger_index',
                subject: sourceNode,
                ledgerIndex: 255,
            }),
        });
        expect(preQuorum.facts[1]).toMatchObject({
            factType: 'manifest',
            payload: {
                manifest: {
                    masterKey: signedManifestFixture.masterKey,
                    signingKey: signedManifestFixture.signingKey,
                },
                reportingNodePublicKey: sourceNode,
            },
        });
        expect(preQuorum.facts[2]).toMatchObject({ factType: 'validator_status', payload: { flagLedgerIndex: 256 } });
        expect(preQuorum.facts[3]).toMatchObject({ factType: 'amendment_vote', payload: { flagLedgerIndex: 256 } });

        // The first quorum-agreed call clears retained startup-phase dedup claims before checking this
        // identical copy, so it persists once quorum forms.
        const postQuorum = convert(fullPreFlag, deduper, {
            agreedLedgerIndex: 105308231,
            signingKeys: nullSigningKeys,
            verifyValidation: acceptingVerifierWith(signedBlob),
        });
        expect(postQuorum.facts.filter((f) => f.factType === 'validation')).toHaveLength(1);
        expect(postQuorum.facts[0]).toMatchObject({
            factType: 'validation',
            payload: { validatorMasterKey: signedManifestFixture.masterKey, ledgerIndex: 255, status: 'full' },
        });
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
        expect(current.facts[0]).toMatchObject({ factType: 'validation' });
    });

    it('uppercases a lowercase ledger hash before validation and persistence', () => {
        const lowercase = { ...capturedValidation, ledger_hash: capturedValidation.ledger_hash.toLowerCase() };

        const { facts } = convert(lowercase);

        expect(facts[0]).toMatchObject({
            factType: 'validation',
            payload: { ledgerHash: capturedValidation.ledger_hash },
        });
    });

    it('dedups a lowercase hash copy against its uppercase original', () => {
        const deduper = createValidationDeduper();
        const lowercase = { ...capturedValidation, ledger_hash: capturedValidation.ledger_hash.toLowerCase() };

        const first = convert(lowercase, deduper);
        const second = convert(capturedValidation, deduper);

        expect(first.facts).toHaveLength(1);
        expect(second.facts).toHaveLength(0);
    });
});
