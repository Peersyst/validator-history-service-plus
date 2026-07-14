import { describe, expect, it } from '@jest/globals';
import { IdentityIngestionEventReason } from '@vhs-plus/facts';
import { createValidationDeduper } from '../../../../src/workers/streams/deduper.ts';
import { acceptingVerifierWith, capturedValidation, convert } from './support.ts';

describe('stream validation flag fact conversion', () => {
    it('emits validator status and amendment yes-vote facts from full pre-flag validations', () => {
        const withVoteSet = {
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
        const { facts } = convert(withVoteSet, createValidationDeduper(), {
            verifyValidation: acceptingVerifierWith({
                amendments: withVoteSet.amendments,
                serverVersion: withVoteSet.server_version,
            }),
        });

        expect(facts.map((f) => f.factType)).toEqual(['validation', 'validator_status', 'amendment_vote']);
        expect(facts[1]).toMatchObject({
            factType: 'validator_status',
            payload: { version: '1745990418282389504', flagLedgerIndex: 256 },
        });
        expect(facts[2]).toMatchObject({
            factType: 'amendment_vote',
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
        const withoutVoteSet = {
            ...capturedValidation,
            full: true,
            ledger_index: '255',
        };

        const { facts } = convert(withoutVoteSet);

        expect(facts.map((f) => f.factType)).toEqual(['validation', 'amendment_vote']);
        expect(facts[1]).toMatchObject({
            factType: 'amendment_vote',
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

        expect(facts.map((f) => f.factType)).toEqual(['validation']);
        expect(facts.some((f) => f.factType === 'amendment_vote')).toBe(false);
    });

    it('does not emit an amendment vote for a partial validation without Amendments', () => {
        const { facts } = convert({ ...capturedValidation, ledger_index: '255' });

        expect(facts.map((f) => f.factType)).toEqual(['validation']);
        expect(facts.some((f) => f.factType === 'amendment_vote')).toBe(false);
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
        expect(facts.map((f) => f.factType)).toEqual(['validation', 'collector_event', 'amendment_vote']);
        expect(facts.some((f) => f.factType === 'validator_status')).toBe(false);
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

        expect(facts.map((f) => f.factType)).toEqual(['validation', 'validator_status', 'collector_event']);
        expect(facts.some((f) => f.factType === 'amendment_vote')).toBe(false);
        expect(facts[2]).toMatchObject({
            payload: {
                kind: 'identity_ingestion_rejected',
                subject: capturedValidation.master_key,
                reason: IdentityIngestionEventReason.invalidAmendmentId,
            },
        });
    });

    it('reports off-cadence flag signals without dropping the base validation', () => {
        const withVoteSet = {
            ...capturedValidation,
            full: true,
            amendments: ['0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF'],
            server_version: '1745990418282389504',
        };

        // The signed blob carries a vote set and version on a non-pre-flag validation: off-cadence.
        const { facts } = convert(withVoteSet, createValidationDeduper(), {
            verifyValidation: acceptingVerifierWith({
                amendments: withVoteSet.amendments,
                serverVersion: withVoteSet.server_version,
            }),
        });

        expect(facts.map((f) => f.factType)).toEqual(['validation', 'collector_event']);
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

        expect(facts.map((f) => f.factType)).toEqual(['validation', 'validator_status', 'amendment_vote']);
        expect(facts[1]).toMatchObject({
            factType: 'validator_status',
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
        expect(facts.map((f) => f.factType)).toEqual(['validation', 'amendment_vote']);
        expect(facts.some((f) => f.factType === 'validator_status')).toBe(false);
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

        expect(facts.map((f) => f.factType)).toEqual(['validation']);
        expect(facts.some((f) => f.factType === 'collector_event')).toBe(false);
    });
});
