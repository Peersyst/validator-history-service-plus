import { describe, expect, it } from '@jest/globals';
import { parseStreamMessage } from '../../src/streams/messages.ts';
import {
    documentedShapeManifest,
    documentedShapeRevocationManifest,
    fullValidation,
    ledgerClosed,
    noMasterKeyValidation,
    partialValidation,
    subscribeSuccessResponse,
} from './fixtures.ts';

describe('parseStreamMessage', () => {
    it('parses a captured full validation, coercing the decimal-string ledger_index', () => {
        const result = parseStreamMessage(fullValidation);
        if (result.kind !== 'message' || result.message.type !== 'validation') {
            throw new Error(`expected a validation message, got ${result.kind}`);
        }

        expect(result.message.raw).toMatchObject({
            validationPublicKey: 'n94DwExqkZmG313EigtAftFsLbQmEig4bTqmZo6A3j4PZorfLkBT',
            masterKey: 'nHDaW3sopBasd3CDwLEm1D4NaKQbD7eHEuMxznCY9zp1WeC6U1N2',
            ledgerIndex: 105308228,
            ledgerHash: '2FCCC91FB2D10501CD2571EBE745F8F5756E09F69CDB0B0DB00A65AA8445AD0F',
            full: true,
            signingTime: 836253971,
            flags: 2147483649,
            cookie: '1300921187252457562',
            manifest: null,
            networkId: 0,
        });
    });

    it('parses a captured partial validation with full=false', () => {
        const result = parseStreamMessage(partialValidation);
        if (result.kind !== 'message' || result.message.type !== 'validation') {
            throw new Error(`expected a validation message, got ${result.kind}`);
        }

        expect(result.message.raw.full).toBe(false);
        expect(result.message.raw.ledgerIndex).toBe(105308231);
        expect(result.message.raw.networkId).toBe(0);
    });

    it('parses a captured validation without master_key, leaving policy to the fact converter', () => {
        const result = parseStreamMessage(noMasterKeyValidation);
        if (result.kind !== 'message' || result.message.type !== 'validation') {
            throw new Error(`expected a validation message, got ${result.kind}`);
        }

        expect(result.message.raw.masterKey).toBeNull();
    });

    it('rejects a validation missing its validation_public_key with a stable reason', () => {
        const withoutKey: Record<string, unknown> = { ...fullValidation };
        delete withoutKey.validation_public_key;

        const result = parseStreamMessage(withoutKey);

        expect(result).toEqual({
            kind: 'rejected',
            reason: 'invalid_validation_public_key',
            streamType: 'validationReceived',
        });
    });

    it('rejects a validation whose ledger_index is not a decimal string', () => {
        const result = parseStreamMessage({ ...fullValidation, ledger_index: 'not-a-number' });

        expect(result).toEqual({ kind: 'rejected', reason: 'invalid_ledger_index', streamType: 'validationReceived' });
    });

    it('rejects a fractional, negative, or unsafe-integer validation ledger_index', () => {
        for (const bad of ['105308228.5', '-5', '9007199254740993']) {
            expect(parseStreamMessage({ ...fullValidation, ledger_index: bad })).toEqual({
                kind: 'rejected',
                reason: 'invalid_ledger_index',
                streamType: 'validationReceived',
            });
        }
    });

    it('rejects a fractional, negative, or unsafe-integer ledgerClosed ledger_index', () => {
        for (const bad of [105308231.5, -5, Number.MAX_SAFE_INTEGER + 1]) {
            expect(parseStreamMessage({ ...ledgerClosed, ledger_index: bad })).toEqual({
                kind: 'rejected',
                reason: 'invalid_ledger_index',
                streamType: 'ledgerClosed',
            });
        }
    });

    it('rejects a fractional, negative, or unsafe-integer manifest seq', () => {
        for (const bad of [2.5, -1, Number.MAX_SAFE_INTEGER + 1]) {
            expect(parseStreamMessage({ ...documentedShapeManifest, seq: bad })).toEqual({
                kind: 'rejected',
                reason: 'invalid_seq',
                streamType: 'manifestReceived',
            });
        }
    });

    it('rejects a validation missing its ledger_hash with a stable reason', () => {
        const withoutHash: Record<string, unknown> = { ...fullValidation };
        delete withoutHash.ledger_hash;

        expect(parseStreamMessage(withoutHash)).toEqual({
            kind: 'rejected',
            reason: 'missing_ledger_hash',
            streamType: 'validationReceived',
        });
    });

    it('rejects a ledgerClosed missing its ledger_hash with a stable reason', () => {
        const withoutHash: Record<string, unknown> = { ...ledgerClosed };
        delete withoutHash.ledger_hash;

        expect(parseStreamMessage(withoutHash)).toEqual({
            kind: 'rejected',
            reason: 'missing_ledger_hash',
            streamType: 'ledgerClosed',
        });
    });

    it('rejects a ledgerClosed whose ledger_time is not numeric with a stable reason', () => {
        expect(parseStreamMessage({ ...ledgerClosed, ledger_time: 'soon' })).toEqual({
            kind: 'rejected',
            reason: 'invalid_ledger_time',
            streamType: 'ledgerClosed',
        });
    });

    it('parses a captured ledgerClosed message, where ledger_index is a number', () => {
        const result = parseStreamMessage(ledgerClosed);
        if (result.kind !== 'message' || result.message.type !== 'ledger') {
            throw new Error(`expected a ledger message, got ${result.kind}`);
        }

        expect(result.message.raw).toEqual({
            ledgerIndex: 105308231,
            ledgerHash: 'D382A045346FC1BA91E0D7DECFA5B0FA5D6B7B024BEAC2F64931C57014E4F01E',
            ledgerTime: 836253971,
            txnCount: 31,
            feeBase: 10,
            reserveBase: 1000000,
            reserveInc: 200000,
            networkId: 0,
        });
    });

    it('parses a manifest, and a revocation manifest without a signing key', () => {
        const manifest = parseStreamMessage(documentedShapeManifest);
        if (manifest.kind !== 'message' || manifest.message.type !== 'manifest') {
            throw new Error(`expected a manifest message, got ${manifest.kind}`);
        }
        expect(manifest.message.raw).toEqual({
            masterKey: 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf',
            seq: 2,
            signingKey: 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc',
            domain: 'example.com',
            manifest: null,
            networkId: null,
        });

        const revocation = parseStreamMessage(documentedShapeRevocationManifest);
        if (revocation.kind !== 'message' || revocation.message.type !== 'manifest') {
            throw new Error(`expected a manifest message, got ${revocation.kind}`);
        }
        expect(revocation.message.raw.seq).toBe(4294967295);
        expect(revocation.message.raw.signingKey).toBeNull();
    });

    it('recognizes the captured subscribe acknowledgement separately from stream messages', () => {
        expect(parseStreamMessage(subscribeSuccessResponse)).toEqual({ kind: 'subscribe-success' });
    });

    it('ignores irrelevant non-stream messages instead of rejecting them', () => {
        expect(parseStreamMessage({ type: 'transaction', engine_result: 'tesSUCCESS' })).toEqual({ kind: 'ignored' });
        expect(parseStreamMessage({ type: 'response', status: 'error', id: 9 })).toEqual({ kind: 'ignored' });
    });

    it('rejects invalid JSON shapes with stable reasons', () => {
        expect(parseStreamMessage('not-json-object')).toEqual({
            kind: 'rejected',
            reason: 'not_an_object',
            streamType: null,
        });
        expect(parseStreamMessage({ hello: 'world' })).toEqual({
            kind: 'rejected',
            reason: 'missing_type',
            streamType: null,
        });
        expect(parseStreamMessage({ ...ledgerClosed, txn_count: 'many' })).toEqual({
            kind: 'rejected',
            reason: 'invalid_txn_count',
            streamType: 'ledgerClosed',
        });
        expect(parseStreamMessage({ ...ledgerClosed, network_id: 'not-a-number' })).toEqual({
            kind: 'rejected',
            reason: 'invalid_network_id',
            streamType: 'ledgerClosed',
        });
        expect(parseStreamMessage({ type: 'manifestReceived', seq: 1 })).toEqual({
            kind: 'rejected',
            reason: 'missing_master_key',
            streamType: 'manifestReceived',
        });
    });
});
