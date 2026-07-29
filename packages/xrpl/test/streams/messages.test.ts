import { describe, expect, it } from '@jest/globals';
import { parseValidatorSigningPublicKey } from '@vhs-plus/domain';
import { encodeNodePublic } from 'ripple-address-codec';
import {
    createStreamMessageParser,
    createStreamMessageParserWithSigningKeyParser,
    parseStreamMessage,
    parseStreamNetworkId,
    streamNetworkMismatchOf,
} from '../../src/streams/messages.ts';
import { MAX_RIPPLE_TIME_SECONDS } from '../../src/time.ts';
import {
    documentedShapeManifest,
    documentedShapeRevocationManifest,
    fullValidation,
    ledgerClosed,
    noMasterKeyValidation,
    partialValidation,
    subscribeSuccessResponse,
} from './fixtures.ts';

function createRecordingStreamMessageParser() {
    const signingKeyParseCounts = new Map<string, number>();
    const parse = createStreamMessageParserWithSigningKeyParser((input) => {
        if (typeof input === 'string') {
            signingKeyParseCounts.set(input, (signingKeyParseCounts.get(input) ?? 0) + 1);
        }
        return parseValidatorSigningPublicKey(input);
    });

    return {
        parse,
        parseCountFor: (signingKey: string): number => signingKeyParseCounts.get(signingKey) ?? 0,
    };
}

function generateSigningKeys(count: number): readonly string[] {
    return Array.from({ length: count }, (_, index) => {
        const bytes = Buffer.alloc(33);
        bytes[0] = 0x02;
        bytes.writeUInt32BE(index, 29);
        return encodeNodePublic(bytes);
    });
}

describe('parseStreamMessage', () => {
    it('preserves stateless parser results for captured and rejected stream messages', () => {
        const parseWithCache = createStreamMessageParser();
        const messages: readonly unknown[] = [
            fullValidation,
            partialValidation,
            noMasterKeyValidation,
            ledgerClosed,
            documentedShapeManifest,
            subscribeSuccessResponse,
            { ...fullValidation, validation_public_key: 'not-a-validator-key' },
            { ...fullValidation, ledger_index: 'not-a-number' },
            'not-json-object',
        ];

        for (const message of messages) {
            expect(parseWithCache(message)).toEqual(parseStreamMessage(message));
        }
    });

    it('parses each message independently when a canonical signing key is repeated', () => {
        const { parse, parseCountFor } = createRecordingStreamMessageParser();

        expect(parse(fullValidation)).toEqual(parseStreamMessage(fullValidation));
        expect(
            parse({
                ...fullValidation,
                ledger_hash: partialValidation.ledger_hash,
                ledger_index: partialValidation.ledger_index,
                full: false,
            }),
        ).toEqual(
            parseStreamMessage({
                ...fullValidation,
                ledger_hash: partialValidation.ledger_hash,
                ledger_index: partialValidation.ledger_index,
                full: false,
            }),
        );
        expect(parseCountFor(fullValidation.validation_public_key)).toBe(1);
    });

    it('keeps repeated invalid signing-key rejections stable', () => {
        const { parse, parseCountFor } = createRecordingStreamMessageParser();
        const invalidValidation = { ...fullValidation, validation_public_key: 'not-a-validator-key' };
        const rejection = {
            kind: 'rejected',
            reason: 'invalid_validation_public_key',
            streamType: 'validationReceived',
        } as const;

        expect(parse(invalidValidation)).toEqual(rejection);
        expect(parse(invalidValidation)).toEqual(rejection);
        expect(parseCountFor(invalidValidation.validation_public_key)).toBe(2);
    });

    it('remains correct after more distinct signing keys than the bounded cache can retain', () => {
        const { parse, parseCountFor } = createRecordingStreamMessageParser();
        const signingKeys = generateSigningKeys(1025);

        for (const validationPublicKey of signingKeys) {
            const result = parse({ ...fullValidation, validation_public_key: validationPublicKey });
            expect(result.kind).toBe('message');
        }

        const firstSigningKey = signingKeys[0];
        if (firstSigningKey === undefined) {
            throw new Error('expected generated signing keys');
        }
        const firstAgain = { ...fullValidation, validation_public_key: firstSigningKey };
        expect(parseCountFor(firstSigningKey)).toBe(1);
        expect(parse(firstAgain)).toEqual(parseStreamMessage(firstAgain));
        expect(parseCountFor(firstSigningKey)).toBe(2);
    });

    it('retains a recently hit signing key when LRU insertion evicts an older key', () => {
        const { parse, parseCountFor } = createRecordingStreamMessageParser();
        const signingKeys = generateSigningKeys(1025);
        const recentlyHitKey = signingKeys[0];
        const oldestKey = signingKeys[1];
        const newKey = signingKeys[1024];
        if (recentlyHitKey === undefined || oldestKey === undefined || newKey === undefined) {
            throw new Error('expected generated signing keys');
        }

        for (const validationPublicKey of signingKeys.slice(0, 1024)) {
            parse({ ...fullValidation, validation_public_key: validationPublicKey });
        }
        parse({ ...fullValidation, validation_public_key: recentlyHitKey });
        parse({ ...fullValidation, validation_public_key: newKey });
        parse({ ...fullValidation, validation_public_key: recentlyHitKey });
        parse({ ...fullValidation, validation_public_key: oldestKey });

        expect(parseCountFor(recentlyHitKey)).toBe(1);
        expect(parseCountFor(oldestKey)).toBe(2);
    });

    it('parses a captured full validation, coercing the decimal-string ledger_index', () => {
        const result = parseStreamMessage(fullValidation);
        if (result.kind !== 'message' || result.message.type !== 'validation') {
            throw new Error(`expected a validation message, got ${result.kind}`);
        }

        // The fixture carries the full captured wire shape (signing_time, flags, cookie, and the other
        // signed-data echoes), but the parsed message deliberately drops those relayer-editable echoes:
        // they are authoritative only from the verified blob. The extra input keys are tolerated unknowns,
        // pinning that unknown wire fields do not error.
        expect(result.message.raw).toMatchObject({
            validationPublicKey: 'n94DwExqkZmG313EigtAftFsLbQmEig4bTqmZo6A3j4PZorfLkBT',
            masterKey: 'nHDaW3sopBasd3CDwLEm1D4NaKQbD7eHEuMxznCY9zp1WeC6U1N2',
            ledgerIndex: 105308228,
            ledgerHash: '2FCCC91FB2D10501CD2571EBE745F8F5756E09F69CDB0B0DB00A65AA8445AD0F',
            full: true,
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

    it.each([undefined, 'true', 1, null, [], {}])('rejects a validation with full=%p', (full) => {
        const message: Record<string, unknown> = { ...fullValidation };
        if (full === undefined) {
            delete message.full;
        } else {
            message.full = full;
        }

        expect(parseStreamMessage(message)).toEqual({
            kind: 'rejected',
            reason: 'invalid_full',
            streamType: 'validationReceived',
        });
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

    it('accepts only canonical decimal UInt32 text for validation ledger_index', () => {
        expect(parseStreamMessage({ ...fullValidation, ledger_index: '4294967295' }).kind).toBe('message');

        for (const bad of [
            '105308228.5',
            '-5',
            '4294967296',
            '9007199254740993',
            '0x646E044',
            '1e8',
            ' 105308228',
            '105308228 ',
            '',
            105308228,
        ]) {
            expect(parseStreamMessage({ ...fullValidation, ledger_index: bad })).toEqual({
                kind: 'rejected',
                reason: 'invalid_ledger_index',
                streamType: 'validationReceived',
            });
        }
    });

    it('accepts only UInt32 numbers for ledgerClosed ledger_index', () => {
        expect(parseStreamMessage({ ...ledgerClosed, ledger_index: 0xffffffff }).kind).toBe('message');

        for (const bad of [105308231.5, -5, 0x100000000, Number.MAX_SAFE_INTEGER + 1, NaN, Infinity, '105308231']) {
            expect(parseStreamMessage({ ...ledgerClosed, ledger_index: bad })).toEqual({
                kind: 'rejected',
                reason: 'invalid_ledger_index',
                streamType: 'ledgerClosed',
            });
        }
    });

    it('lets a non-empty manifest blob provide fields omitted from the outer message', () => {
        const result = parseStreamMessage({ type: 'manifestReceived', manifest: 'AA' });
        if (result.kind !== 'message' || result.message.type !== 'manifest') {
            throw new Error(`expected a manifest message, got ${result.kind}`);
        }

        expect(result.message.raw).toEqual({
            kind: 'blob',
            manifest: 'AA',
            masterKey: null,
            seq: null,
            signingKey: null,
            domain: null,
            networkId: null,
        });
    });

    it('does not let malformed optional outer claims suppress a manifest blob', () => {
        const result = parseStreamMessage({
            type: 'manifestReceived',
            manifest: 'AA',
            master_key: 7,
            seq: 'not-a-sequence',
            signing_key: {},
            domain: [],
        });

        expect(result.kind).toBe('message');
    });

    it.each([
        [{ manifest: null }, 'invalid_manifest'],
        [{ signing_key: 7 }, 'invalid_signing_key'],
        [{ signing_key: null }, 'invalid_signing_key'],
        [{ domain: 7 }, 'invalid_domain'],
        [{ domain: null }, 'invalid_domain'],
    ])('rejects malformed present blobless manifest fields %p', (fields, reason) => {
        expect(parseStreamMessage({ ...documentedShapeManifest, ...fields })).toEqual({
            kind: 'rejected',
            reason,
            streamType: 'manifestReceived',
        });
    });

    it('rejects a blobless revocation claim that carries a signing key', () => {
        expect(
            parseStreamMessage({
                ...documentedShapeRevocationManifest,
                signing_key: documentedShapeManifest.signing_key,
            }),
        ).toEqual({
            kind: 'rejected',
            reason: 'invalid_signing_key',
            streamType: 'manifestReceived',
        });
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

    it('rejects a manifest seq above the UInt32 bound at the wire parser, not the fact converter', () => {
        for (const bad of [4294967296, 2 ** 40]) {
            expect(parseStreamMessage({ ...documentedShapeManifest, seq: bad })).toEqual({
                kind: 'rejected',
                reason: 'invalid_seq',
                streamType: 'manifestReceived',
            });
        }
    });

    it('accepts and brands a blobless revocation seq at the UInt32 maximum', () => {
        const revocation: Record<string, unknown> = { ...documentedShapeManifest, seq: 4294967295 };
        delete revocation.signing_key;
        const result = parseStreamMessage(revocation);
        if (result.kind !== 'message' || result.message.type !== 'manifest') {
            throw new Error(`expected a manifest message, got ${result.kind}`);
        }
        expect(result.message.raw.seq).toBe(4294967295);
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

    it('accepts only UInt32 ledger times', () => {
        expect(parseStreamMessage({ ...ledgerClosed, ledger_time: 0xffffffff }).kind).toBe('message');

        for (const bad of [
            '836253971',
            836253971.5,
            -1,
            0x100000000,
            Number.MAX_SAFE_INTEGER + 1,
            MAX_RIPPLE_TIME_SECONDS + 1,
            NaN,
            Infinity,
        ]) {
            expect(parseStreamMessage({ ...ledgerClosed, ledger_time: bad })).toEqual({
                kind: 'rejected',
                reason: 'invalid_ledger_time',
                streamType: 'ledgerClosed',
            });
        }
    });

    it('accepts only supported non-negative integer transaction counts', () => {
        expect(parseStreamMessage({ ...ledgerClosed, txn_count: 0 }).kind).toBe('message');
        expect(parseStreamMessage({ ...ledgerClosed, txn_count: 0xffffffff }).kind).toBe('message');

        for (const bad of ['31', 31.5, -1, 0x100000000, Number.MAX_SAFE_INTEGER + 1, NaN, Infinity]) {
            expect(parseStreamMessage({ ...ledgerClosed, txn_count: bad })).toEqual({
                kind: 'rejected',
                reason: 'invalid_txn_count',
                streamType: 'ledgerClosed',
            });
        }
    });

    it('extracts valid network ids only from fact-bearing stream messages', () => {
        for (const type of ['validationReceived', 'ledgerClosed', 'manifestReceived']) {
            expect(parseStreamNetworkId({ type, network_id: 1 })).toBe(1);
        }
        expect(parseStreamNetworkId({ type: 'serverStatus', network_id: 1 })).toBeNull();
        expect(parseStreamNetworkId({ type: 'ledgerClosed', network_id: '1' })).toBeNull();
    });

    it('reports no mismatch for any frame when network filtering is disabled', () => {
        expect(streamNetworkMismatchOf({ ...ledgerClosed, network_id: 1 }, null)).toBeNull();
    });

    it('reports the actual network id only when valid network context contradicts the expected one', () => {
        expect(streamNetworkMismatchOf({ ...ledgerClosed, network_id: 0 }, 0)).toBeNull();
        expect(streamNetworkMismatchOf({ ...ledgerClosed, network_id: 1 }, 0)).toBe(1);
    });

    it('reports no mismatch for a frame without usable network context', () => {
        expect(streamNetworkMismatchOf('not-json-object', 0)).toBeNull();
        expect(streamNetworkMismatchOf({ type: 'ledgerClosed', ledger_index: 105308231 }, 0)).toBeNull();
    });

    it.each([
        { name: 'validation', frame: fullValidation, streamType: 'validationReceived' },
        { name: 'ledger', frame: ledgerClosed, streamType: 'ledgerClosed' },
        { name: 'manifest', frame: documentedShapeManifest, streamType: 'manifestReceived' },
    ])(
        'accepts the UInt32 maximum and rejects the first out-of-range network_id for $name',
        ({ frame, streamType }) => {
            expect(parseStreamMessage({ ...frame, network_id: 0xffffffff }).kind).toBe('message');
            expect(parseStreamMessage({ ...frame, network_id: 0x100000000 })).toEqual({
                kind: 'rejected',
                reason: 'invalid_network_id',
                streamType,
            });
        },
    );

    it('rejects representative malformed network_id numbers', () => {
        for (const bad of ['0', 1.5, -1, Number.MAX_SAFE_INTEGER + 1, NaN, Infinity, null]) {
            expect(parseStreamMessage({ ...ledgerClosed, network_id: bad })).toEqual({
                kind: 'rejected',
                reason: 'invalid_network_id',
                streamType: 'ledgerClosed',
            });
        }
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
            networkId: 0,
        });
    });

    it('parses a manifest, and a revocation manifest without a signing key', () => {
        const manifest = parseStreamMessage(documentedShapeManifest);
        if (manifest.kind !== 'message' || manifest.message.type !== 'manifest') {
            throw new Error(`expected a manifest message, got ${manifest.kind}`);
        }
        expect(manifest.message.raw).toEqual({
            kind: 'fields',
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

    it('discards every response frame as ignored, leaving ack recognition to the client', () => {
        // The captured subscribe ack (id 1, status success) belongs to the client's pre-subscribe
        // handshake, so the dispatcher discards it wholesale rather than classifying it separately.
        expect(parseStreamMessage(subscribeSuccessResponse)).toEqual({ kind: 'ignored' });
        // A success response carrying a non-subscribe id: the old id-less sniffing misread it as an
        // ack, the single owner now discards it as an ignored response frame.
        expect(parseStreamMessage({ type: 'response', status: 'success', id: 9 })).toEqual({ kind: 'ignored' });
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
