import { describe, expect, it } from '@jest/globals';
import { encodeNodePublic } from 'ripple-address-codec';
import {
    flagLedgerIndexForValidation,
    InvalidAmendmentIdError,
    InvalidManifestSequenceError,
    InvalidPublisherPublicKeyError,
    InvalidUnlListSequenceError,
    InvalidXrplServerVersionError,
    isPreFlagLedgerValidation,
    MANIFEST_REVOCATION_SEQUENCE,
    manifestSequenceToNumber,
    parseAmendmentId,
    parseLedgerIndex,
    parseManifestSequence,
    parseNodePublicKey,
    parsePublisherMasterPublicKey,
    parsePublisherSigningPublicKey,
    parseUnlListSequence,
    parseValidatorMasterPublicKey,
    parseValidatorSigningPublicKey,
    parseXrplServerVersion,
    Result,
    unlListSequenceToNumber,
    type InvalidAmendmentIdReason,
    type InvalidPublisherPublicKeyReason,
    type InvalidSequenceReason,
    type InvalidXrplServerVersionReason,
    type PublisherMasterPublicKey,
    type PublisherSigningPublicKey,
    type ValidatorMasterPublicKey,
    type ValidatorSigningPublicKey,
} from '../src/index.ts';

function unwrap<Value, Error>(result: Result<Value, Error>): Value {
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function expectInvalidAmendmentId(input: unknown, reason: InvalidAmendmentIdReason): void {
    const result = parseAmendmentId(input);
    if (!Result.isError(result)) {
        throw new Error('expected amendment id parse to fail');
    }
    expect(result.error).toBeInstanceOf(InvalidAmendmentIdError);
    expect(result.error).toMatchObject({ _tag: 'InvalidAmendmentId', reason });
}

function expectInvalidPublisherPublicKeys(input: unknown, reason: InvalidPublisherPublicKeyReason): void {
    expectInvalidPublisherPublicKeyResult(parsePublisherMasterPublicKey(input), reason);
    expectInvalidPublisherPublicKeyResult(parsePublisherSigningPublicKey(input), reason);
}

function expectInvalidPublisherPublicKeyResult<Value>(
    result: Result<Value, InvalidPublisherPublicKeyError>,
    reason: InvalidPublisherPublicKeyReason,
): void {
    if (!Result.isError(result)) {
        throw new Error('expected publisher public key parse to fail');
    }
    expect(result.error).toBeInstanceOf(InvalidPublisherPublicKeyError);
    expect(result.error).toMatchObject({ _tag: 'InvalidPublisherPublicKey', reason });
}

function expectInvalidManifestSequence(input: unknown, reason: InvalidSequenceReason): void {
    const result = parseManifestSequence(input);
    if (!Result.isError(result)) {
        throw new Error('expected manifest sequence parse to fail');
    }
    expect(result.error).toBeInstanceOf(InvalidManifestSequenceError);
    expect(result.error).toMatchObject({ _tag: 'InvalidManifestSequence', reason });
}

function expectInvalidUnlListSequence(input: unknown, reason: InvalidSequenceReason): void {
    const result = parseUnlListSequence(input);
    if (!Result.isError(result)) {
        throw new Error('expected UNL list sequence parse to fail');
    }
    expect(result.error).toBeInstanceOf(InvalidUnlListSequenceError);
    expect(result.error).toMatchObject({ _tag: 'InvalidUnlListSequence', reason });
}

function expectInvalidXrplServerVersion(input: unknown, reason: InvalidXrplServerVersionReason): void {
    const result = parseXrplServerVersion(input);
    if (!Result.isError(result)) {
        throw new Error('expected XRPL server version parse to fail');
    }
    expect(result.error).toBeInstanceOf(InvalidXrplServerVersionError);
    expect(result.error).toMatchObject({ _tag: 'InvalidXrplServerVersion', reason });
}

const masterKey = 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf';
const signingKey = 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc';
const canonicalAmendmentId = 'A'.repeat(64);
const canonicalPublisherPublicKey = `ED${'1'.repeat(64)}`;
const canonicalPublisherSigningKey = `02${'2'.repeat(64)}`;
const maxUint64ServerVersion = '18446744073709551615';
const onePastMaxUint64ServerVersion = '18446744073709551616';

describe('identity values', () => {
    it('keeps validator master and signing key brands apart', () => {
        const master = unwrap(parseValidatorMasterPublicKey(masterKey));
        const signing = unwrap(parseValidatorSigningPublicKey(signingKey));

        expect(master).toBe(masterKey);
        expect(signing).toBe(signingKey);
        // @ts-expect-error a validator master key must not be assignable to a validator signing key
        const signingFromMaster: ValidatorSigningPublicKey = master;
        expect(signingFromMaster).toBe(masterKey);
        // @ts-expect-error a validator signing key must not be assignable to a validator master key
        const masterFromSigning: ValidatorMasterPublicKey = signing;
        expect(masterFromSigning).toBe(signingKey);
    });

    it('parses amendment ids as uppercase 64-character hex', () => {
        expect(unwrap(parseAmendmentId('a'.repeat(64)))).toBe(canonicalAmendmentId);
        expect(unwrap(parseAmendmentId(canonicalAmendmentId))).toBe(canonicalAmendmentId);
    });

    it('rejects invalid amendment ids with stable reasons and length boundaries', () => {
        expectInvalidAmendmentId(42, 'not_string');
        expectInvalidAmendmentId('A'.repeat(63), 'bad_length');
        expectInvalidAmendmentId(`${canonicalAmendmentId}0`, 'bad_length');
        expectInvalidAmendmentId('G'.repeat(64), 'not_hex');
    });

    it('keeps publisher master and signing key brands apart', () => {
        const master = unwrap(parsePublisherMasterPublicKey(canonicalPublisherPublicKey));
        const signing = unwrap(parsePublisherSigningPublicKey(canonicalPublisherSigningKey));

        expect(master).toBe(canonicalPublisherPublicKey);
        expect(signing).toBe(canonicalPublisherSigningKey);
        // @ts-expect-error a publisher master key must not be assignable to a publisher signing key
        const signingFromMaster: PublisherSigningPublicKey = master;
        expect(signingFromMaster).toBe(master);
        // @ts-expect-error a publisher signing key must not be assignable to a publisher master key
        const masterFromSigning: PublisherMasterPublicKey = signing;
        expect(masterFromSigning).toBe(signing);
    });

    it('parses publisher master and signing keys as uppercase 33-byte hex keys', () => {
        expect(unwrap(parsePublisherMasterPublicKey('ed' + '1'.repeat(64)))).toBe(canonicalPublisherPublicKey);
        expect(unwrap(parsePublisherSigningPublicKey('ed' + '1'.repeat(64)))).toBe(canonicalPublisherPublicKey);
        expect(unwrap(parsePublisherMasterPublicKey('02' + '1'.repeat(64)))).toBe('02' + '1'.repeat(64));
        expect(unwrap(parsePublisherSigningPublicKey('03' + '1'.repeat(64)))).toBe('03' + '1'.repeat(64));
    });

    it('rejects invalid publisher keys with stable reasons and length boundaries', () => {
        expectInvalidPublisherPublicKeys(42, 'not_string');
        expectInvalidPublisherPublicKeys(canonicalPublisherPublicKey.slice(0, 65), 'bad_length');
        expectInvalidPublisherPublicKeys(`${canonicalPublisherPublicKey}0`, 'bad_length');
        expectInvalidPublisherPublicKeys('ZZ' + '1'.repeat(64), 'not_hex');
        expectInvalidPublisherPublicKeys('11'.repeat(33), 'invalid_key_prefix');
    });

    it('bounds manifest and UNL list sequences to uint32', () => {
        expect(manifestSequenceToNumber(unwrap(parseManifestSequence(0)))).toBe(0);
        expect(manifestSequenceToNumber(unwrap(parseManifestSequence(MANIFEST_REVOCATION_SEQUENCE)))).toBe(
            0xffffffff,
        );
        expect(unlListSequenceToNumber(unwrap(parseUnlListSequence(0)))).toBe(0);
        expect(unlListSequenceToNumber(unwrap(parseUnlListSequence(MANIFEST_REVOCATION_SEQUENCE)))).toBe(
            0xffffffff,
        );
        expectInvalidManifestSequence(-1, 'negative');
        expectInvalidManifestSequence(MANIFEST_REVOCATION_SEQUENCE + 1, 'too_large');
        expectInvalidUnlListSequence(-1, 'negative');
        expectInvalidUnlListSequence(MANIFEST_REVOCATION_SEQUENCE + 1, 'too_large');
    });

    it('rejects invalid manifest sequences with stable reasons', () => {
        expectInvalidManifestSequence('0', 'not_number');
        expectInvalidManifestSequence(1.5, 'not_integer');
        expectInvalidManifestSequence(Number.MAX_SAFE_INTEGER + 1, 'not_safe_integer');
        expectInvalidManifestSequence(-1, 'negative');
        expectInvalidManifestSequence(MANIFEST_REVOCATION_SEQUENCE + 1, 'too_large');
    });

    it('rejects invalid UNL list sequences with stable reasons', () => {
        expectInvalidUnlListSequence('0', 'not_number');
        expectInvalidUnlListSequence(1.5, 'not_integer');
        expectInvalidUnlListSequence(Number.MAX_SAFE_INTEGER + 1, 'not_safe_integer');
        expectInvalidUnlListSequence(-1, 'negative');
        expectInvalidUnlListSequence(MANIFEST_REVOCATION_SEQUENCE + 1, 'too_large');
    });

    it('bounds and canonicalizes server versions to uint64 decimal text', () => {
        expect(unwrap(parseXrplServerVersion('0'))).toBe('0');
        expect(unwrap(parseXrplServerVersion(maxUint64ServerVersion))).toBe(maxUint64ServerVersion);
        expectInvalidXrplServerVersion(onePastMaxUint64ServerVersion, 'too_large');
        expect(unwrap(parseXrplServerVersion('0123'))).toBe('123');
    });

    it('rejects invalid server versions with stable reasons', () => {
        expectInvalidXrplServerVersion(42, 'not_string');
        expectInvalidXrplServerVersion('', 'empty');
        expectInvalidXrplServerVersion('1.0', 'not_decimal');
        expectInvalidXrplServerVersion(onePastMaxUint64ServerVersion, 'too_large');
    });

    it('rejects checksummed keys whose payload has an invalid key algorithm prefix', () => {
        const zeroPrefixKey = encodeNodePublic(Buffer.alloc(33));
        const parsedValidatorMaster = parseValidatorMasterPublicKey(zeroPrefixKey);
        expect(Result.isError(parsedValidatorMaster)).toBe(true);
        if (Result.isError(parsedValidatorMaster)) {
            expect(parsedValidatorMaster.error.reason).toBe('invalid_key_prefix');
        }
        const parsedValidatorSigning = parseValidatorSigningPublicKey(zeroPrefixKey);
        expect(Result.isError(parsedValidatorSigning)).toBe(true);
        if (Result.isError(parsedValidatorSigning)) {
            expect(parsedValidatorSigning.error.reason).toBe('invalid_key_prefix');
        }
        const parsedNodeBase58 = parseNodePublicKey(zeroPrefixKey);
        expect(Result.isError(parsedNodeBase58)).toBe(true);
        if (Result.isError(parsedNodeBase58)) {
            expect(parsedNodeBase58.error.reason).toBe('invalid_key_prefix');
        }
        const parsedNodeBase64 = parseNodePublicKey(Buffer.alloc(33).toString('base64'));
        expect(Result.isError(parsedNodeBase64)).toBe(true);
        if (Result.isError(parsedNodeBase64)) {
            expect(parsedNodeBase64.error.reason).toBe('invalid_key_prefix');
        }
    });

    it('identifies pre-flag validation ledgers', () => {
        const ledger255 = unwrap(parseLedgerIndex(255));
        const ledger256 = unwrap(parseLedgerIndex(256));

        expect(isPreFlagLedgerValidation(ledger255)).toBe(true);
        expect(flagLedgerIndexForValidation(ledger255)).toBe(256);
        expect(isPreFlagLedgerValidation(ledger256)).toBe(false);
    });
});
