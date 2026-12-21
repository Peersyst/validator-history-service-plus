import { describe, expect, it } from '@jest/globals';
import { parseLedgerIndex, parsePublisherMasterPublicKey, Result, type PublicKeyAlgorithm } from '@vhs-plus/domain';
import { encode } from 'ripple-binary-codec';
import { validatorMasterKeyFromHex, validatorSigningKeyFromHex, verifySafely } from '../src/keys.ts';
import { decodeValidatorManifest, decodeVerifiedPublisherManifest } from '../src/manifest.ts';
import { fetchNegativeUnlRpc } from '../src/rpc/negative-unl.ts';
import { parseStreamMessage } from '../src/streams/messages.ts';
import { verifyValidationSignature } from '../src/streams/validation.ts';
import { parseValidatorListResponse } from '../src/validator-list.ts';
import { createSigningKey, type SigningKey } from './signing.ts';
import { jsonHttpResponse, requesterRouting } from './support/http.ts';

const algorithms: readonly PublicKeyAlgorithm[] = ['secp256k1', 'ed25519', 'ml-dsa-44'];
const observedAt = new Date('2026-09-08T00:00:00Z');

function unwrap<T, E>(result: Result<T, E>): T {
    if (Result.isError(result)) throw result.error;
    return result.value;
}

function manifest(master: SigningKey, signing: SigningKey | null): string {
    const fields = {
        Sequence: signing === null ? 0xffffffff : 1,
        PublicKey: master.hex,
        ...(signing === null ? {} : { SigningPubKey: signing.hex }),
        Domain: Buffer.from('validator.example').toString('hex').toUpperCase(),
    };
    const messageHex = `4D414E00${encode(fields)}`;
    return encode({
        ...fields,
        MasterSignature: master.sign(messageHex),
        ...(signing === null ? {} : { Signature: signing.sign(messageHex) }),
    });
}

function validation(key: SigningKey, full = true) {
    const fields = {
        Flags: full ? 0x80000001 : 0x80000000,
        LedgerSequence: 90000127,
        LedgerHash: 'A'.repeat(64),
        SigningTime: 800000000,
        SigningPubKey: key.hex,
        Amendments: ['B'.repeat(64)],
        ServerVersion: '183B030000000000',
    };
    const messageHex = `56414C00${encode(fields)}`;
    return {
        type: 'validationReceived',
        validation_public_key: key.base58,
        ledger_hash: fields.LedgerHash,
        ledger_index: String(fields.LedgerSequence),
        full,
        data: encode({ ...fields, Signature: key.sign(messageHex, true) }),
    };
}

function verifiedValidation(envelope: unknown) {
    const parsed = parseStreamMessage(envelope);
    if (parsed.kind !== 'message' || parsed.message.type !== 'validation') {
        throw new Error('Expected parsed validation');
    }
    return verifyValidationSignature(parsed.message.raw);
}

describe.each(algorithms)('%s key support', (algorithm) => {
    it('converts master and signing keys from hex without changing their full identity', () => {
        const key = createSigningKey(algorithm);
        expect(unwrap(validatorMasterKeyFromHex(key.hex))).toBe(key.base58);
        expect(unwrap(validatorSigningKeyFromHex(key.hex.toLowerCase()))).toBe(key.base58);
    });

    it('verifies message signatures and rejects changed messages, keys and signatures', () => {
        const key = createSigningKey(algorithm);
        const other = createSigningKey(algorithm);
        const message = Buffer.from('authenticated message').toString('hex');
        const signature = key.sign(message);
        expect(verifySafely(message, signature, key.hex)).toBe(true);
        expect(verifySafely('', key.sign(''), key.hex)).toBe(true);
        expect(verifySafely(`${message}00`, signature, key.hex)).toBe(false);
        expect(verifySafely(message, signature, other.hex)).toBe(false);
        expect(
            verifySafely(message, `${signature.slice(0, -2)}${signature.endsWith('00') ? '01' : '00'}`, key.hex),
        ).toBe(false);
        expect(verifySafely(message, `${signature}!`, key.hex)).toBe(false);
        expect(verifySafely(`${message}0`, signature, key.hex)).toBe(false);
        expect(verifySafely(message, signature, '00')).toBe(false);
    });

    it.each([true, false])('keeps signed validation fields with full=%s', (full) => {
        const key = createSigningKey(algorithm);
        const envelope = validation(key, full);
        expect(unwrap(verifiedValidation(envelope))).toEqual({
            signingPublicKey: key.base58,
            ledgerIndex: 90000127,
            ledgerHash: 'A'.repeat(64),
            full,
            signingTime: 800000000,
            amendments: ['B'.repeat(64)],
            serverVersion: BigInt('0x183B030000000000').toString(),
        });
        const mismatch = verifiedValidation({ ...envelope, ledger_hash: 'C'.repeat(64) });
        expect(Result.isError(mismatch) && mismatch.error.reason).toBe('field_mismatch');
    });

    it('verifies validator and publisher master-key revocations', () => {
        const master = createSigningKey(algorithm);
        const serializedManifest = manifest(master, null);
        expect(unwrap(decodeValidatorManifest(serializedManifest))).toMatchObject({
            evidence: 'verified',
            masterKey: master.base58,
            signingKey: null,
            seq: 0xffffffff,
            revoked: true,
        });
        expect(
            unwrap(
                decodeVerifiedPublisherManifest({
                    serializedManifest,
                    publisherPublicKey: unwrap(parsePublisherMasterPublicKey(master.hex)),
                    observedAt,
                }),
            ),
        ).toMatchObject({ publisherPublicKey: master.hex, signingKey: null, seq: 0xffffffff, revoked: true });
    });

    it.each(algorithms)('verifies manifests with a %s signing key', (signingAlgorithm) => {
        const master = createSigningKey(algorithm);
        const signing = createSigningKey(signingAlgorithm);
        const serializedManifest = manifest(master, signing);
        expect(unwrap(decodeValidatorManifest(serializedManifest))).toMatchObject({
            evidence: 'verified',
            masterKey: master.base58,
            signingKey: signing.base58,
            seq: 1,
            revoked: false,
            domain: 'validator.example',
        });
        expect(
            unwrap(
                decodeVerifiedPublisherManifest({
                    serializedManifest,
                    publisherPublicKey: unwrap(parsePublisherMasterPublicKey(master.hex)),
                    observedAt,
                }),
            ),
        ).toMatchObject({ publisherPublicKey: master.hex, signingKey: signing.hex, seq: 1, revoked: false });
    });
});

describe('ML-DSA-44 protocol evidence', () => {
    it('reads NegativeUNL membership without discarding a long validator key', async () => {
        const key = createSigningKey('ml-dsa-44');
        const routed = requesterRouting({
            ledger: jsonHttpResponse({
                body: {
                    result: {
                        status: 'success',
                        validated: true,
                        ledger_index: 90000128,
                        ledger: { close_time: 800000000 },
                    },
                },
            }),
            ledger_entry: jsonHttpResponse({
                body: {
                    result: {
                        status: 'success',
                        validated: true,
                        ledger_index: 90000128,
                        node: {
                            LedgerEntryType: 'NegativeUNL',
                            DisabledValidators: [
                                { DisabledValidator: { PublicKey: key.hex, FirstLedgerSequence: 90000100 } },
                            ],
                        },
                    },
                },
            }),
        });
        const result = unwrap(
            await fetchNegativeUnlRpc(
                {
                    url: 'https://rpc.example',
                    timeoutMs: 1000,
                    ledgerIndex: unwrap(parseLedgerIndex(90000128)),
                },
                routed.requester,
            ),
        );
        expect(result.entries).toEqual([{ validatorMasterKey: key.base58, firstLedgerSequence: 90000100 }]);
    });

    it('keeps message signatures separate from validation and peer digest signatures', () => {
        const key = createSigningKey('ml-dsa-44');
        const message = '01020304';
        const messageSignature = key.sign(message);
        const digestSignature = key.sign(message, true);
        expect(verifySafely(message, digestSignature, key.hex, 'validation')).toBe(true);
        expect(verifySafely(message, digestSignature, key.hex, 'peer')).toBe(true);
        expect(verifySafely(message, messageSignature, key.hex, 'validation')).toBe(false);
        expect(verifySafely(message, messageSignature, key.hex, 'peer')).toBe(false);
        expect(verifySafely(message, digestSignature, key.hex)).toBe(false);
    });

    it.each([1, 2])('verifies version %s lists with ML-DSA publishers, validators and signing keys', (version) => {
        const publisher = createSigningKey('ml-dsa-44');
        const publisherSigning = createSigningKey('ml-dsa-44');
        const validator = createSigningKey('ml-dsa-44');
        const validatorSigning = createSigningKey('ml-dsa-44');
        const blobBytes = Buffer.from(
            JSON.stringify({
                sequence: 1,
                expiration: 900000000,
                validators: [{ validation_public_key: validator.hex, manifest: manifest(validator, validatorSigning) }],
            }),
        );
        const signedBlob = {
            blob: blobBytes.toString('base64'),
            signature: publisherSigning.sign(blobBytes.toString('hex')),
        };
        const top = {
            public_key: publisher.hex,
            manifest: manifest(publisher, publisherSigning),
            version,
            ...(version === 1 ? signedBlob : { blobs_v2: [signedBlob] }),
        };
        const args = {
            publisherName: 'Unit test',
            sourceUri: 'https://publisher.example/vl.json',
            publisherPublicKey: unwrap(parsePublisherMasterPublicKey(publisher.hex)),
            acceptedAt: observedAt,
        };
        const snapshots = unwrap(parseValidatorListResponse({ ...args, json: JSON.stringify(top) }));
        expect(snapshots).toHaveLength(1);
        expect(snapshots[0]?.snapshot).toMatchObject({
            publisherPublicKey: publisher.hex,
            publisherManifest: { signingKey: publisherSigning.hex },
            entries: [{ validatorMasterKey: validator.base58, manifest: { signingKey: validatorSigning.base58 } }],
        });
        signedBlob.signature = '00'.repeat(2420);
        const tampered = { ...top, ...(version === 1 ? signedBlob : { blobs_v2: [signedBlob] }) };
        const rejected = parseValidatorListResponse({ ...args, json: JSON.stringify(tampered) });
        expect(Result.isError(rejected) && rejected.error.reason).toBe('unl_signature_invalid');
    });

    it('rejects invalid ML-DSA manifest signatures instead of accepting structural evidence', () => {
        const master = createSigningKey('ml-dsa-44');
        const signing = createSigningKey('ml-dsa-44');
        const fields = { Sequence: 1, PublicKey: master.hex, SigningPubKey: signing.hex };
        const message = `4D414E00${encode(fields)}`;
        for (const invalidField of ['Signature', 'MasterSignature']) {
            const serialized = encode({
                ...fields,
                Signature: signing.sign(message),
                MasterSignature: master.sign(message),
                [invalidField]: '00'.repeat(2420),
            });
            const result = decodeValidatorManifest(serialized);
            expect(Result.isError(result) && result.error.reason).toBe('signature_verification_failed');
        }
    });
});
