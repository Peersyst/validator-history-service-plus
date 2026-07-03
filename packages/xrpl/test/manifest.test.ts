import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';
import { describe, expect, it } from '@jest/globals';
import { parsePublisherMasterPublicKey, Result } from '@vhs-plus/domain';
import { decode, encode } from 'ripple-binary-codec';
import { deriveKeypair, generateSeed } from 'ripple-keypairs';
import {
    decodeValidatorManifest,
    decodeVerifiedPublisherManifest,
    validatorMasterKeyFromHex,
    validatorSigningKeyFromHex,
} from '../src/manifest.ts';

const here = dirname(fileURLToPath(import.meta.url));
const rippleList = JSON.parse(readFileSync(join(here, 'fixtures/ripple-vl.json'), 'utf8')) as {
    public_key: string;
    manifest: string;
    blob: string;
};

function publisherKey(value: string) {
    const result = parsePublisherMasterPublicKey(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function keypair() {
    return deriveKeypair(generateSeed({ algorithm: 'ed25519' }));
}

describe('manifest decoding', () => {
    it('verifies a publisher manifest against the configured publisher master key', () => {
        const observedAt = new Date('2026-07-02T00:00:00.000Z');
        const decoded = decodeVerifiedPublisherManifest({
            serializedManifest: rippleList.manifest,
            publisherPublicKey: publisherKey(rippleList.public_key),
            observedAt,
        });
        if (Result.isError(decoded)) {
            throw decoded.error;
        }

        expect(decoded.value).toMatchObject({
            publisherPublicKey: rippleList.public_key,
            seq: 1,
            observedAt,
            revoked: false,
            signingKey: 'ED5D009C48B90F8A1D63D5F6B31F9C63C07738736326F32101144FB531E65A7021',
        });
        expect(decoded.value.manifestHex).toMatch(/^[0-9A-F]+$/);
    });

    it('decodes a validator-list manifest and keeps master and signing keys separate', () => {
        const blob = JSON.parse(Buffer.from(rippleList.blob, 'base64').toString('utf8')) as {
            validators: { validation_public_key: string; manifest: string }[];
        };
        const first = blob.validators[0];
        if (first === undefined) {
            throw new Error('fixture has no validators');
        }
        const master = validatorMasterKeyFromHex(first.validation_public_key);
        const decoded = decodeValidatorManifest(first.manifest);
        if (Result.isError(master)) {
            throw master.error;
        }
        if (Result.isError(decoded)) {
            throw decoded.error;
        }

        expect(master.value).toBe('nHBWa56Vr7csoFcCnEPzCCKVvnDQw3L28mATgHYQMGtbEfUjuYyB');
        expect(decoded.value.masterKey).toBe(master.value);
        expect(decoded.value.signingKey).not.toBe(decoded.value.masterKey);
        expect(decoded.value.domain).toBe('xrp.vet');
    });

    it('rejects malformed validator public key hex before decoding can truncate it', () => {
        const blob = JSON.parse(Buffer.from(rippleList.blob, 'base64').toString('utf8')) as {
            validators: { validation_public_key: string; manifest: string }[];
        };
        const first = blob.validators[0];
        if (first === undefined) {
            throw new Error('fixture has no validators');
        }
        const manifestHex = Buffer.from(first.manifest, 'base64').toString('hex');
        const fields = decode(manifestHex) as Record<string, unknown>;
        if (typeof fields.SigningPubKey !== 'string') {
            throw new Error('fixture manifest has no signing key');
        }

        const masterOddLength = validatorMasterKeyFromHex(first.validation_public_key.slice(0, 65));
        expect(Result.isError(masterOddLength)).toBe(true);
        if (Result.isError(masterOddLength)) {
            expect(masterOddLength.error.reason).toBe('invalid_public_key');
        }

        const masterNonHexTail = validatorMasterKeyFromHex(`${first.validation_public_key.slice(0, 64)}ZZ`);
        expect(Result.isError(masterNonHexTail)).toBe(true);
        if (Result.isError(masterNonHexTail)) {
            expect(masterNonHexTail.error.reason).toBe('invalid_public_key');
        }

        const signingOddLength = validatorSigningKeyFromHex(fields.SigningPubKey.slice(0, 65));
        expect(Result.isError(signingOddLength)).toBe(true);
        if (Result.isError(signingOddLength)) {
            expect(signingOddLength.error.reason).toBe('invalid_public_key');
        }

        const signingNonHexTail = validatorSigningKeyFromHex(`${fields.SigningPubKey.slice(0, 64)}ZZ`);
        expect(Result.isError(signingNonHexTail)).toBe(true);
        if (Result.isError(signingNonHexTail)) {
            expect(signingNonHexTail.error.reason).toBe('invalid_public_key');
        }
    });

    it('rejects a tampered signature unless verification is explicitly skipped', () => {
        const blob = JSON.parse(Buffer.from(rippleList.blob, 'base64').toString('utf8')) as {
            validators: { manifest: string }[];
        };
        const manifestHex = Buffer.from(blob.validators[0]?.manifest ?? '', 'base64').toString('hex');
        const fields = decode(manifestHex) as Record<string, unknown> & { Signature: string };
        fields.Signature = '11'.repeat(64);
        const tampered = encode(fields);

        expect(Result.isError(decodeValidatorManifest(tampered, { verifySignatures: false }))).toBe(false);
        const verified = decodeValidatorManifest(tampered);
        expect(Result.isError(verified)).toBe(true);
        if (Result.isError(verified)) {
            expect(verified.error.reason).toBe('signature_verification_failed');
        }
    });

    it('maps malformed signatures to a verification error instead of throwing', () => {
        const blob = JSON.parse(Buffer.from(rippleList.blob, 'base64').toString('utf8')) as {
            validators: { manifest: string }[];
        };
        const manifestHex = Buffer.from(blob.validators[0]?.manifest ?? '', 'base64').toString('hex');
        const fields = decode(manifestHex) as Record<string, unknown> & { Signature: string };
        fields.Signature = '00';
        const malformed = encode(fields);

        const verified = decodeValidatorManifest(malformed, { verifySignatures: true });
        expect(Result.isError(verified)).toBe(true);
        if (Result.isError(verified)) {
            expect(verified.error.reason).toBe('signature_verification_failed');
        }
    });

    it('rejects a revocation manifest that still carries a signing key', () => {
        const master = keypair();
        const signing = keypair();
        // Revocation sequence plus a SigningPubKey is a contradictory shape: revocation must strip
        // signing evidence, so this is rejected before any signature check runs.
        const manifest = encode({
            Sequence: 0xffffffff,
            PublicKey: master.publicKey,
            SigningPubKey: signing.publicKey,
            MasterSignature: '11'.repeat(32),
        });

        const decoded = decodeValidatorManifest(manifest);
        expect(Result.isError(decoded)).toBe(true);
        if (Result.isError(decoded)) {
            expect(decoded.error.reason).toBe('manifest_revocation_shape_invalid');
        }
    });

    it('rejects a non-revocation manifest that is missing signing evidence', () => {
        const master = keypair();
        // A live (non-revocation) manifest must carry both a SigningPubKey and a Signature.
        const manifest = encode({
            Sequence: 1,
            PublicKey: master.publicKey,
            MasterSignature: '11'.repeat(32),
        });

        const decoded = decodeValidatorManifest(manifest);
        expect(Result.isError(decoded)).toBe(true);
        if (Result.isError(decoded)) {
            expect(decoded.error.reason).toBe('missing_signing_key');
        }
    });

    it('rejects a publisher manifest when the configured master key differs', () => {
        const decoded = decodeVerifiedPublisherManifest({
            serializedManifest: rippleList.manifest,
            publisherPublicKey: publisherKey('ED42AEC58B701EEBB77356FFFEC26F83C1F0407263530F068C7C73D392C7E06FD1'),
            observedAt: new Date('2026-07-02T00:00:00.000Z'),
        });

        expect(Result.isError(decoded)).toBe(true);
    });
});
