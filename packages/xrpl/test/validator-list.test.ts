import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';
import { describe, expect, it } from '@jest/globals';
import { parsePublisherMasterPublicKey, Result } from '@vhs-plus/domain';
import { encodeNodePublic } from 'ripple-address-codec';
import { encode } from 'ripple-binary-codec';
import { deriveKeypair, generateSeed, sign } from 'ripple-keypairs';
import { parseValidatorListResponse } from '../src/validator-list.ts';

const here = dirname(fileURLToPath(import.meta.url));
const rippleList = readFileSync(join(here, 'fixtures/ripple-vl.json'), 'utf8');
const xrplfList = readFileSync(join(here, 'fixtures/xrplf-vl.json'), 'utf8');

function publisherKey(value: string) {
    const result = parsePublisherMasterPublicKey(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

// Synthetic signed-list harness: the real fixtures cannot exercise blob-content variations because
// any change breaks the publisher signature, so these tests sign their own lists.
const MANIFEST_SIGNING_PREFIX_HEX = '4D414E00';

function keypair() {
    return deriveKeypair(generateSeed({ algorithm: 'ed25519' }));
}

function makeManifestHex(master: ReturnType<typeof keypair>, signing: ReturnType<typeof keypair>, seq: number): string {
    const unsigned = { Sequence: seq, PublicKey: master.publicKey, SigningPubKey: signing.publicKey };
    const signingData = `${MANIFEST_SIGNING_PREFIX_HEX}${encode(unsigned)}`;
    return encode({
        ...unsigned,
        Signature: sign(signingData, signing.privateKey),
        MasterSignature: sign(signingData, master.privateKey),
    });
}

function makeRevocationManifestHex(master: ReturnType<typeof keypair>): string {
    const unsigned = { Sequence: 0xffffffff, PublicKey: master.publicKey };
    const signingData = `${MANIFEST_SIGNING_PREFIX_HEX}${encode(unsigned)}`;
    return encode({ ...unsigned, MasterSignature: sign(signingData, master.privateKey) });
}

function signBlob(
    publisherSigning: ReturnType<typeof keypair>,
    content: Record<string, unknown>,
): { blob: string; signature: string } {
    const blob = Buffer.from(JSON.stringify(content), 'utf8');
    return {
        blob: blob.toString('base64'),
        signature: sign(blob.toString('hex').toUpperCase(), publisherSigning.privateKey),
    };
}

function makeSignedList(args: {
    readonly validators: readonly Record<string, unknown>[];
    readonly expiration?: number;
    readonly effective?: number;
}): {
    json: string;
    publisherPublicKey: string;
} {
    const publisherMaster = keypair();
    const publisherSigning = keypair();
    const content: Record<string, unknown> = {
        sequence: 7,
        expiration: args.expiration ?? 900000000,
        validators: args.validators,
    };
    if (args.effective !== undefined) {
        content.effective = args.effective;
    }
    const signed = signBlob(publisherSigning, content);
    return {
        publisherPublicKey: publisherMaster.publicKey,
        json: JSON.stringify({
            public_key: publisherMaster.publicKey,
            manifest: makeManifestHex(publisherMaster, publisherSigning, 1),
            blob: signed.blob,
            signature: signed.signature,
            version: 1,
        }),
    };
}

// Version-2 lists carry one to five signed blobs under `blobs_v2` instead of a single top-level blob.
function makeSignedListV2(blobCount: number): { json: string; publisherPublicKey: string } {
    const publisherMaster = keypair();
    const publisherSigning = keypair();
    const blobsV2 = [];
    for (let i = 0; i < blobCount; i++) {
        const validatorMaster = keypair();
        blobsV2.push(
            signBlob(publisherSigning, {
                sequence: 7 + i,
                expiration: 900000000,
                validators: [{ validation_public_key: validatorMaster.publicKey }],
            }),
        );
    }
    return {
        publisherPublicKey: publisherMaster.publicKey,
        json: JSON.stringify({
            public_key: publisherMaster.publicKey,
            manifest: makeManifestHex(publisherMaster, publisherSigning, 1),
            blobs_v2: blobsV2,
            version: 2,
        }),
    };
}

describe('validator-list parsing', () => {
    it('parses and verifies the Ripple v1 validator-list fixture', () => {
        const snapshots = parseValidatorListResponse({
            json: rippleList,
            publisherName: 'Ripple',
            sourceUri: 'https://vl.ripple.com',
            publisherPublicKey: publisherKey('ED2677ABFFD1B33AC6FBC3062B71F1E8397C1505E1C42C64D11AD1B28FF73F4734'),
            acceptedAt: new Date('2026-07-02T00:00:00.000Z'),
        });
        if (Result.isError(snapshots)) {
            throw snapshots.error;
        }

        expect(snapshots.value).toHaveLength(1);
        expect(snapshots.value[0]?.expired).toBe(false);
        expect(snapshots.value[0]?.snapshot).toMatchObject({
            publisherName: 'Ripple',
            sourceUri: 'https://vl.ripple.com',
            listSequence: 85,
            version: 1,
            expirationTime: new Date('2027-04-06T17:51:34.000Z'),
        });
        expect(snapshots.value[0]?.snapshot.entries).toHaveLength(35);
        expect(snapshots.value[0]?.snapshot.entries[0]).toMatchObject({
            validatorMasterKey: 'nHBWa56Vr7csoFcCnEPzCCKVvnDQw3L28mATgHYQMGtbEfUjuYyB',
            validatorManifestSeq: 1,
        });
    });

    it('parses and verifies the XRPLF fixture with publisher-specific evidence', () => {
        const snapshots = parseValidatorListResponse({
            json: xrplfList,
            publisherName: 'XRPLF',
            sourceUri: 'https://unl.xrplf.org',
            publisherPublicKey: publisherKey('ED42AEC58B701EEBB77356FFFEC26F83C1F0407263530F068C7C73D392C7E06FD1'),
            acceptedAt: new Date('2026-07-02T00:00:00.000Z'),
        });
        if (Result.isError(snapshots)) {
            throw snapshots.error;
        }

        expect(snapshots.value).toHaveLength(1);
        expect(snapshots.value[0]?.snapshot.publisherManifest.seq).toBe(2026032442);
        expect(snapshots.value[0]?.snapshot.entries).toHaveLength(35);
    });

    it('returns a signature error for a malformed list signature instead of throwing', () => {
        const payload = JSON.parse(rippleList) as Record<string, unknown>;
        payload.signature = '00';
        const snapshots = parseValidatorListResponse({
            json: JSON.stringify(payload),
            publisherName: 'Ripple',
            sourceUri: 'https://vl.ripple.com',
            publisherPublicKey: publisherKey('ED2677ABFFD1B33AC6FBC3062B71F1E8397C1505E1C42C64D11AD1B28FF73F4734'),
            acceptedAt: new Date('2026-07-02T00:00:00.000Z'),
        });

        expect(Result.isError(snapshots)).toBe(true);
        if (Result.isError(snapshots)) {
            expect(snapshots.error.reason).toBe('unl_signature_invalid');
        }
    });

    it('reports the XLS-0045 hyphen spelling blobs-v2 with a self-explanatory error', () => {
        const payload = JSON.parse(rippleList) as Record<string, unknown>;
        payload.version = 2;
        delete payload.blob;
        delete payload.signature;
        payload['blobs-v2'] = [];
        const snapshots = parseValidatorListResponse({
            json: JSON.stringify(payload),
            publisherName: 'Ripple',
            sourceUri: 'https://vl.ripple.com',
            publisherPublicKey: publisherKey('ED2677ABFFD1B33AC6FBC3062B71F1E8397C1505E1C42C64D11AD1B28FF73F4734'),
            acceptedAt: new Date('2026-07-02T00:00:00.000Z'),
        });

        expect(Result.isError(snapshots)).toBe(true);
        if (Result.isError(snapshots)) {
            expect(snapshots.error.message).toContain('blobs-v2');
            expect(snapshots.error.message).toContain('blobs_v2');
        }
    });

    it('accepts a validator entry without a manifest and records membership only', () => {
        const validatorMaster = keypair();
        const list = makeSignedList({
            validators: [{ validation_public_key: validatorMaster.publicKey }],
        });
        const snapshots = parseValidatorListResponse({
            json: list.json,
            publisherName: null,
            sourceUri: 'https://example.test',
            publisherPublicKey: publisherKey(list.publisherPublicKey),
            acceptedAt: new Date('2026-07-02T00:00:00.000Z'),
        });
        if (Result.isError(snapshots)) {
            throw snapshots.error;
        }

        expect(snapshots.value[0]?.snapshot.entries).toEqual([
            {
                validatorMasterKey: encodeNodePublic(Buffer.from(validatorMaster.publicKey, 'hex')),
                validatorManifestSeq: null,
                manifest: null,
            },
        ]);
    });

    it('rejects a list whose embedded validator manifest has a tampered signature', () => {
        const validatorMaster = keypair();
        const validatorSigning = keypair();
        const unsigned = {
            Sequence: 1,
            PublicKey: validatorMaster.publicKey,
            SigningPubKey: validatorSigning.publicKey,
        };
        const signingData = `${MANIFEST_SIGNING_PREFIX_HEX}${encode(unsigned)}`;
        const wrongSignature = sign(
            `${MANIFEST_SIGNING_PREFIX_HEX}${encode({ ...unsigned, Sequence: 2 })}`,
            validatorSigning.privateKey,
        );
        const tampered = encode({
            ...unsigned,
            Signature: wrongSignature,
            MasterSignature: sign(signingData, validatorMaster.privateKey),
        });
        const list = makeSignedList({
            validators: [{ validation_public_key: validatorMaster.publicKey, manifest: tampered }],
        });
        const snapshots = parseValidatorListResponse({
            json: list.json,
            publisherName: null,
            sourceUri: 'https://example.test',
            publisherPublicKey: publisherKey(list.publisherPublicKey),
            acceptedAt: new Date('2026-07-02T00:00:00.000Z'),
        });

        expect(Result.isError(snapshots)).toBe(true);
        if (Result.isError(snapshots)) {
            expect(snapshots.error.reason).toBe('signature_verification_failed');
        }
    });

    it('rejects a list whose embedded validator manifest belongs to a different master key', () => {
        const entryMaster = keypair();
        const otherMaster = keypair();
        const otherSigning = keypair();
        // A well-formed, self-consistent manifest, but for `otherMaster`, attached to an entry keyed by
        // `entryMaster`. It decodes and verifies, then fails the master-key match.
        const manifest = makeManifestHex(otherMaster, otherSigning, 1);
        const list = makeSignedList({
            validators: [{ validation_public_key: entryMaster.publicKey, manifest }],
        });
        const snapshots = parseValidatorListResponse({
            json: list.json,
            publisherName: null,
            sourceUri: 'https://example.test',
            publisherPublicKey: publisherKey(list.publisherPublicKey),
            acceptedAt: new Date('2026-07-02T00:00:00.000Z'),
        });

        expect(Result.isError(snapshots)).toBe(true);
        if (Result.isError(snapshots)) {
            expect(snapshots.error.reason).toBe('manifest_master_mismatch');
        }
    });

    it('rejects a list whose public_key does not match the configured publisher key', () => {
        const list = makeSignedList({ validators: [] });
        const other = keypair();
        const snapshots = parseValidatorListResponse({
            json: list.json,
            publisherName: null,
            sourceUri: 'https://example.test',
            publisherPublicKey: publisherKey(other.publicKey),
            acceptedAt: new Date('2026-07-02T00:00:00.000Z'),
        });

        expect(Result.isError(snapshots)).toBe(true);
        if (Result.isError(snapshots)) {
            expect(snapshots.error.reason).toBe('unl_publisher_key_mismatch');
        }
    });

    it('rejects a list whose publisher manifest is a revocation', () => {
        const publisherMaster = keypair();
        const blob = Buffer.from(JSON.stringify({ sequence: 7, expiration: 900000000, validators: [] }), 'utf8');
        // A revoked publisher can no longer sign lists, so the list is rejected before the blob
        // signature is even checked.
        const json = JSON.stringify({
            public_key: publisherMaster.publicKey,
            manifest: makeRevocationManifestHex(publisherMaster),
            blob: blob.toString('base64'),
            signature: '00',
            version: 1,
        });
        const snapshots = parseValidatorListResponse({
            json,
            publisherName: null,
            sourceUri: 'https://example.test',
            publisherPublicKey: publisherKey(publisherMaster.publicKey),
            acceptedAt: new Date('2026-07-02T00:00:00.000Z'),
        });

        expect(Result.isError(snapshots)).toBe(true);
        if (Result.isError(snapshots)) {
            expect(snapshots.error.reason).toBe('unl_signature_invalid');
            expect(snapshots.error.message).toContain('revoked');
        }
    });

    it('parses a version 2 list with a single blobs_v2 entry', () => {
        const list = makeSignedListV2(1);
        const snapshots = parseValidatorListResponse({
            json: list.json,
            publisherName: null,
            sourceUri: 'https://example.test',
            publisherPublicKey: publisherKey(list.publisherPublicKey),
            acceptedAt: new Date('2026-07-02T00:00:00.000Z'),
        });
        if (Result.isError(snapshots)) {
            throw snapshots.error;
        }

        expect(snapshots.value).toHaveLength(1);
        expect(snapshots.value[0]?.snapshot).toMatchObject({ version: 2, listSequence: 7 });
        expect(snapshots.value[0]?.snapshot.entries).toHaveLength(1);
    });

    it('verifies a v2 blob under its own per-entry publisher manifest, not the default manifest', () => {
        // XLS-0045 lets a publisher rotate its signing key and carry the new manifest on a specific
        // blobs_v2 entry. The parser must prefer that per-entry manifest over the top-level default,
        // or a blob signed by the rotated key would fail verification.
        const publisherMaster = keypair();
        const defaultSigning = keypair();
        const rotatedSigning = keypair();
        const defaultManifest = makeManifestHex(publisherMaster, defaultSigning, 1);
        const rotatedManifest = makeManifestHex(publisherMaster, rotatedSigning, 2);

        // Entry 0 is a control signed by the default signing key (no per-entry manifest). Entry 1 is
        // signed by the rotated signing key and carries the rotated publisher manifest inline.
        const controlBlob = signBlob(defaultSigning, {
            sequence: 7,
            expiration: 900000000,
            validators: [{ validation_public_key: keypair().publicKey }],
        });
        const rotatedBlob = signBlob(rotatedSigning, {
            sequence: 8,
            expiration: 900000000,
            validators: [{ validation_public_key: keypair().publicKey }],
        });

        const build = (entryManifest: string | undefined): string =>
            JSON.stringify({
                public_key: publisherMaster.publicKey,
                manifest: defaultManifest,
                blobs_v2: [
                    controlBlob,
                    entryManifest === undefined ? rotatedBlob : { ...rotatedBlob, manifest: entryManifest },
                ],
                version: 2,
            });

        const parse = (json: string) =>
            parseValidatorListResponse({
                json,
                publisherName: null,
                sourceUri: 'https://example.test',
                publisherPublicKey: publisherKey(publisherMaster.publicKey),
                acceptedAt: new Date('2026-07-02T00:00:00.000Z'),
            });

        // With the per-entry manifest present, the rotated blob verifies under its rotated signing key
        // alongside the control blob under the default manifest.
        const withPerEntry = parse(build(rotatedManifest));
        if (Result.isError(withPerEntry)) {
            throw withPerEntry.error;
        }
        expect(withPerEntry.value).toHaveLength(2);
        expect(withPerEntry.value[0]?.snapshot.publisherManifest.seq).toBe(1);
        expect(withPerEntry.value[1]?.snapshot.publisherManifest.seq).toBe(2);
        expect(withPerEntry.value[1]?.snapshot.listSequence).toBe(8);

        // Strip the per-entry manifest and the same blob is checked against the default signing key,
        // which never signed it. This proves precedence is per-entry-first, not always-default.
        const withoutPerEntry = parse(build(undefined));
        expect(Result.isError(withoutPerEntry)).toBe(true);
        if (Result.isError(withoutPerEntry)) {
            expect(withoutPerEntry.error.reason).toBe('unl_signature_invalid');
        }
    });

    it('rejects a version 2 list with more than five blobs_v2 entries', () => {
        const list = makeSignedListV2(6);
        const snapshots = parseValidatorListResponse({
            json: list.json,
            publisherName: null,
            sourceUri: 'https://example.test',
            publisherPublicKey: publisherKey(list.publisherPublicKey),
            acceptedAt: new Date('2026-07-02T00:00:00.000Z'),
        });

        expect(Result.isError(snapshots)).toBe(true);
        if (Result.isError(snapshots)) {
            expect(snapshots.error.reason).toBe('unl_json_invalid');
            expect(snapshots.error.message).toContain('one to five blobs_v2');
        }
    });

    it('rejects a list whose expiration is not after its effective time', () => {
        const list = makeSignedList({ validators: [], effective: 900000000, expiration: 900000000 });
        const snapshots = parseValidatorListResponse({
            json: list.json,
            publisherName: null,
            sourceUri: 'https://example.test',
            publisherPublicKey: publisherKey(list.publisherPublicKey),
            acceptedAt: new Date('2026-07-02T00:00:00.000Z'),
        });

        expect(Result.isError(snapshots)).toBe(true);
        if (Result.isError(snapshots)) {
            expect(snapshots.error.reason).toBe('unl_json_invalid');
            expect(snapshots.error.message).toContain('after effective');
        }
    });

    it('reports a validly-signed but already-expired blob as expired without throwing or rejecting', () => {
        const validatorMaster = keypair();
        // Ripple time 1 resolves to 2000-01-01, well before the observer clock below.
        const list = makeSignedList({
            validators: [{ validation_public_key: validatorMaster.publicKey }],
            expiration: 1,
        });
        const snapshots = parseValidatorListResponse({
            json: list.json,
            publisherName: null,
            sourceUri: 'https://example.test',
            publisherPublicKey: publisherKey(list.publisherPublicKey),
            acceptedAt: new Date('2026-07-02T00:00:00.000Z'),
        });
        if (Result.isError(snapshots)) {
            throw snapshots.error;
        }

        expect(snapshots.value).toHaveLength(1);
        expect(snapshots.value[0]?.expired).toBe(true);
        // The blob still decodes and verifies; expiration is an outcome, not a parse failure.
        expect(snapshots.value[0]?.snapshot.listSequence).toBe(7);
    });

    it('treats an expiration exactly at the observer clock as expired', () => {
        const validatorMaster = keypair();
        // Ripple time 900000000 -> 2028-07-08T16:00:00Z; use it as both expiration and the observer clock.
        const list = makeSignedList({
            validators: [{ validation_public_key: validatorMaster.publicKey }],
            expiration: 900000000,
        });
        const snapshots = parseValidatorListResponse({
            json: list.json,
            publisherName: null,
            sourceUri: 'https://example.test',
            publisherPublicKey: publisherKey(list.publisherPublicKey),
            acceptedAt: new Date('2028-07-08T16:00:00.000Z'),
        });
        if (Result.isError(snapshots)) {
            throw snapshots.error;
        }

        expect(snapshots.value[0]?.expired).toBe(true);
    });

    it('rejects unknown top-level versions instead of treating them as latest', () => {
        const payload = JSON.parse(rippleList) as Record<string, unknown>;
        payload.version = 3;
        const snapshots = parseValidatorListResponse({
            json: JSON.stringify(payload),
            publisherName: 'Ripple',
            sourceUri: 'https://vl.ripple.com',
            publisherPublicKey: publisherKey('ED2677ABFFD1B33AC6FBC3062B71F1E8397C1505E1C42C64D11AD1B28FF73F4734'),
            acceptedAt: new Date('2026-07-02T00:00:00.000Z'),
        });

        expect(Result.isError(snapshots)).toBe(true);
    });
});
