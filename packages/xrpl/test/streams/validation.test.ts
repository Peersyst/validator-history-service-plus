import { describe, expect, it } from '@jest/globals';
import { Result } from '@vhs-plus/domain';
import { decode, encode } from 'ripple-binary-codec';
import { deriveKeypair, generateSeed, sign } from 'ripple-keypairs';
import { encodeNodePublic } from 'ripple-address-codec';
import { parseStreamMessage } from '../../src/streams/messages.ts';
import { verifyValidationSignature } from '../../src/streams/validation.ts';
import type { RawValidationMessage } from '../../src/streams/types.ts';
import { fullValidation, partialValidation } from './fixtures.ts';

function rawFrom(json: unknown): RawValidationMessage {
    const result = parseStreamMessage(json);
    if (result.kind !== 'message' || result.message.type !== 'validation') {
        throw new Error(`expected a validation message, got ${result.kind}`);
    }
    return result.message.raw;
}

// Re-encode a captured blob after mutating one field, so tests can tamper real wire evidence instead
// of hand-typing STValidation bytes.
function reencode(dataHex: string, mutate: (fields: Record<string, unknown>) => void): string {
    const fields = decode(dataHex) as Record<string, unknown>;
    mutate(fields);
    return encode(fields);
}

// Build a real ed25519-signed validation (the captured fixtures are all secp256k1) with a matching
// JSON envelope, exercising the second key algorithm end to end.
function ed25519Validation(opts: { readonly amendments?: readonly string[]; readonly serverVersion?: string } = {}): {
    readonly envelope: Record<string, unknown>;
    readonly signingKey: string;
} {
    const keypair = deriveKeypair(generateSeed({ algorithm: 'ed25519' }));
    const ledgerHash = 'A'.repeat(64);
    const signingFields: Record<string, unknown> = {
        Flags: 0x80000001,
        LedgerSequence: 90000000,
        SigningTime: 800000000,
        LedgerHash: ledgerHash,
        SigningPubKey: keypair.publicKey,
        ...(opts.amendments !== undefined ? { Amendments: opts.amendments } : {}),
        // The codec encodes ServerVersion (a UInt64) from its upper-hex form, so a decimal option is
        // converted to hex here to mirror how rippled serializes it.
        ...(opts.serverVersion !== undefined
            ? { ServerVersion: BigInt(opts.serverVersion).toString(16).toUpperCase() }
            : {}),
    };
    const payloadHex = `56414C00${encode(signingFields)}`;
    const signature = sign(payloadHex, keypair.privateKey);
    const data = encode({ ...signingFields, Signature: signature });
    const signingKey = encodeNodePublic(Buffer.from(keypair.publicKey, 'hex'));
    return {
        signingKey,
        envelope: {
            type: 'validationReceived',
            validation_public_key: signingKey,
            ledger_hash: ledgerHash,
            ledger_index: '90000000',
            full: true,
            signing_time: 800000000,
            data,
        },
    };
}

describe('verifyValidationSignature', () => {
    it('verifies a captured secp256k1 full validation and returns the authenticated fields', () => {
        const verified = verifyValidationSignature(rawFrom(fullValidation));
        if (Result.isError(verified)) {
            throw verified.error;
        }

        expect(verified.value).toEqual({
            signingPublicKey: fullValidation.validation_public_key,
            ledgerIndex: 105308228,
            ledgerHash: fullValidation.ledger_hash,
            full: true,
            signingTime: 836253971,
            // The captured blob carries no Amendments field: rippled omits it when the validator
            // votes for nothing, so the authenticated vote set is reported as an omitted (null) set.
            amendments: null,
            // The captured blob is not a pre-flag validation, so it carries no ServerVersion field:
            // the omitted authenticated version is reported as null.
            serverVersion: null,
        });
    });

    it('surfaces the authenticated server version from the signed blob', () => {
        const { envelope } = ed25519Validation({ serverVersion: '1745990418282389504' });
        const verified = verifyValidationSignature(rawFrom(envelope));
        if (Result.isError(verified)) {
            throw verified.error;
        }
        // The codec renders the UInt64 as upper-hex. The reader canonicalizes it back to decimal text.
        expect(verified.value.serverVersion).toBe('1745990418282389504');
    });

    it('reports an omitted server version as null', () => {
        const { envelope } = ed25519Validation();
        const verified = verifyValidationSignature(rawFrom(envelope));
        if (Result.isError(verified)) {
            throw verified.error;
        }
        expect(verified.value.serverVersion).toBeNull();
    });

    it('surfaces the authenticated amendment vote set from the signed blob', () => {
        const { envelope } = ed25519Validation({
            amendments: [
                '0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF',
                'FEDCBA9876543210FEDCBA9876543210FEDCBA9876543210FEDCBA9876543210',
            ],
        });
        const verified = verifyValidationSignature(rawFrom(envelope));
        if (Result.isError(verified)) {
            throw verified.error;
        }
        expect(verified.value.amendments).toEqual([
            '0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF',
            'FEDCBA9876543210FEDCBA9876543210FEDCBA9876543210FEDCBA9876543210',
        ]);
    });

    it('verifies a captured secp256k1 partial validation with full=false', () => {
        const verified = verifyValidationSignature(rawFrom(partialValidation));
        if (Result.isError(verified)) {
            throw verified.error;
        }
        expect(verified.value.full).toBe(false);
        expect(verified.value.signingPublicKey).toBe(partialValidation.validation_public_key);
    });

    it('verifies a synthetically signed ed25519 validation', () => {
        const { envelope, signingKey } = ed25519Validation();
        const verified = verifyValidationSignature(rawFrom(envelope));
        if (Result.isError(verified)) {
            throw verified.error;
        }
        expect(verified.value.signingPublicKey).toBe(signingKey);
        expect(verified.value.ledgerIndex).toBe(90000000);
        expect(verified.value.full).toBe(true);
    });

    it('rejects a message that carries no signed data', () => {
        const withoutData: Record<string, unknown> = { ...fullValidation };
        delete withoutData.data;
        const verified = verifyValidationSignature(rawFrom(withoutData));
        expect(Result.isError(verified)).toBe(true);
        if (Result.isError(verified)) {
            expect(verified.error.reason).toBe('missing_signed_data');
        }
    });

    it('rejects a data blob that is not decodable STValidation bytes', () => {
        const verified = verifyValidationSignature(rawFrom({ ...fullValidation, data: 'not-a-valid-blob' }));
        expect(Result.isError(verified)).toBe(true);
        if (Result.isError(verified)) {
            expect(verified.error.reason).toBe('undecodable');
        }
    });

    it('rejects a tampered payload whose signature no longer covers the mutated fields', () => {
        // Mutate a signed field and align the envelope to the mutation: only the signature is wrong,
        // proving the signature check (not the cross-check) catches tampering.
        const tamperedHash = 'B'.repeat(64);
        const data = reencode(fullValidation.data, (fields) => {
            fields.LedgerHash = tamperedHash;
        });
        const verified = verifyValidationSignature(rawFrom({ ...fullValidation, data, ledger_hash: tamperedHash }));
        expect(Result.isError(verified)).toBe(true);
        if (Result.isError(verified)) {
            expect(verified.error.reason).toBe('signature_invalid');
        }
    });

    it('rejects a well-formed but incorrect signature', () => {
        // A valid ed25519 signature over a different payload: correct shape, wrong message.
        const keypair = deriveKeypair(generateSeed({ algorithm: 'ed25519' }));
        const wrongSignature = sign('56414C0000', keypair.privateKey);
        const data = reencode(fullValidation.data, (fields) => {
            fields.Signature = wrongSignature;
        });
        const verified = verifyValidationSignature(rawFrom({ ...fullValidation, data }));
        expect(Result.isError(verified)).toBe(true);
        if (Result.isError(verified)) {
            expect(verified.error.reason).toBe('signature_invalid');
        }
    });

    it('rejects a valid blob whose envelope ledger hash was edited by a relayer', () => {
        const verified = verifyValidationSignature(rawFrom({ ...fullValidation, ledger_hash: 'C'.repeat(64) }));
        expect(Result.isError(verified)).toBe(true);
        if (Result.isError(verified)) {
            expect(verified.error.reason).toBe('field_mismatch');
        }
    });

    it('rejects a valid blob whose envelope ledger index was edited by a relayer', () => {
        // ledger_index is the field the pipeline keys dedup and facts on, so a relayer shifting it
        // (fixture index plus one, kept as the decimal-string wire shape) must be caught as drift.
        const verified = verifyValidationSignature(rawFrom({ ...fullValidation, ledger_index: '105308229' }));
        expect(Result.isError(verified)).toBe(true);
        if (Result.isError(verified)) {
            expect(verified.error.reason).toBe('field_mismatch');
        }
    });

    it('rejects a valid blob whose envelope full flag disagrees with the signed flag', () => {
        const verified = verifyValidationSignature({ ...rawFrom(fullValidation), full: false });
        expect(Result.isError(verified)).toBe(true);
        if (Result.isError(verified)) {
            expect(verified.error.reason).toBe('field_mismatch');
        }
    });

    it('rejects a valid blob relayed under a different signing key claim', () => {
        const verified = verifyValidationSignature({
            ...rawFrom(fullValidation),
            validationPublicKey: rawFrom(partialValidation).validationPublicKey,
        });
        expect(Result.isError(verified)).toBe(true);
        if (Result.isError(verified)) {
            expect(verified.error.reason).toBe('field_mismatch');
        }
    });
});
