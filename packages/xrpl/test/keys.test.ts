import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';
import { describe, expect, it } from '@jest/globals';
import { Result } from '@vhs-plus/domain';
import { decode } from 'ripple-binary-codec';
import { validatorMasterKeyFromHex, validatorSigningKeyFromHex } from '../src/keys.ts';

const here = dirname(fileURLToPath(import.meta.url));
const rippleList = JSON.parse(readFileSync(join(here, 'fixtures/ripple-vl.json'), 'utf8')) as {
    blob: string;
};

describe('validator public key hex decoding', () => {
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
});
