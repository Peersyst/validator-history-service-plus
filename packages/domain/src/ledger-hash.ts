import type { Brand } from './brand.ts';

const canonicalLedgerHashPattern = /^[A-F0-9]{64}$/;

/** A parsed canonical XRPL ledger hash. */
export type LedgerHash = Brand<string, 'LedgerHash'>;

export type InvalidLedgerHashReason = 'not_string' | 'invalid_format';

/** Error thrown when a value is not a canonical ledger hash. */
export class InvalidLedgerHashError extends Error {
    readonly _tag: 'InvalidLedgerHash';

    constructor(
        readonly reason: InvalidLedgerHashReason,
        readonly actualType: string,
    ) {
        super('Ledger hash must be 64 uppercase hexadecimal characters');
        this.name = 'InvalidLedgerHashError';
        this._tag = 'InvalidLedgerHash';
    }
}

/**
 * Parse an unknown boundary value into a canonical 64-character uppercase hex ledger hash.
 * @throws InvalidLedgerHashError when the value is not a canonical ledger hash.
 */
export function parseLedgerHash(input: unknown): LedgerHash {
    if (typeof input !== 'string') {
        throw invalidLedgerHash(input, 'not_string');
    }
    if (!canonicalLedgerHashPattern.test(input)) {
        throw invalidLedgerHash(input, 'invalid_format');
    }

    // SAFETY: canonicalLedgerHashPattern establishes the LedgerHash invariant before branding.
    return input as LedgerHash;
}

/** Project a ledger hash to its primitive persistence representation. */
export function ledgerHashToString(ledgerHash: LedgerHash): string {
    return ledgerHash;
}

function invalidLedgerHash(input: unknown, reason: InvalidLedgerHashReason): InvalidLedgerHashError {
    return new InvalidLedgerHashError(reason, actualType(input));
}

function actualType(input: unknown): string {
    if (input === null) {
        return 'null';
    }
    if (Array.isArray(input)) {
        return 'array';
    }
    return typeof input;
}
