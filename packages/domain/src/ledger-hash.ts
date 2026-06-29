import { Result, TaggedError } from 'better-result';
import { describeType } from './describe-type.ts';
import type { Parsed } from './parsed.ts';

const canonicalLedgerHashPattern = /^[A-F0-9]{64}$/;

/** A canonical XRPL ledger hash that has passed {@link parseLedgerHash}. */
export type LedgerHash = Parsed<string, 'LedgerHash'>;

export type InvalidLedgerHashReason = 'not_string' | 'invalid_format';

const InvalidLedgerHashErrorBase = TaggedError('InvalidLedgerHash')<{
    message: string;
    reason: InvalidLedgerHashReason;
    actualType: string;
}>();

/** Tagged error describing why a value is not a canonical ledger hash (the `err` variant of {@link parseLedgerHash}). */
export class InvalidLedgerHashError extends InvalidLedgerHashErrorBase {
    constructor(args: { reason: InvalidLedgerHashReason; actualType: string }) {
        super({ message: 'Ledger hash must be 64 uppercase hexadecimal characters', ...args });
        this.name = 'InvalidLedgerHashError';
    }
}

/**
 * Parse an unknown boundary value into a canonical 64-character uppercase hex ledger hash.
 * Returns an `err` carrying an {@link InvalidLedgerHashError} when the value is not a canonical ledger hash.
 */
export function parseLedgerHash(input: unknown): Result<LedgerHash, InvalidLedgerHashError> {
    if (typeof input !== 'string') {
        return Result.err(invalidLedgerHash(input, 'not_string'));
    }
    if (!canonicalLedgerHashPattern.test(input)) {
        return Result.err(invalidLedgerHash(input, 'invalid_format'));
    }

    // SAFETY: canonicalLedgerHashPattern establishes the LedgerHash invariant before casting.
    return Result.ok(input as LedgerHash);
}

/** Project a ledger hash to its primitive persistence representation. */
export function ledgerHashToString(ledgerHash: LedgerHash): string {
    return ledgerHash;
}

function invalidLedgerHash(input: unknown, reason: InvalidLedgerHashReason): InvalidLedgerHashError {
    return new InvalidLedgerHashError({ reason, actualType: describeType(input) });
}
