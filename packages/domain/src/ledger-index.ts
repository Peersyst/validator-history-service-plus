import { Result, TaggedError } from 'better-result';
import { describeType } from './describe-type.ts';
import type { Parsed } from './parsed.ts';

/** A positive safe-integer XRPL ledger index that has passed {@link parseLedgerIndex}. */
export type LedgerIndex = Parsed<number, 'LedgerIndex'>;

export type InvalidLedgerIndexReason = 'not_number' | 'not_integer' | 'not_safe_integer' | 'not_positive';

const InvalidLedgerIndexErrorBase = TaggedError('InvalidLedgerIndex')<{
    message: string;
    reason: InvalidLedgerIndexReason;
    actualType: string;
}>();

/** Tagged error describing why a value is not a valid ledger index (the `err` variant of {@link parseLedgerIndex}). */
export class InvalidLedgerIndexError extends InvalidLedgerIndexErrorBase {
    constructor(args: { reason: InvalidLedgerIndexReason; actualType: string }) {
        super({ message: 'Ledger index must be a positive safe integer', ...args });
        this.name = 'InvalidLedgerIndexError';
    }
}

/**
 * Parse an unknown boundary value into a positive safe-integer ledger index.
 * Returns an `err` carrying an {@link InvalidLedgerIndexError} when the value is not a valid ledger index.
 */
export function parseLedgerIndex(input: unknown): Result<LedgerIndex, InvalidLedgerIndexError> {
    if (typeof input !== 'number') {
        return Result.err(invalidLedgerIndex(input, 'not_number'));
    }
    if (!Number.isInteger(input)) {
        return Result.err(invalidLedgerIndex(input, 'not_integer'));
    }
    if (!Number.isSafeInteger(input)) {
        return Result.err(invalidLedgerIndex(input, 'not_safe_integer'));
    }
    if (input < 1) {
        return Result.err(invalidLedgerIndex(input, 'not_positive'));
    }

    // SAFETY: the checks above establish the LedgerIndex invariant before casting.
    return Result.ok(input as LedgerIndex);
}

/** Project a ledger index to its primitive persistence representation. */
export function ledgerIndexToNumber(ledgerIndex: LedgerIndex): number {
    return ledgerIndex;
}

function invalidLedgerIndex(input: unknown, reason: InvalidLedgerIndexReason): InvalidLedgerIndexError {
    return new InvalidLedgerIndexError({ reason, actualType: describeType(input) });
}
