import type { Brand } from './brand.ts';

/** A parsed XRPL ledger index. */
export type LedgerIndex = Brand<number, 'LedgerIndex'>;

export type InvalidLedgerIndexReason = 'not_number' | 'not_integer' | 'not_safe_integer' | 'not_positive';

/** Error thrown when a value is not a valid ledger index. */
export class InvalidLedgerIndexError extends Error {
    readonly _tag: 'InvalidLedgerIndex';

    constructor(
        readonly reason: InvalidLedgerIndexReason,
        readonly actualType: string,
    ) {
        super('Ledger index must be a positive safe integer');
        this.name = 'InvalidLedgerIndexError';
        this._tag = 'InvalidLedgerIndex';
    }
}

/**
 * Parse an unknown boundary value into a positive safe-integer ledger index.
 * @throws InvalidLedgerIndexError when the value is not a valid ledger index.
 */
export function parseLedgerIndex(input: unknown): LedgerIndex {
    if (typeof input !== 'number') {
        throw invalidLedgerIndex(input, 'not_number');
    }
    if (!Number.isInteger(input)) {
        throw invalidLedgerIndex(input, 'not_integer');
    }
    if (!Number.isSafeInteger(input)) {
        throw invalidLedgerIndex(input, 'not_safe_integer');
    }
    if (input < 1) {
        throw invalidLedgerIndex(input, 'not_positive');
    }

    // SAFETY: the checks above establish the LedgerIndex invariant before branding.
    return input as LedgerIndex;
}

/** Project a ledger index to its primitive persistence representation. */
export function ledgerIndexToNumber(ledgerIndex: LedgerIndex): number {
    return ledgerIndex;
}

function invalidLedgerIndex(input: unknown, reason: InvalidLedgerIndexReason): InvalidLedgerIndexError {
    return new InvalidLedgerIndexError(reason, actualType(input));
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
