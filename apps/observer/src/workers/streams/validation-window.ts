/** Ledgers allowed ahead of the observer's current agreed ledger index. */
export const VALIDATION_AHEAD_SLACK_LEDGERS = 16;

/** Inclusive validation-ledger window around an agreed ledger index. */
export interface ValidationLedgerWindowBounds {
    readonly oldestLedgerIndex: number;
    readonly newestLedgerIndex: number;
}

/** Calculate inclusive validation-ledger bounds with a caller-owned trailing window. */
export function validationLedgerWindowBounds(
    agreedLedgerIndex: number,
    trailingLedgers: number,
): ValidationLedgerWindowBounds {
    return {
        oldestLedgerIndex: agreedLedgerIndex - trailingLedgers,
        newestLedgerIndex: agreedLedgerIndex + VALIDATION_AHEAD_SLACK_LEDGERS,
    };
}

/** Test whether a ledger index is inside the inclusive validation window. */
export function isLedgerInValidationWindow(
    ledgerIndex: number,
    agreedLedgerIndex: number,
    trailingLedgers: number,
): boolean {
    const bounds = validationLedgerWindowBounds(agreedLedgerIndex, trailingLedgers);
    return ledgerIndex >= bounds.oldestLedgerIndex && ledgerIndex <= bounds.newestLedgerIndex;
}

/** Test whether a ledger is older than the validation window, when an agreed index exists. */
export function isLedgerBelowValidationWindow(
    ledgerIndex: number,
    agreedLedgerIndex: number | null,
    trailingLedgers: number,
): boolean {
    return (
        agreedLedgerIndex !== null &&
        ledgerIndex < validationLedgerWindowBounds(agreedLedgerIndex, trailingLedgers).oldestLedgerIndex
    );
}

/** Test whether a ledger is ahead of the validation window, when an agreed index exists. */
export function isLedgerAboveValidationWindow(ledgerIndex: number, agreedLedgerIndex: number | null): boolean {
    return (
        agreedLedgerIndex !== null && ledgerIndex > validationLedgerWindowBounds(agreedLedgerIndex, 0).newestLedgerIndex
    );
}
