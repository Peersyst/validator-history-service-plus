import { ledgerIndexToNumber, type LedgerIndex } from './values/ledger-index.ts';

/** XRPL flag ledger cadence. Validators publish amendment signals at Flag Ledger - 1. */
export const FLAG_LEDGER_INTERVAL = 256;

/** Return true for validation messages whose ledger is immediately before a flag ledger. */
export function isPreFlagLedgerValidation(ledgerIndex: LedgerIndex): boolean {
    return (ledgerIndexToNumber(ledgerIndex) + 1) % FLAG_LEDGER_INTERVAL === 0;
}

/** The flag ledger anchored by a pre-flag validation message. */
export function flagLedgerIndexForValidation(ledgerIndex: LedgerIndex): LedgerIndex {
    return (ledgerIndexToNumber(ledgerIndex) + 1) as LedgerIndex;
}
