import type { LedgerHash } from './ledger-hash.ts';
import type { LedgerIndex } from './ledger-index.ts';

export type ValidationStatus = 'full' | 'partial';

export interface LedgerClose {
    ledgerIndex: LedgerIndex;
    closeTime: Date;
    ledgerHash: LedgerHash;
    txnCount: number;
    forkDetected?: boolean;
}

export interface ValidationObservation {
    validatorMasterKey: string;
    ledgerIndex: LedgerIndex;
    ledgerHash: LedgerHash;
    status: ValidationStatus;
    signingTime?: Date | null;
    arrivalTime: Date;
}

// Diagnostic event a collector (or the writer itself) records so ingestion health is queryable.
export interface CollectorEvent {
    observedAt: Date;
    kind: string;
    subject?: string | null;
    ledgerIndex?: LedgerIndex | null;
    reason?: string | null;
}

// Intern one identity per key, keeping the row with the earliest first_seen. That a key's anchor
// time is its earliest observation is a domain rule, not a write-path detail, so it lives here.
export function internFirstSeen<I extends { firstSeen: Date }>(
    identities: readonly I[],
    key: (identity: I) => string,
): I[] {
    const earliest = new Map<string, I>();

    for (const identity of identities) {
        const k = key(identity);
        const existing = earliest.get(k);
        if (existing === undefined || identity.firstSeen < existing.firstSeen) {
            earliest.set(k, identity);
        }
    }

    return Array.from(earliest.values());
}
