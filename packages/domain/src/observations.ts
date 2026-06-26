export type ValidationStatus = 'full' | 'partial';

export interface LedgerClose {
    ledgerIndex: number;
    closeTime: Date;
    ledgerHash: string;
    txnCount: number;
    forkDetected?: boolean;
}

export interface ValidationObservation {
    validatorMasterKey: string;
    ledgerIndex: number;
    ledgerHash: string;
    status: ValidationStatus;
    signingTime?: Date | null;
    arrivalTime: Date;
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
