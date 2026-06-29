import type { LedgerHash } from './ledger-hash.ts';
import type { LedgerIndex } from './ledger-index.ts';

export type ValidationStatus = 'full' | 'partial';

/** One observed ledger close. `forkDetected` flags that a conflicting hash was seen for this index. */
export interface LedgerClose {
    readonly ledgerIndex: LedgerIndex;
    readonly closeTime: Date;
    readonly ledgerHash: LedgerHash;
    readonly txnCount: number;
    readonly forkDetected?: boolean;
}

/** One validation the observer saw a validator publish for a ledger. `full` carries a signing time. `partial` may not. */
export interface ValidationObservation {
    readonly validatorMasterKey: string;
    readonly ledgerIndex: LedgerIndex;
    readonly ledgerHash: LedgerHash;
    readonly status: ValidationStatus;
    readonly signingTime?: Date | null;
    readonly arrivalTime: Date;
}

/** Diagnostic event a collector (or the writer itself) records so ingestion health is queryable. */
export interface CollectorEvent {
    readonly observedAt: Date;
    readonly kind: string;
    readonly subject?: string | null;
    readonly ledgerIndex?: LedgerIndex | null;
    readonly reason?: string | null;
    readonly count?: number | null;
}

/**
 * Keep one identity per key, choosing the row with the earliest firstSeen. That a key's anchor time
 * is its earliest observation is a domain rule, not a write-path detail, so it lives here.
 */
export function keepEarliestFirstSeenByKey<I extends { readonly firstSeen: Date }>(
    identities: readonly I[],
    key: (identity: I) => string,
): readonly I[] {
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
