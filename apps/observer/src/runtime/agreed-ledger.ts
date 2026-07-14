import type { LedgerIndex } from '@vhs-plus/domain';

export interface AgreedLedgerSnapshot {
    readonly ledgerIndex: LedgerIndex;
    readonly observedAt: Date;
}

export interface AgreedLedgerReader {
    currentAgreedLedger(): AgreedLedgerSnapshot | null;
}

export interface AgreedLedgerReporter {
    reportAgreedLedger(snapshot: AgreedLedgerSnapshot): void;
}

export interface AgreedLedgerState extends AgreedLedgerReader, AgreedLedgerReporter {
    clearAgreedLedger(): void;
}

export function createAgreedLedgerState(): AgreedLedgerState {
    let currentSnapshot: AgreedLedgerSnapshot | null = null;

    return {
        currentAgreedLedger() {
            return currentSnapshot === null ? null : cloneAgreedLedgerSnapshot(currentSnapshot);
        },
        reportAgreedLedger(snapshot) {
            if (currentSnapshot !== null && snapshot.ledgerIndex <= currentSnapshot.ledgerIndex) {
                return;
            }
            currentSnapshot = cloneAgreedLedgerSnapshot(snapshot);
        },
        clearAgreedLedger() {
            currentSnapshot = null;
        },
    };
}

function cloneAgreedLedgerSnapshot(snapshot: AgreedLedgerSnapshot): AgreedLedgerSnapshot {
    return { ledgerIndex: snapshot.ledgerIndex, observedAt: new Date(snapshot.observedAt.getTime()) };
}
