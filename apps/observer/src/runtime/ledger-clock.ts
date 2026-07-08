export interface LedgerClockSnapshot {
    readonly ledgerIndex: number;
    readonly observedAt: Date;
}

export interface LedgerClockReader {
    current(): LedgerClockSnapshot | null;
}

export interface LedgerClockSink {
    reportAgreedLedger(snapshot: LedgerClockSnapshot): void;
}

export interface LedgerClock extends LedgerClockReader, LedgerClockSink {
    clear(): void;
}

export function createLedgerClock(): LedgerClock {
    let currentSnapshot: LedgerClockSnapshot | null = null;

    return {
        current() {
            return currentSnapshot === null ? null : cloneLedgerClockSnapshot(currentSnapshot);
        },
        reportAgreedLedger(snapshot) {
            if (currentSnapshot !== null && snapshot.ledgerIndex <= currentSnapshot.ledgerIndex) {
                return;
            }
            currentSnapshot = cloneLedgerClockSnapshot(snapshot);
        },
        clear() {
            currentSnapshot = null;
        },
    };
}

function cloneLedgerClockSnapshot(snapshot: LedgerClockSnapshot): LedgerClockSnapshot {
    return { ledgerIndex: snapshot.ledgerIndex, observedAt: new Date(snapshot.observedAt.getTime()) };
}
