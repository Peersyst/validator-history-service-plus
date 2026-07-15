import { type LedgerIndex } from './values/ledger-index.ts';
import { type ValidatorMasterPublicKey } from './values/validator-public-key.ts';

/** One validator entry observed inside the on-ledger NegativeUNL object. */
export interface NegativeUnlEntryObservation {
    readonly validatorMasterKey: ValidatorMasterPublicKey;
    readonly firstLedgerSequence: LedgerIndex;
}

/** One pinned read of the on-ledger NegativeUNL object. Empty entries is a valid read (entryNotFound). */
export interface NegativeUnlSnapshotObservation {
    /** Validated ledger the entry read was pinned to. */
    readonly ledgerIndex: LedgerIndex;
    /** Chain close_time of the pinned ledger. */
    readonly ledgerCloseTime: Date;
    /** Observer clock at read. */
    readonly observedAt: Date;
    readonly entries: readonly NegativeUnlEntryObservation[];
}

/** Current open NegativeUNL interval as persistence reports it, parsed into branded domain values. */
export interface NegativeUnlOpenInterval {
    readonly validatorMasterKey: ValidatorMasterPublicKey;
    readonly disabledFromIndex: LedgerIndex;
}

/** New open NegativeUNL interval to persist for one validator identity. */
export interface NegativeUnlOpen {
    readonly validatorMasterKey: ValidatorMasterPublicKey;
    /** FirstLedgerSequence, from_time stays null because the observer never witnesses the entry moment. */
    readonly disabledFromIndex: LedgerIndex;
}

/** Close for a previously open NegativeUNL interval. */
export interface NegativeUnlClose {
    readonly validatorMasterKey: ValidatorMasterPublicKey;
    readonly disabledToIndex: LedgerIndex;
    /** Polled chain close_time, null when a gap re-entry closes the old interval. */
    readonly disabledToTime: Date | null;
}

/** Observed evidence that cannot safely rewrite an open NegativeUNL interval. */
export type NegativeUnlConflict =
    | {
          /** Entry evidence predates the stored open interval. */
          readonly kind: 'entry_before_open';
          readonly validatorMasterKey: ValidatorMasterPublicKey;
          readonly observedFromIndex: LedgerIndex;
          readonly openFromIndex: LedgerIndex;
      }
    | {
          /** Snapshot predates a stored open interval, so the whole read is stale. */
          readonly kind: 'stale_absence_before_open';
          readonly validatorMasterKey: ValidatorMasterPublicKey;
          readonly snapshotLedgerIndex: LedgerIndex;
          readonly openFromIndex: LedgerIndex;
      };

/** NegativeUNL interval changes. Executors apply closes before opens. */
export interface NegativeUnlDecision {
    readonly closes: readonly NegativeUnlClose[];
    readonly opens: readonly NegativeUnlOpen[];
    readonly conflicts: readonly NegativeUnlConflict[];
}

/**
 * Decide NegativeUNL interval transitions from one observer-pinned ledger read against currently
 * open intervals from persistence. Validator identities are branded master keys, never node keys.
 * Absence from a pinned read closes an open interval at that ledger, while
 * re-entry at a later FirstLedgerSequence closes the old interval at the new observed boundary and
 * opens a new one. Earlier observed evidence is returned as a conflict so the stored interval
 * stays untouched.
 */
export function decideNegativeUnlTransitions(
    snapshot: NegativeUnlSnapshotObservation,
    openIntervals: readonly NegativeUnlOpenInterval[],
): NegativeUnlDecision {
    const snapshotLedgerIndex = snapshot.ledgerIndex;
    const observed = new Map<ValidatorMasterPublicKey, LedgerIndex>();
    for (const entry of snapshot.entries) {
        const validatorKey = entry.validatorMasterKey;
        if (!observed.has(validatorKey)) {
            observed.set(validatorKey, entry.firstLedgerSequence);
        }
    }

    const staleSnapshotConflicts = openIntervals
        .filter((open) => snapshotLedgerIndex < open.disabledFromIndex)
        .map((open) => ({
            kind: 'stale_absence_before_open' as const,
            validatorMasterKey: open.validatorMasterKey,
            snapshotLedgerIndex,
            openFromIndex: open.disabledFromIndex,
        }));
    if (staleSnapshotConflicts.length > 0) {
        return { closes: [], opens: [], conflicts: staleSnapshotConflicts };
    }

    const closes: NegativeUnlClose[] = [];
    const opens: NegativeUnlOpen[] = [];
    const conflicts: NegativeUnlConflict[] = [];
    const handled = new Set<ValidatorMasterPublicKey>();

    for (const open of openIntervals) {
        handled.add(open.validatorMasterKey);
        const observedFromIndex = observed.get(open.validatorMasterKey);
        if (observedFromIndex === undefined) {
            closes.push({
                validatorMasterKey: open.validatorMasterKey,
                disabledToIndex: snapshotLedgerIndex,
                disabledToTime: snapshot.ledgerCloseTime,
            });
            continue;
        }
        if (observedFromIndex === open.disabledFromIndex) {
            continue;
        }
        if (observedFromIndex > open.disabledFromIndex) {
            closes.push({
                validatorMasterKey: open.validatorMasterKey,
                disabledToIndex: observedFromIndex,
                disabledToTime: null,
            });
            opens.push({ validatorMasterKey: open.validatorMasterKey, disabledFromIndex: observedFromIndex });
            continue;
        }
        conflicts.push({
            kind: 'entry_before_open',
            validatorMasterKey: open.validatorMasterKey,
            observedFromIndex,
            openFromIndex: open.disabledFromIndex,
        });
    }

    for (const [validatorMasterKey, disabledFromIndex] of observed) {
        if (!handled.has(validatorMasterKey)) {
            opens.push({ validatorMasterKey, disabledFromIndex });
        }
    }

    return { closes, opens, conflicts };
}
