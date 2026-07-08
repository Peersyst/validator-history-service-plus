// Domain-only rule for validator status transitions. Callers provide the latest persisted status per
// validator and this module returns the verdict: changed-only transition rows to append and same-flag
// contradictions to surface. Persistence mechanics stay with the caller.
//
// Deliberate twin: amendment-vote.ts shares this fold machinery (flag-ledger sort, pending map,
// same-flag conflict handling without flipping memory) with a different payload. The duplication is chosen
// over a generic helper for readability, so any structural change here must be mirrored there. The
// two already diverged once, do not let it happen silently again.
import { firstObservationOrChanged } from './changelog.ts';
import { ledgerIndexToNumber, type LedgerIndex } from './values/ledger-index.ts';
import { validatorMasterPublicKeyToString, type ValidatorMasterPublicKey } from './values/validator-public-key.ts';
import { xrplServerVersionToString, type XrplServerVersion } from './values/xrpl-server-version.ts';

/** One validator server version signal observed at a flag ledger cadence. */
export interface ValidatorStatusObservation {
    readonly validatorMasterKey: ValidatorMasterPublicKey;
    readonly changedAt: Date;
    readonly version: XrplServerVersion;
    readonly flagLedgerIndex: LedgerIndex;
}

/** The latest known status for one validator, as previously recorded evidence. */
export interface ValidatorStatusCurrent {
    readonly version: string;
    readonly flagLedgerIndex: number;
}

/**
 * One derived status transition or contradiction. The key is the canonical string form because prior
 * state comes back from persistence in string form; the key is validator identity, never node.
 */
export interface ValidatorStatusTransition {
    readonly validatorMasterKey: string;
    readonly changedAt: Date;
    readonly version: string;
    readonly flagLedgerIndex: number;
}

/** Changed-only transitions to append, and same-flag contradictions the caller should handle as conflicts. */
export interface ValidatorStatusDecision {
    readonly transitions: readonly ValidatorStatusTransition[];
    readonly conflicts: readonly ValidatorStatusTransition[];
}

/**
 * Decide status transitions from observed validator versions against the latest known status, keyed by
 * canonical validator master key string. A transition is emitted only on the first observed version or
 * when the version actually changed, signals older than the latest evidence for a validator are fenced
 * out as stale, and two contradictory versions at the same flag ledger become a conflict with first
 * evidence winning. This module owns the whole same-flag first-evidence-wins verdict, including
 * against persisted evidence, because only the layer that owns batch memory can surface the conflict
 * without flipping it.
 */
export function decideValidatorStatusTransitions(
    observations: readonly ValidatorStatusObservation[],
    latestStatuses: ReadonlyMap<string, ValidatorStatusCurrent>,
): ValidatorStatusDecision {
    const memory = new Map(latestStatuses);
    const transitions: ValidatorStatusTransition[] = [];
    const conflicts: ValidatorStatusTransition[] = [];
    const pending = new Map<string, string>();

    const push = (transition: ValidatorStatusTransition): boolean => {
        const flagKey = transitionFlagKey(transition);
        const pendingVersion = pending.get(flagKey);
        if (pendingVersion !== undefined) {
            if (pendingVersion !== transition.version) {
                conflicts.push(transition);
            }
            return false;
        }
        pending.set(flagKey, transition.version);
        transitions.push(transition);
        return true;
    };

    // Fold in flag-ledger order: folding in arrival order would let a later flag ledger earlier in the
    // batch fence out an older signal's genuine transition.
    const ordered = [...observations].sort(
        (a, b) => ledgerIndexToNumber(a.flagLedgerIndex) - ledgerIndexToNumber(b.flagLedgerIndex),
    );
    for (const obs of ordered) {
        const validatorKey = validatorMasterPublicKeyToString(obs.validatorMasterKey);
        const version = xrplServerVersionToString(obs.version);
        const flagLedgerIndex = ledgerIndexToNumber(obs.flagLedgerIndex);
        const previous = memory.get(validatorKey);
        if (previous !== undefined && flagLedgerIndex < previous.flagLedgerIndex) {
            continue;
        }
        if (
            previous !== undefined &&
            flagLedgerIndex === previous.flagLedgerIndex &&
            firstObservationOrChanged(previous.version, version)
        ) {
            // Same flag ledger, contradictory evidence: a different version is already recorded for
            // this flag and this signal disagrees. Surface it, first evidence wins, and leave in-batch
            // memory as the accepted version so a later changed version at a newer flag still emits
            // its genuine transition rather than being folded into an accepted-version refresh. This
            // holds against persisted evidence too: only the layer that owns batch memory can
            // surface the conflict without flipping it.
            conflicts.push({ validatorMasterKey: validatorKey, changedAt: obs.changedAt, version, flagLedgerIndex });
            continue;
        }
        // An unchanged version needs no push: refreshing its flag ledger is not new evidence and is
        // always accepted. Otherwise only accept the belief update when the push was emitted, so a
        // conflicting transition never flips in-batch memory out of step with emitted history.
        const accepted =
            previous !== undefined && !firstObservationOrChanged(previous.version, version)
                ? true
                : push({ validatorMasterKey: validatorKey, changedAt: obs.changedAt, version, flagLedgerIndex });
        if (accepted) {
            memory.set(validatorKey, { version, flagLedgerIndex });
        }
    }
    return { transitions, conflicts };
}

function transitionFlagKey(transition: ValidatorStatusTransition): string {
    return `${transition.validatorMasterKey}\0${transition.flagLedgerIndex}`;
}
