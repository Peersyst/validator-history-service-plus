// Domain-only rule for complete amendment vote sets. Callers provide the latest persisted complete
// vote set per validator and this module returns every accepted newer round to write plus same-flag
// contradictions to surface. Persistence mechanics stay with the caller.
//
// The unit of change is the whole amendment set one validator signed in one pre-flag full validation,
// not one amendment. Presence in a written vote set's entries is a yes. Absence from that complete
// vote set is a no. The first vote set is stored even when empty, because an empty set (a vote for
// nothing) is still an observation and later yes-to-no derivation needs the baseline. No row is ever
// written for a no vote.
//
// Deliberate twin: validator-status.ts shares this fold machinery (flag-ledger sort, pending map,
// same-flag conflict handling without flipping memory, stale fence, accepted-only memory update) with
// a different payload: a scalar server version there, a canonical amendment set here. Validator status
// remains changed-only, while ballots intentionally retain unchanged newer rounds. The twin regression
// tests pin both the shared skeleton and this deliberate difference.
import type { AmendmentId } from './values/amendment-id.ts';
import { ledgerIndexToNumber, type LedgerIndex } from './values/ledger-index.ts';
import type { ValidatorMasterPublicKey } from './values/validator-public-key.ts';

/**
 * The complete amendment vote set one validator published in one observed pre-flag full validation.
 * Presence in `amendmentIds` is a yes vote. Absence is a no. An empty set is itself an observation
 * (the validator voted for nothing), which is why the whole set is one fact: the persistence layer
 * can only derive a later yes-to-no change when it knows the list was observed and complete.
 */
export interface AmendmentVoteSetObservation {
    readonly validatorMasterKey: ValidatorMasterPublicKey;
    readonly flagLedgerIndex: LedgerIndex;
    readonly changedAt: Date;
    readonly amendmentIds: readonly AmendmentId[];
}

/** The latest known complete vote set for one validator, as previously recorded evidence. */
export interface AmendmentVoteSetCurrent {
    readonly flagLedgerIndex: LedgerIndex;
    readonly amendmentIds: readonly AmendmentId[];
}

/**
 * One complete vote set to write: a header keyed by validator and flag ledger, plus its canonical yes
 * amendment ids, all in branded domain values. The set may be empty, which is a durable header with
 * zero entries. The map is keyed by validator master key: the key is validator identity, never node.
 */
export interface AmendmentVoteSetWrite {
    readonly validatorMasterKey: ValidatorMasterPublicKey;
    readonly flagLedgerIndex: LedgerIndex;
    readonly changedAt: Date;
    readonly amendmentIds: readonly AmendmentId[];
}

/** One same-flag vote-set contradiction to record as a conflict, with first evidence winning. */
export interface AmendmentVoteSetConflict {
    readonly validatorMasterKey: ValidatorMasterPublicKey;
    readonly flagLedgerIndex: LedgerIndex;
    readonly changedAt: Date;
}

/** Complete accepted vote rounds to write, and same-flag contradictions to surface as conflicts. */
export interface AmendmentVoteSetDecision {
    readonly voteSets: readonly AmendmentVoteSetWrite[];
    readonly conflicts: readonly AmendmentVoteSetConflict[];
}

/**
 * Decide complete vote sets from observations against the latest known vote set per validator, keyed
 * by canonical validator master key string. Each observed set is canonicalized (duplicates removed,
 * canonical strings sorted) before comparison. A vote set is emitted on the first observation for a
 * validator (even an empty set) and for every strictly newer flag ledger, sets older than the latest
 * evidence for a validator are fenced out as stale, exact same-flag replay is inert, and a contradictory
 * set at the same flag ledger becomes a conflict with first evidence winning. This module owns the whole same-flag
 * first-evidence-wins verdict, including against persisted evidence, because only the layer that owns
 * batch memory can surface the conflict without flipping it.
 */
export function decideAmendmentVoteSets(
    observations: readonly AmendmentVoteSetObservation[],
    latestVoteSets: ReadonlyMap<ValidatorMasterPublicKey, AmendmentVoteSetCurrent>,
): AmendmentVoteSetDecision {
    const memory = new Map<ValidatorMasterPublicKey, { canonical: string; flagLedgerIndex: LedgerIndex }>();
    for (const [validatorKey, voteSet] of latestVoteSets) {
        memory.set(validatorKey, {
            canonical: canonicalizeAmendmentSet(voteSet.amendmentIds).canonical,
            flagLedgerIndex: voteSet.flagLedgerIndex,
        });
    }
    const voteSets: AmendmentVoteSetWrite[] = [];
    const conflicts: AmendmentVoteSetConflict[] = [];
    const pending = new Map<string, string>();

    const pushVoteSet = (voteSet: AmendmentVoteSetWrite, canonical: string): boolean => {
        const flagKey = voteSetFlagKey(voteSet.validatorMasterKey, voteSet.flagLedgerIndex);
        const pendingCanonical = pending.get(flagKey);
        if (pendingCanonical !== undefined) {
            if (pendingCanonical !== canonical) {
                conflicts.push({
                    validatorMasterKey: voteSet.validatorMasterKey,
                    flagLedgerIndex: voteSet.flagLedgerIndex,
                    changedAt: voteSet.changedAt,
                });
            }
            return false;
        }
        pending.set(flagKey, canonical);
        voteSets.push(voteSet);
        return true;
    };

    // Fold in flag-ledger order: folding in arrival order would let a later flag ledger earlier in the
    // batch fence out an older observation's genuine vote set.
    const ordered = [...observations].sort(
        (a, b) => ledgerIndexToNumber(a.flagLedgerIndex) - ledgerIndexToNumber(b.flagLedgerIndex),
    );
    for (const obs of ordered) {
        const validatorKey = obs.validatorMasterKey;
        const flagLedgerIndex = obs.flagLedgerIndex;
        const { canonical, amendmentIds } = canonicalizeAmendmentSet(obs.amendmentIds);
        const previous = memory.get(validatorKey);
        if (previous !== undefined && flagLedgerIndex < previous.flagLedgerIndex) {
            continue;
        }
        if (
            previous !== undefined &&
            flagLedgerIndex === previous.flagLedgerIndex &&
            previous.canonical !== canonical
        ) {
            // Same flag ledger, contradictory vote set: a different complete set is already recorded for
            // this flag and this observation disagrees. Surface it, first evidence wins, and leave
            // in-batch memory unchanged so a later changed vote set at a newer flag still emits its
            // genuine value rather than being folded into an accepted-set refresh. This holds against
            // persisted evidence too: only the layer that owns batch memory can surface the conflict
            // without flipping it.
            conflicts.push({ validatorMasterKey: validatorKey, flagLedgerIndex, changedAt: obs.changedAt });
            continue;
        }
        if (previous !== undefined && flagLedgerIndex === previous.flagLedgerIndex) {
            // Exact same-flag replay is already recorded evidence. The contradictory branch above owns
            // the only other same-flag outcome.
            continue;
        }
        // Every strictly newer accepted round is evidence, even when the complete set is unchanged or
        // empty. Only advance memory when the write was emitted, so a conflicting set never flips
        // in-batch memory out of step with emitted history.
        const voteSet: AmendmentVoteSetWrite = {
            validatorMasterKey: validatorKey,
            flagLedgerIndex,
            changedAt: obs.changedAt,
            amendmentIds,
        };
        if (pushVoteSet(voteSet, canonical)) {
            memory.set(validatorKey, { canonical, flagLedgerIndex });
        }
    }
    return { voteSets, conflicts };
}

/**
 * Canonicalize an amendment set: drop duplicate ids and sort the canonical strings, so two orderings
 * of the same yes votes compare equal. The `canonical` string joins the sorted ids on a NUL, which is
 * unambiguous because amendment ids are fixed-length hex.
 */
function canonicalizeAmendmentSet(amendmentIds: readonly AmendmentId[]): {
    canonical: string;
    amendmentIds: AmendmentId[];
} {
    const sorted = [...new Set(amendmentIds)].sort((left, right) => {
        if (left < right) return -1;
        if (left > right) return 1;
        return 0;
    });
    return { canonical: sorted.join('\0'), amendmentIds: sorted };
}

function voteSetFlagKey(validatorMasterKey: ValidatorMasterPublicKey, flagLedgerIndex: LedgerIndex): string {
    return `${validatorMasterKey}\0${flagLedgerIndex}`;
}
