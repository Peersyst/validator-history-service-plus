// Domain-only rule for amendment vote transitions. Callers provide the latest persisted vote per
// (validator, amendment) and this module returns the verdict: changed-only transition rows to
// append and same-flag contradictions to surface. Persistence mechanics stay with the caller.
//
// Deliberate twin: validator-status.ts shares this fold machinery (flag-ledger sort, pending map,
// same-flag conflict handling without flipping memory) with a different payload. The duplication is chosen
// over a generic helper for readability, so any structural change here must be mirrored there. The
// two already diverged once, do not let it happen silently again.
import { amendmentIdToString, type AmendmentId } from './values/amendment-id.ts';
import { ledgerIndexToNumber, type LedgerIndex } from './values/ledger-index.ts';
import { validatorMasterPublicKeyToString, type ValidatorMasterPublicKey } from './values/validator-public-key.ts';

/**
 * The complete amendment vote set one validator published in one observed pre-flag full validation.
 * Presence in `amendmentIds` is a yes vote; absence is a no. An empty set is itself an observation
 * (the validator voted for nothing), which is why the whole set is one fact: the persistence layer
 * can only derive yes-to-no transitions when it knows the list was observed and complete.
 */
export interface AmendmentVoteSetObservation {
    readonly validatorMasterKey: ValidatorMasterPublicKey;
    readonly flagLedgerIndex: LedgerIndex;
    readonly changedAt: Date;
    readonly amendmentIds: readonly AmendmentId[];
}

/** The latest known vote for one (validator, amendment) pair, as previously recorded evidence. */
export interface AmendmentVoteCurrent {
    readonly vote: boolean;
    readonly flagLedgerIndex: number;
}

/**
 * One derived vote transition or contradiction. Keys are the canonical string forms because prior
 * state comes back from persistence in string form; the key is validator identity, never node.
 */
export interface AmendmentVoteTransition {
    readonly validatorMasterKey: string;
    readonly amendmentId: string;
    readonly changedAt: Date;
    readonly vote: boolean;
    readonly flagLedgerIndex: number;
}

/** Changed-only transitions to append, and same-flag contradictions the caller should handle as conflicts. */
export interface AmendmentVoteDecision {
    readonly transitions: readonly AmendmentVoteTransition[];
    readonly conflicts: readonly AmendmentVoteTransition[];
}

/**
 * Decide vote transitions from observed vote sets against the latest known votes, keyed by canonical
 * validator master key and amendment id strings. Presence in an observed set is a yes, absence is a
 * no: the set came from an observed pre-flag full validation, so absence is evidence, while a
 * validator the observer did not see produces no transitions at all. A transition is emitted only
 * when the vote actually changed, sets older than the latest evidence for an amendment are fenced
 * out as stale, and contradictory evidence at the same flag ledger becomes a conflict with first
 * evidence winning. This module owns the whole same-flag first-evidence-wins verdict, including
 * against persisted evidence, because only the layer that owns batch memory can surface the conflict
 * without flipping it.
 */
export function decideAmendmentVoteTransitions(
    observations: readonly AmendmentVoteSetObservation[],
    latestVotes: ReadonlyMap<string, ReadonlyMap<string, AmendmentVoteCurrent>>,
): AmendmentVoteDecision {
    const memory = new Map<string, Map<string, AmendmentVoteCurrent>>();
    for (const [validatorKey, votes] of latestVotes) {
        memory.set(validatorKey, new Map(votes));
    }
    const transitions: AmendmentVoteTransition[] = [];
    const pending = new Map<string, boolean>();
    const conflicts: AmendmentVoteTransition[] = [];

    const push = (transition: AmendmentVoteTransition): boolean => {
        const flagKey = transitionFlagKey(transition);
        const pendingVote = pending.get(flagKey);
        if (pendingVote !== undefined) {
            if (pendingVote !== transition.vote) {
                conflicts.push(transition);
            }
            return false;
        }
        pending.set(flagKey, transition.vote);
        transitions.push(transition);
        return true;
    };

    // Fold in flag-ledger order: folding in arrival order would let a later flag ledger earlier in
    // the batch fence out an older observation's genuine transition.
    const ordered = [...observations].sort(
        (a, b) => ledgerIndexToNumber(a.flagLedgerIndex) - ledgerIndexToNumber(b.flagLedgerIndex),
    );
    for (const obs of ordered) {
        const validatorKey = validatorMasterPublicKeyToString(obs.validatorMasterKey);
        const flagLedgerIndex = ledgerIndexToNumber(obs.flagLedgerIndex);
        const observed = new Set(obs.amendmentIds.map((id) => amendmentIdToString(id)));
        const votes = memory.get(validatorKey) ?? new Map<string, AmendmentVoteCurrent>();
        memory.set(validatorKey, votes);

        for (const amendmentId of observed) {
            const previous = votes.get(amendmentId);
            if (previous !== undefined && flagLedgerIndex < previous.flagLedgerIndex) {
                continue;
            }
            if (previous !== undefined && flagLedgerIndex === previous.flagLedgerIndex && !previous.vote) {
                // Same flag ledger, contradictory evidence: a no was already recorded for this flag
                // and this observed set says present. Surface it, first evidence wins, and leave
                // in-batch memory as the accepted no so a later present at a newer flag still
                // emits its genuine yes rather than being folded into an accepted-yes refresh.
                conflicts.push({
                    validatorMasterKey: validatorKey,
                    amendmentId,
                    changedAt: obs.changedAt,
                    vote: true,
                    flagLedgerIndex,
                });
                continue;
            }
            // A previous yes needs no push: refreshing its flag ledger is not new evidence and is
            // always accepted. Otherwise only accept the belief update when the push was emitted, so
            // a conflicting transition never flips in-batch memory out of step with emitted history.
            const accepted =
                previous !== undefined && previous.vote
                    ? true
                    : push({
                          validatorMasterKey: validatorKey,
                          amendmentId,
                          changedAt: obs.changedAt,
                          vote: true,
                          flagLedgerIndex,
                      });
            if (accepted) {
                votes.set(amendmentId, { vote: true, flagLedgerIndex });
            }
        }
        for (const [amendmentId, previous] of votes) {
            if (!previous.vote || observed.has(amendmentId)) {
                continue;
            }
            if (flagLedgerIndex === previous.flagLedgerIndex) {
                // Same flag ledger, contradictory evidence: a yes was already recorded for this
                // flag and this observed set says absent. Surface it, first evidence wins.
                conflicts.push({
                    validatorMasterKey: validatorKey,
                    amendmentId,
                    changedAt: obs.changedAt,
                    vote: false,
                    flagLedgerIndex,
                });
                continue;
            }
            if (flagLedgerIndex < previous.flagLedgerIndex) {
                continue;
            }
            const accepted = push({
                validatorMasterKey: validatorKey,
                amendmentId,
                changedAt: obs.changedAt,
                vote: false,
                flagLedgerIndex,
            });
            if (accepted) {
                votes.set(amendmentId, { vote: false, flagLedgerIndex });
            }
        }
    }
    return { transitions, conflicts };
}

function transitionFlagKey(transition: AmendmentVoteTransition): string {
    return `${transition.validatorMasterKey}\0${transition.amendmentId}\0${transition.flagLedgerIndex}`;
}
