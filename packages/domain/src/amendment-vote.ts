// Domain-only rule for complete amendment ballots. Callers provide the latest persisted complete
// ballot per validator and this module returns the verdict: complete changed-only ballots to write
// and same-flag contradictions to surface. Persistence mechanics stay with the caller.
//
// The unit of change is the whole amendment set one validator signed in one pre-flag full validation,
// not one amendment. Presence in a written ballot's entries is a yes; absence from that complete
// ballot is a no. The first ballot is stored even when empty, because an empty ballot (a vote for
// nothing) is still an observation and later yes-to-no derivation needs the baseline. No row is ever
// written for a no vote.
//
// Deliberate twin: validator-status.ts shares this fold machinery (flag-ledger sort, pending map,
// same-flag conflict handling without flipping memory, stale fence, accepted-only memory update) with
// a different payload: a scalar server version there, a canonical amendment set here. The duplication
// is chosen over a generic helper for readability, so any structural change here must be mirrored
// there. The two already diverged once, do not let it happen silently again.
import { amendmentIdToString, type AmendmentId } from './values/amendment-id.ts';
import { ledgerIndexToNumber, type LedgerIndex } from './values/ledger-index.ts';
import { validatorMasterPublicKeyToString, type ValidatorMasterPublicKey } from './values/validator-public-key.ts';

/**
 * The complete amendment vote set one validator published in one observed pre-flag full validation.
 * Presence in `amendmentIds` is a yes vote; absence is a no. An empty set is itself an observation
 * (the validator voted for nothing), which is why the whole set is one fact: the persistence layer
 * can only derive a later yes-to-no change when it knows the list was observed and complete.
 */
export interface AmendmentVoteSetObservation {
    readonly validatorMasterKey: ValidatorMasterPublicKey;
    readonly flagLedgerIndex: LedgerIndex;
    readonly changedAt: Date;
    readonly amendmentIds: readonly AmendmentId[];
}

/** The latest known complete ballot for one validator, as previously recorded evidence. */
export interface AmendmentBallotCurrent {
    readonly flagLedgerIndex: number;
    readonly amendmentIds: readonly string[];
}

/**
 * One complete ballot to write: a header keyed by validator and flag ledger, plus its canonical yes
 * amendment ids. The set may be empty, which is a durable header with zero entries. Keys are the
 * canonical string forms because prior state comes back from persistence in string form; the key is
 * validator identity, never node.
 */
export interface AmendmentBallotWrite {
    readonly validatorMasterKey: string;
    readonly flagLedgerIndex: number;
    readonly changedAt: Date;
    readonly amendmentIds: readonly string[];
}

/** One same-flag ballot contradiction the caller should record as a conflict, first evidence winning. */
export interface AmendmentBallotConflict {
    readonly validatorMasterKey: string;
    readonly flagLedgerIndex: number;
    readonly changedAt: Date;
}

/** Complete changed-only ballots to write, and same-flag contradictions to surface as conflicts. */
export interface AmendmentBallotDecision {
    readonly ballots: readonly AmendmentBallotWrite[];
    readonly conflicts: readonly AmendmentBallotConflict[];
}

/**
 * Decide complete ballots from observed vote sets against the latest known ballot per validator, keyed
 * by canonical validator master key string. Each observed set is canonicalized (duplicates removed,
 * canonical strings sorted) before comparison. A ballot is emitted on the first observation for a
 * validator (even an empty set) or when the complete set actually changed, sets older than the latest
 * evidence for a validator are fenced out as stale, and a contradictory set at the same flag ledger
 * becomes a conflict with first evidence winning. This module owns the whole same-flag
 * first-evidence-wins verdict, including against persisted evidence, because only the layer that owns
 * batch memory can surface the conflict without flipping it.
 */
export function decideAmendmentBallots(
    observations: readonly AmendmentVoteSetObservation[],
    latestBallots: ReadonlyMap<string, AmendmentBallotCurrent>,
): AmendmentBallotDecision {
    const memory = new Map<string, { canonical: string; flagLedgerIndex: number }>();
    for (const [validatorKey, ballot] of latestBallots) {
        memory.set(validatorKey, {
            canonical: canonicalizeAmendmentSet(ballot.amendmentIds).canonical,
            flagLedgerIndex: ballot.flagLedgerIndex,
        });
    }
    const ballots: AmendmentBallotWrite[] = [];
    const conflicts: AmendmentBallotConflict[] = [];
    const pending = new Map<string, string>();

    const push = (write: AmendmentBallotWrite, canonical: string): boolean => {
        const flagKey = ballotFlagKey(write.validatorMasterKey, write.flagLedgerIndex);
        const pendingCanonical = pending.get(flagKey);
        if (pendingCanonical !== undefined) {
            if (pendingCanonical !== canonical) {
                conflicts.push({
                    validatorMasterKey: write.validatorMasterKey,
                    flagLedgerIndex: write.flagLedgerIndex,
                    changedAt: write.changedAt,
                });
            }
            return false;
        }
        pending.set(flagKey, canonical);
        ballots.push(write);
        return true;
    };

    // Fold in flag-ledger order: folding in arrival order would let a later flag ledger earlier in the
    // batch fence out an older observation's genuine ballot.
    const ordered = [...observations].sort(
        (a, b) => ledgerIndexToNumber(a.flagLedgerIndex) - ledgerIndexToNumber(b.flagLedgerIndex),
    );
    for (const obs of ordered) {
        const validatorKey = validatorMasterPublicKeyToString(obs.validatorMasterKey);
        const flagLedgerIndex = ledgerIndexToNumber(obs.flagLedgerIndex);
        const { canonical, amendmentIds } = canonicalizeAmendmentSet(
            obs.amendmentIds.map((id) => amendmentIdToString(id)),
        );
        const previous = memory.get(validatorKey);
        if (previous !== undefined && flagLedgerIndex < previous.flagLedgerIndex) {
            continue;
        }
        if (
            previous !== undefined &&
            flagLedgerIndex === previous.flagLedgerIndex &&
            previous.canonical !== canonical
        ) {
            // Same flag ledger, contradictory ballot: a different complete set is already recorded for
            // this flag and this observation disagrees. Surface it, first evidence wins, and leave
            // in-batch memory unchanged so a later changed ballot at a newer flag still emits its
            // genuine ballot rather than being folded into an accepted-set refresh. This holds against
            // persisted evidence too: only the layer that owns batch memory can surface the conflict
            // without flipping it.
            conflicts.push({ validatorMasterKey: validatorKey, flagLedgerIndex, changedAt: obs.changedAt });
            continue;
        }
        // An unchanged ballot needs no write: refreshing its flag ledger is not new evidence and is
        // always accepted. Otherwise only accept the belief update when the write was emitted, so a
        // conflicting ballot never flips in-batch memory out of step with emitted history.
        const write: AmendmentBallotWrite = {
            validatorMasterKey: validatorKey,
            flagLedgerIndex,
            changedAt: obs.changedAt,
            amendmentIds,
        };
        const accepted = previous !== undefined && previous.canonical === canonical ? true : push(write, canonical);
        if (accepted) {
            memory.set(validatorKey, { canonical, flagLedgerIndex });
        }
    }
    return { ballots, conflicts };
}

/**
 * Canonicalize an amendment set: drop duplicate ids and sort the canonical strings, so two orderings
 * of the same yes votes compare equal. The `canonical` string joins the sorted ids on a NUL, which is
 * unambiguous because amendment ids are fixed-length hex.
 */
function canonicalizeAmendmentSet(amendmentIds: readonly string[]): { canonical: string; amendmentIds: string[] } {
    const sorted = [...new Set(amendmentIds)].sort();
    return { canonical: sorted.join('\0'), amendmentIds: sorted };
}

function ballotFlagKey(validatorMasterKey: string, flagLedgerIndex: number): string {
    return `${validatorMasterKey}\0${flagLedgerIndex}`;
}
