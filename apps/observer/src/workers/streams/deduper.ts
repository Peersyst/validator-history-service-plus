import type { LedgerHash, LedgerIndex, ValidationStatus, ValidatorSigningPublicKey } from '@vhs-plus/domain';
import { validationLedgerWindowBounds } from './validation-window.ts';

/**
 * The first-arrival dedup key: `status` is part of the key so a later `full` is still recorded
 * after an earlier `partial`, composing with the repository's full-beats-partial merge rule.
 */
export interface ValidationDedupKey {
    readonly validationPublicKey: ValidatorSigningPublicKey;
    readonly ledgerIndex: LedgerIndex;
    readonly ledgerHash: LedgerHash;
    readonly status: ValidationStatus;
}

/** Bounded first-arrival dedup across all connected nodes. */
export interface ValidationDeduper {
    // `agreedLedgerIndex` anchors pruning and must be the ledger index agreed by the connection quorum,
    // never the incoming message's own index: an unauthenticated far-future index driving the prune
    // would wipe the dedup memory of every honest ledger, so each relayed honest copy would pay
    // signature verification again (the CPU amplification this dedup exists to prevent). A null agreed
    // index (startup) never prunes.
    firstSeen(key: ValidationDedupKey, agreedLedgerIndex: number | null): boolean;
    // Release a slot claimed by `firstSeen`. Used when a first-arrival copy loses its dedup race by
    // failing signature verification, so an honest copy of the same validation can still land.
    evict(key: ValidationDedupKey): void;
}

// Dedup memory window in ledgers (~4s each) behind the agreed ledger index. Late duplicates and
// full-after-partial upgrades land within seconds. Ledgers behind the agreed index by more than the
// window are forgotten.
const PRUNE_WINDOW_LEDGERS = 256;

// Hard cap on tracked ledgers, a backstop for the null-agreed-index startup path and any far-future
// index the converter pre-filter did not stop. The quorum-anchored prune is the normal path; only
// ledgers above the agreed index escape it, so over the cap the eviction removes entries furthest above
// the agreed index + slack first. The protected window [agreed - PRUNE_WINDOW_LEDGERS, agreed + slack]
// holds the honest hot-window entries and is never cut while any above-window entry remains, so a
// far-future flood can no longer evict the honest near-agreed-index memory. With a null agreed index
// there is no window, so it falls back to lowest-first.
const MAX_TRACKED_LEDGERS = 1024;

/** Build the deduper. Memory stays bounded by pruning ledgers that fall behind the window. */
export function createValidationDeduper(): ValidationDeduper {
    const byLedger = new Map<number, Set<string>>();
    let prunedBefore = 0;
    // True until the first `firstSeen` call carrying a non-null agreed index. Every claim made while this
    // holds happened before any quorum agreed an index, so the converter dropped the validation and could
    // never place its row in a hot window. Those startup claims must be released the instant a quorum forms,
    // or an honest relay of the same validation arriving after quorum would be suppressed as a duplicate for
    // the full prune horizon. The claims are kept during startup so relayed pre-quorum copies still collapse
    // on the dedup key (one signature verify, one diagnostic), instead of each re-verifying and re-emitting.
    let preQuorumStartup = true;

    function pruneBelow(beforeLedgerIndex: number): void {
        if (beforeLedgerIndex <= prunedBefore) {
            return;
        }
        prunedBefore = beforeLedgerIndex;
        for (const index of byLedger.keys()) {
            if (index < beforeLedgerIndex) {
                byLedger.delete(index);
            }
        }
    }

    return {
        firstSeen(key, agreedLedgerIndex) {
            if (agreedLedgerIndex !== null) {
                if (preQuorumStartup) {
                    // First quorum-agreed index: release every startup-phase claim exactly once, before this
                    // incoming key is checked, so a validation claimed pre-quorum can now be admitted. During
                    // startup only null indexes arrive, so every tracked entry is a startup claim and clearing
                    // the whole map is precisely clearing the startup set.
                    preQuorumStartup = false;
                    byLedger.clear();
                }
                pruneBelow(agreedLedgerIndex - PRUNE_WINDOW_LEDGERS);
            }
            const id = dedupId(key);
            let keys = byLedger.get(key.ledgerIndex);
            if (keys === undefined) {
                keys = new Set();
                byLedger.set(key.ledgerIndex, keys);
                if (byLedger.size > MAX_TRACKED_LEDGERS) {
                    // The entry just inserted is never its own eviction victim: if it were, firstSeen would
                    // delete it and then `keys.add(id)` below would mutate an orphaned Set, returning true while
                    // retaining no dedup memory, so every relayed copy would re-pay signature verification.
                    evictOverCap(byLedger, byLedger.size - MAX_TRACKED_LEDGERS, agreedLedgerIndex, key.ledgerIndex);
                }
            }
            if (keys.has(id)) {
                return false;
            }
            keys.add(id);
            return true;
        },
        evict(key) {
            const keys = byLedger.get(key.ledgerIndex);
            if (keys === undefined) {
                return;
            }
            keys.delete(dedupId(key));
            if (keys.size === 0) {
                byLedger.delete(key.ledgerIndex);
            }
        },
    };
}

function dedupId(key: ValidationDedupKey): string {
    return `${key.validationPublicKey}\0${key.ledgerHash}\0${key.status}`;
}

// Over the cap, evict the entries furthest above the protected window first: they are the only ones the
// quorum-anchored prune cannot reclaim, so they are what actually accumulates under a far-future flood.
// Only after none remain above the window does it fall back to lowest-first, which drops the below-window
// tail before ever touching the protected window. A null agreed index has no window, so it degrades to
// lowest-first. `keepLedgerIndex` is the ledger index just inserted by the caller and is excluded from
// candidacy in both paths: it must never evict itself (see firstSeen). Because the map only exceeds the
// cap by that one new entry, there are always >= count other candidates to bring it back to the cap.
function evictOverCap(
    byLedger: Map<number, Set<string>>,
    count: number,
    agreedLedgerIndex: number | null,
    keepLedgerIndex: number,
): void {
    if (agreedLedgerIndex === null) {
        evictLowestLedgers(byLedger, count, keepLedgerIndex);
        return;
    }
    const protectedUpper = validationLedgerWindowBounds(agreedLedgerIndex, PRUNE_WINDOW_LEDGERS).newestLedgerIndex;
    const aboveWindow = [...byLedger.keys()]
        .filter((index) => index > protectedUpper && index !== keepLedgerIndex)
        .sort((a, b) => b - a);
    let removed = 0;
    for (const index of aboveWindow) {
        if (removed >= count) {
            break;
        }
        byLedger.delete(index);
        removed++;
    }
    if (removed < count) {
        evictLowestLedgers(byLedger, count - removed, keepLedgerIndex);
    }
}

function evictLowestLedgers(byLedger: Map<number, Set<string>>, count: number, keepLedgerIndex: number): void {
    const lowest = [...byLedger.keys()]
        .filter((index) => index !== keepLedgerIndex)
        .sort((a, b) => a - b)
        .slice(0, count);
    for (const index of lowest) {
        byLedger.delete(index);
    }
}
