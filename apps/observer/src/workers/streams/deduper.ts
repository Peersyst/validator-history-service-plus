import type { LedgerHash, LedgerIndex, ValidationStatus, ValidatorSigningPublicKey } from '@vhs-plus/domain';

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
    // `corroboratedTip` anchors pruning and must be the quorum-corroborated tip, never the incoming
    // message's own index: an unauthenticated far-future index driving the prune would wipe the dedup
    // memory of every honest ledger, so each relayed honest copy would pay signature verification
    // again (the CPU amplification this dedup exists to prevent). A null tip (startup) never prunes.
    firstSeen(key: ValidationDedupKey, corroboratedTip: number | null): boolean;
    // Release a slot claimed by `firstSeen`. Used when a first-arrival copy loses its dedup race by
    // failing signature verification, so an honest copy of the same validation can still land.
    evict(key: ValidationDedupKey): void;
}

// Dedup memory window in ledgers (~4s each) behind the corroborated tip. Late duplicates and
// full-after-partial upgrades land within seconds. Ledgers behind the tip by more than the window
// are forgotten.
const PRUNE_WINDOW_LEDGERS = 256;

// Hard cap on tracked ledgers. The corroborated-tip prune is the normal path. This backstop keeps
// memory bounded even when distinct unauthenticated far-future indexes land faster than the
// tip-anchored prune forgets them.
const MAX_TRACKED_LEDGERS = 1024;

/** Build the deduper. Memory stays bounded by pruning ledgers that fall behind the window. */
export function createValidationDeduper(): ValidationDeduper {
    const byLedger = new Map<number, Set<string>>();
    let prunedBefore = 0;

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
        firstSeen(key, corroboratedTip) {
            if (corroboratedTip !== null) {
                pruneBelow(corroboratedTip - PRUNE_WINDOW_LEDGERS);
            }
            const id = dedupId(key);
            let keys = byLedger.get(key.ledgerIndex);
            if (keys === undefined) {
                keys = new Set();
                byLedger.set(key.ledgerIndex, keys);
                if (byLedger.size > MAX_TRACKED_LEDGERS) {
                    evictLowestLedgers(byLedger, byLedger.size - MAX_TRACKED_LEDGERS);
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

function evictLowestLedgers(byLedger: Map<number, Set<string>>, count: number): void {
    const lowest = [...byLedger.keys()].sort((a, b) => a - b).slice(0, count);
    for (const index of lowest) {
        byLedger.delete(index);
    }
}
