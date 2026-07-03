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
    firstSeen(key: ValidationDedupKey): boolean;
}

// Dedup memory window in ledgers (~4s each). Late duplicates and full-after-partial upgrades land
// within seconds. Ledgers behind the highest seen index by more than the window are forgotten.
const PRUNE_WINDOW_LEDGERS = 256;

// Hard cap on tracked ledgers. The watermark prune is the normal path. This backstop keeps memory
// bounded even if one untrusted node poisons the monotonic watermark with a far-future index.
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
        firstSeen(key) {
            pruneBelow(key.ledgerIndex - PRUNE_WINDOW_LEDGERS);
            const id = `${key.validationPublicKey}\0${key.ledgerHash}\0${key.status}`;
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
    };
}

function evictLowestLedgers(byLedger: Map<number, Set<string>>, count: number): void {
    const lowest = [...byLedger.keys()].sort((a, b) => a - b).slice(0, count);
    for (const index of lowest) {
        byLedger.delete(index);
    }
}
