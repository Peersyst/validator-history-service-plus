import { Result, type CorroboratedLedgerBranch, type LedgerBranchKey, type LedgerHash } from '@vhs-plus/domain';
import type { Db } from '../db.ts';
import type { ObserverStoreError } from '../errors.ts';
import {
    fillLedgerBranchParentHash,
    loadBranchesMissingParentHash,
    recordCorroboratedLedgerBranches,
    type LedgerBranchParentPage,
    type LedgerParentFillOutcome,
} from '../repositories/ledgers.ts';
import { runOp } from './op.ts';

/** Direct persistence seam used by corroborated ledger backfill, deliberately outside the bounded writer. */
export interface PostgresLedgerBackfillStore {
    /** Persist every branch independently corroborated by one backfill target. */
    recordCorroboratedLedgerBranches(
        branches: readonly CorroboratedLedgerBranch[],
    ): Promise<Result<void, ObserverStoreError>>;
    /** Read one keyset page of branch keys still missing a parent hash for bounded fair enrichment. */
    loadBranchesMissingParentHash(args: {
        readonly after: LedgerBranchKey | null;
        readonly through: LedgerBranchKey | null;
        readonly limit: number;
    }): Promise<Result<LedgerBranchParentPage, ObserverStoreError>>;
    /** Fill one branch's null parent hash from an exact-hash enrichment response, conflict-safe. */
    fillLedgerBranchParentHash(args: {
        readonly key: LedgerBranchKey;
        readonly parentHash: LedgerHash;
        readonly observedAt: Date;
    }): Promise<Result<LedgerParentFillOutcome, ObserverStoreError>>;
}

/** Build the narrow Result-safe adapter for corroborated ledger backfill writes. */
export function createPostgresLedgerBackfillStore(db: Db): PostgresLedgerBackfillStore {
    return {
        recordCorroboratedLedgerBranches(branches) {
            return runOp('recordBackfilledLedgerBranches', () => recordCorroboratedLedgerBranches(db, branches));
        },
        loadBranchesMissingParentHash(args) {
            return runOp('loadBranchesMissingParentHash', () => loadBranchesMissingParentHash(db, args));
        },
        fillLedgerBranchParentHash(args) {
            return runOp('fillLedgerBranchParentHash', () => fillLedgerBranchParentHash(db, args));
        },
    };
}
