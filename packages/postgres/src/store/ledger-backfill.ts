import { Result, type CorroboratedLedgerBranch } from '@vhs-plus/domain';
import type { Db } from '../db.ts';
import type { PostgresOperationFailedError } from '../errors.ts';
import { recordCorroboratedLedgerBranches } from '../repositories/ledgers.ts';
import { runOp } from './op.ts';

/** Direct persistence seam used by corroborated ledger backfill, deliberately outside the bounded writer. */
export interface PostgresLedgerBackfillStore {
    /** Persist every branch independently corroborated by one backfill target. */
    recordCorroboratedLedgerBranches(
        branches: readonly CorroboratedLedgerBranch[],
    ): Promise<Result<void, PostgresOperationFailedError>>;
}

/** Build the narrow Result-safe adapter for corroborated ledger backfill writes. */
export function createPostgresLedgerBackfillStore(db: Db): PostgresLedgerBackfillStore {
    return {
        recordCorroboratedLedgerBranches(branches) {
            return runOp('recordBackfilledLedgerBranches', () => recordCorroboratedLedgerBranches(db, branches));
        },
    };
}
