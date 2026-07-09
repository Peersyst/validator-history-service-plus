import { Result, type LedgerClose } from '@vhs-plus/domain';
import type { Db } from '../db.ts';
import type { ObserverStoreError } from '../errors.ts';
import { recordLedgerCloses } from '../repositories/ledgers.ts';
import { runOp } from './op.ts';

/** Direct persistence seam used by confirmed ledger backfill, deliberately outside the bounded writer. */
export interface PostgresLedgerBackfillStore {
    recordLedgerCloses(closes: readonly LedgerClose[]): Promise<Result<void, ObserverStoreError>>;
}

/** Build the narrow Result-safe adapter for confirmed ledger backfill writes. */
export function createPostgresLedgerBackfillStore(db: Db): PostgresLedgerBackfillStore {
    return {
        recordLedgerCloses(closes) {
            return runOp('recordBackfilledLedgerCloses', () => recordLedgerCloses(db, closes));
        },
    };
}
