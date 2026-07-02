import { Result, type CrawlRunId, type CrawlRunResult, type NodeObservation } from '@vhs-plus/domain';
import type { Db } from '../db.ts';
import { PostgresOperationFailedError, type ObserverStoreError } from '../errors.ts';
import { finishCrawlRun, startCrawlRun } from '../repositories/crawl.ts';
import { recordNodeObservations as recordNodeObservationRows } from '../repositories/nodes.ts';

/** The crawl-facing Postgres write surface. */
export interface PostgresCrawlStore {
    startCrawl(args: { readonly startedAt: Date }): Promise<Result<CrawlRunId, ObserverStoreError>>;
    endCrawl(args: {
        readonly crawlId: CrawlRunId;
        readonly finishedAt: Date;
        readonly nodesDiscovered: number;
        readonly result: CrawlRunResult;
    }): Promise<Result<void, ObserverStoreError>>;
    recordNodeObservations(observations: readonly NodeObservation[]): Promise<Result<void, ObserverStoreError>>;
}

/** Build the concrete Postgres adapter for the crawl worker seam. */
export function createPostgresCrawlStore(db: Db): PostgresCrawlStore {
    return {
        // crawl_run lifecycle is written directly through the facade (not the Writer): low-rate,
        // must-not-drop, two-phase. startCrawl closes any orphan then opens a run, in one transaction.
        async startCrawl(args) {
            try {
                return Result.ok(await startCrawlRun(db, args.startedAt));
            } catch (cause: unknown) {
                return Result.err(new PostgresOperationFailedError({ operation: 'startCrawl', cause }));
            }
        },

        async endCrawl(args) {
            try {
                return await finishCrawlRun(db, args);
            } catch (cause: unknown) {
                return Result.err(new PostgresOperationFailedError({ operation: 'endCrawl', cause }));
            }
        },

        // One crawl's node observations: compare version/state with latest persisted values and
        // apply coverage against its current epoch in the same node-coverage write path.
        async recordNodeObservations(observations) {
            try {
                await recordNodeObservationRows(db, observations);
                return Result.ok();
            } catch (cause: unknown) {
                return Result.err(new PostgresOperationFailedError({ operation: 'recordNodeObservations', cause }));
            }
        },
    };
}
