import {
    Result,
    type CrawlRunId,
    type CrawlRunResult,
    type NodeObservation,
    type NodePeerListingSnapshot,
} from '@vhs-plus/domain';
import type { Db } from '../db.ts';
import { PostgresOperationFailedError, type ObserverStoreError } from '../errors.ts';
import { finishCrawlRun, startCrawlRun } from '../repositories/crawl.ts';
import type { DirectCrawlEndpoint } from '../repositories/endpoints.ts';
import { recordNodeObservations as recordNodeObservationRows } from '../repositories/nodes.ts';
import { runOp } from './op.ts';

/** The crawl-facing Postgres write surface. */
export interface PostgresCrawlStore {
    startCrawl(args: { readonly startedAt: Date }): Promise<Result<CrawlRunId, ObserverStoreError>>;
    endCrawl(args: {
        readonly crawlId: CrawlRunId;
        readonly finishedAt: Date;
        readonly nodesDiscovered: number;
        readonly result: CrawlRunResult;
    }): Promise<Result<void, ObserverStoreError>>;
    recordNodeObservations(
        observations: readonly NodeObservation[],
        directEndpoints: readonly DirectCrawlEndpoint[],
        peerListings?: readonly NodePeerListingSnapshot[],
    ): Promise<Result<void, ObserverStoreError>>;
}

/** Build the concrete Postgres adapter for the crawl worker seam. */
export function createPostgresCrawlStore(db: Db): PostgresCrawlStore {
    return {
        // crawl_run lifecycle is written directly through the facade (not the Writer): low-rate,
        // must-not-drop, two-phase. startCrawl closes any orphan then opens a run, in one transaction.
        startCrawl(args) {
            return runOp('startCrawl', () => startCrawlRun(db, args.startedAt));
        },

        // finishCrawlRun already returns a typed Result, so only a thrown error needs wrapping here.
        async endCrawl(args) {
            try {
                return await finishCrawlRun(db, args);
            } catch (cause: unknown) {
                return Result.err(new PostgresOperationFailedError({ operation: 'endCrawl', cause }));
            }
        },

        // One crawl's node observations: compare version/state with latest persisted values, apply
        // coverage against its current epoch, and upsert direct endpoints in the same transaction.
        recordNodeObservations(observations, directEndpoints, peerListings = []) {
            return runOp('recordNodeObservations', () =>
                recordNodeObservationRows(db, observations, directEndpoints, peerListings),
            );
        },
    };
}
