import {
    Result,
    type CrawlRunId,
    type CrawlRunResult,
    type NodeObservation,
    type NodePeerListingSnapshot,
} from '@vhs-plus/domain';
import type { Db } from '../db.ts';
import { CrawlRunNotOpenError, PostgresOperationFailedError } from '../errors.ts';
import { finishCrawlRun, startCrawlRun } from '../repositories/crawl.ts';
import { NodeEndpointChangeConflictError, type DirectCrawlEndpoint } from '../repositories/endpoints.ts';
import { loadNodePublicKeysSnapshot } from '../repositories/node-identities.ts';
import { recordNodeObservations as recordNodeObservationRows } from '../repositories/node-observations.ts';
import { runOp } from './op.ts';

/** The crawl-facing Postgres write surface. */
export interface PostgresCrawlStore {
    startCrawl(args: { readonly startedAt: Date }): Promise<Result<CrawlRunId, PostgresOperationFailedError>>;
    // finishCrawlRun returns a tagged CrawlRunNotOpen when the run is missing or already closed. Every
    // other failure is a thrown exception wrapped as PostgresOperationFailed.
    endCrawl(args: {
        readonly crawlId: CrawlRunId;
        readonly finishedAt: Date;
        readonly nodesDiscovered: number;
        readonly result: CrawlRunResult;
    }): Promise<Result<void, CrawlRunNotOpenError | PostgresOperationFailedError>>;
    // A divergent endpoint-change at an existing (node, changed_at) key surfaces as the tagged
    // NodeEndpointChangeConflict (not a generic PostgresOperationFailed) so the caller can recognize it.
    recordNodeObservations(
        observations: readonly NodeObservation[],
        directEndpoints: readonly DirectCrawlEndpoint[],
        peerListings?: readonly NodePeerListingSnapshot[],
    ): Promise<Result<void, PostgresOperationFailedError | NodeEndpointChangeConflictError>>;
    /** Boot-time seed for the listed-key admission gate: every anchored node public key. */
    loadNodePublicKeys(): Promise<Result<readonly string[], PostgresOperationFailedError>>;
}

/** Build the concrete Postgres adapter for the crawl worker's store interface. */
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

        // One crawl's node observations: compare version/state with latest persisted values, update the
        // current coverage row (with prune history), and apply direct endpoints (with change history) in
        // the same transaction. A divergent endpoint-change key rolls back with its tagged conflict
        // preserved. Every other failure is wrapped as PostgresOperationFailed like the shared runOp.
        async recordNodeObservations(observations, directEndpoints, peerListings = []) {
            try {
                await recordNodeObservationRows(db, observations, directEndpoints, peerListings);
                return Result.ok(undefined);
            } catch (cause: unknown) {
                if (cause instanceof NodeEndpointChangeConflictError) {
                    return Result.err(cause);
                }
                return Result.err(new PostgresOperationFailedError({ operation: 'recordNodeObservations', cause }));
            }
        },

        loadNodePublicKeys() {
            return runOp('loadNodePublicKeys', () => loadNodePublicKeysSnapshot(db));
        },
    };
}
