import type { CrawlRunId } from '@vhs-plus/domain';

/** Expected failure when a caller tries to record conflicting evidence for one publisher UNL sequence. */
export class UnlSequenceConflictError extends Error {
    readonly _tag = 'UnlSequenceConflict' as const;
    readonly publisherId: string;
    readonly listSequence: number;

    constructor(args: { readonly publisherId: string; readonly listSequence: number }) {
        super(`Conflicting UNL list for ${args.publisherId} sequence ${args.listSequence}`);
        this.name = 'UnlSequenceConflictError';
        this.publisherId = args.publisherId;
        this.listSequence = args.listSequence;
    }
}

/** Expected failure when a caller tries to record conflicting evidence for one publisher manifest sequence. */
export class PublisherManifestConflictError extends Error {
    readonly _tag = 'PublisherManifestConflict' as const;
    readonly publisherId: string;
    readonly seq: number;

    constructor(args: { readonly publisherId: string; readonly seq: number }) {
        super(`Conflicting publisher manifest for ${args.publisherId} sequence ${args.seq}`);
        this.name = 'PublisherManifestConflictError';
        this.publisherId = args.publisherId;
        this.seq = args.seq;
    }
}

/** Expected failure when a caller tries to close a crawl run that is missing or no longer open. */
export class CrawlRunNotOpenError extends Error {
    readonly _tag = 'CrawlRunNotOpen' as const;
    readonly crawlId: CrawlRunId;

    constructor(args: { readonly crawlId: CrawlRunId }) {
        super('Crawl run is not open');
        this.name = 'CrawlRunNotOpenError';
        this.crawlId = args.crawlId;
    }
}

/**
 * Tagged persistence failure for store operations that classify dependency exceptions. This is the
 * only error the generic `runOp` helper produces. Store methods that also return a specialized
 * conflict declare that conflict alongside this in their own return union, so an interface never
 * advertises a conflict its workflow cannot raise.
 */
export class PostgresOperationFailedError extends Error {
    readonly _tag = 'PostgresOperationFailed' as const;
    readonly operation: string;

    constructor(args: { readonly operation: string; readonly cause: unknown }) {
        super(`Postgres operation failed: ${args.operation}`, { cause: args.cause });
        this.name = 'PostgresOperationFailedError';
        this.operation = args.operation;
    }
}
