import type { CrawlRunId } from '@vhs-plus/domain';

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

/** Tagged persistence failure for store operations that classify dependency exceptions. */
export class PostgresOperationFailedError extends Error {
    readonly _tag = 'PostgresOperationFailed' as const;
    readonly operation: string;

    constructor(args: { readonly operation: string; readonly cause: unknown }) {
        super(`Postgres operation failed: ${args.operation}`, { cause: args.cause });
        this.name = 'PostgresOperationFailedError';
        this.operation = args.operation;
    }
}

/** Tagged expected failures returned by ObserverStore lifecycle methods. */
export type ObserverStoreError = CrawlRunNotOpenError | PostgresOperationFailedError;
