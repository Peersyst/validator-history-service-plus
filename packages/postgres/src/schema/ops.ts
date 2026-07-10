import type { CrawlRunResult } from '@vhs-plus/domain';
import { sql } from 'drizzle-orm';
import { pgTable, text, bigint, bigserial, integer, timestamp, index, uniqueIndex, check } from 'drizzle-orm/pg-core';

// Keep the schema loadable by drizzle-kit without requiring a CommonJS-compatible runtime export from domain.
const maxSafeIntegerSql = sql.raw(String(Number.MAX_SAFE_INTEGER));

const crawlRunResultCoverage = {
    success: true,
    timeout: true,
    error: true,
    interrupted: true,
} as const satisfies Record<CrawlRunResult, true>;
// SAFETY: the exact, non-empty object literal above is checked exhaustively against CrawlRunResult,
// so Object.keys returns only CrawlRunResult values and satisfies Drizzle's non-empty enum tuple.
const crawlRunResults = Object.keys(crawlRunResultCoverage) as [CrawlRunResult, ...CrawlRunResult[]];

// Domain-owned literals, not runtime input. raw keeps the generated CHECK constraint literal.
const crawlRunResultSqlList = sql.raw(crawlRunResults.map((result) => `'${result}'`).join(', '));

export const observerStatus = pgTable('observer_status', {
    observedAt: timestamp('observed_at', { withTimezone: true }).primaryKey(),
    connectedNodes: integer('connected_nodes'),
    ledgerStreamLastMsg: timestamp('ledger_stream_last_msg', { withTimezone: true }),
    validationsStreamLastMsg: timestamp('validations_stream_last_msg', { withTimezone: true }),
    manifestsStreamLastMsg: timestamp('manifests_stream_last_msg', { withTimezone: true }),
    version: text('version'),
});

export const crawlRun = pgTable(
    'crawl_run',
    {
        crawlId: bigserial('crawl_id', { mode: 'number' }).primaryKey(),
        startedAt: timestamp('started_at', { withTimezone: true }).notNull(),
        finishedAt: timestamp('finished_at', { withTimezone: true }), // null = running
        nodesDiscovered: integer('nodes_discovered'),
        result: text('result', { enum: crawlRunResults }),
    },
    (t) => [
        uniqueIndex('crawl_run_one_open')
            .on(sql`(1)`)
            .where(sql`${t.finishedAt} is null`),
        check('crawl_run_result_check', sql`${t.result} is null or ${t.result} in (${crawlRunResultSqlList})`),
        check('crawl_run_nodes_discovered_nonneg', sql`${t.nodesDiscovered} is null or ${t.nodesDiscovered} >= 0`),
        check(
            'crawl_run_lifecycle_check',
            sql`(${t.finishedAt} is null and ${t.result} is null) or (${t.finishedAt} is not null and ${t.result} is not null)`,
        ),
    ],
);

// Diagnostic event log. The BRIN on observed_at keeps retention deletes and time scans cheap.
export const collectorEvent = pgTable(
    'collector_event',
    {
        id: bigserial('id', { mode: 'number' }).primaryKey(),
        observedAt: timestamp('observed_at', { withTimezone: true }).notNull(),
        kind: text('kind').notNull(),
        subject: text('subject'),
        ledgerIndex: bigint('ledger_index', { mode: 'number' }),
        reason: text('reason'),
        count: integer('count'),
    },
    (t) => [
        index('collector_event_observed_brin').using('brin', t.observedAt),
        check(
            'collector_event_ledger_index_safe_positive',
            sql`${t.ledgerIndex} is null or (${t.ledgerIndex} > 0 and ${t.ledgerIndex} <= ${maxSafeIntegerSql})`,
        ),
    ],
);
