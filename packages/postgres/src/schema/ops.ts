import { sql } from 'drizzle-orm';
import { pgTable, text, bigint, bigserial, integer, timestamp, index, check } from 'drizzle-orm/pg-core';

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
        result: text('result', { enum: ['success', 'timeout', 'error'] }),
    },
    (t) => [
        check('crawl_run_result_check', sql`${t.result} is null or ${t.result} in ('success', 'timeout', 'error')`),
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
    (t) => [index('collector_event_observed_brin').using('brin', t.observedAt)],
);
