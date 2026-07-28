import { and, eq, inArray, lt, ne, notExists, sql, type SQL } from 'drizzle-orm';
import { alias, type PgColumn, type PgTable } from 'drizzle-orm/pg-core';
import type { Db } from '../db.ts';
import {
    collectorEvent,
    crawlRun,
    ledgerBranch,
    nodeConnectionSession,
    nodePeerListing,
    nodeProbeRollupDaily,
    nodeProbeRollupHourly,
    nodeState,
    observerStatus,
    streamNetworkMismatch,
    validationRollupDaily,
    validationRollupHourly,
} from '../schema/index.ts';
import { loadOrInitializeValidationRawFloor } from './validation-retention.ts';

// Time-based row retention. One declarative list of tables, one bounded delete pass. This is the only
// place that trims rows by age. Whole-partition eviction for the raw sample tables (validation,
// node_probe) lives in the compaction worker and never touches this list.

// Row and operation types
//
/** One ordinary time-based rule: delete rows of `table` whose `column` is older than `retentionDays`. */
export interface TableRetentionPolicy {
    readonly kind: 'table';
    /** Table name, used verbatim as the outcome/log key so adding a table needs no logging change. */
    readonly label: string;
    readonly table: PgTable;
    /**
     * The timestamptz column the cutoff compares against. A NULL value never satisfies `< cutoff`, so a
     * still-open row (crawl_run.finished_at / node_connection_session.closed_at IS NULL) is retained
     * without needing an extra predicate.
     */
    readonly column: PgColumn;
    /** Days of history to keep. 0 keeps the table forever: the rule is skipped, never a "now() - 0" wipe. */
    readonly retentionDays: number;
}

/** Branch-aware ledger retention, which preserves every index with independently corroborated conflicts. */
export interface LedgerBranchRetentionPolicy {
    readonly kind: 'ledger_branch';
    readonly label: 'ledger_branch';
    readonly retentionDays: number;
}

/** One retention rule owned by this repository. */
export type RetentionPolicy = TableRetentionPolicy | LedgerBranchRetentionPolicy;

/** Per-table result of one prune pass, shaped for a single structured log line. */
export interface RetentionOutcome {
    readonly label: string;
    readonly deleted: number;
    readonly keptForever: boolean;
}

/**
 * The retention windows in days. `retention` is the single flat window (RETENTION_DAYS) shared by the ops
 * and unbounded operational tables. Peer-listing intervals and rollups keep independent windows so tuning
 * operational history cannot silently change their product history.
 */
export interface RetentionDays {
    readonly retention: number;
    readonly nodePeerListing: number;
    readonly hourly: number;
    readonly daily: number;
}

/**
 * Bound each DELETE so the first sweep on a table that grew unbounded before retention shipped
 * (ledger_branch and node_connection_session may hold months of rows) takes a short lock and a bounded
 * WAL burst instead of one large transaction. A table with fewer eligible rows drains in one batch.
 */
const DELETE_BATCH = 10_000;

// Write workflows and state transitions
//
/**
 * The single declarative list of time-pruned tables. Add a line to prune a table, delete a line to stop,
 * change a `days.*` value to retune the window. The partition-managed raw tables (validation, node_probe)
 * are absent on purpose: they shed whole partitions in the compaction worker, never row-by-row here.
 */
export function retentionPolicies(days: RetentionDays): readonly RetentionPolicy[] {
    return [
        // Operational logs: high write rate, and no value once past the window. RETENTION_DAYS (90d default).
        {
            kind: 'table',
            label: 'collector_event',
            table: collectorEvent,
            column: collectorEvent.observedAt,
            retentionDays: days.retention,
        },
        {
            kind: 'table',
            label: 'stream_network_mismatch',
            table: streamNetworkMismatch,
            column: streamNetworkMismatch.recentUntil,
            retentionDays: days.retention,
        },
        {
            kind: 'table',
            label: 'observer_status',
            table: observerStatus,
            column: observerStatus.observedAt,
            retentionDays: days.retention,
        },
        // crawl_run.finished_at and node_connection_session.closed_at are NULL while the row is open, and a
        // NULL never satisfies `< cutoff`, so the running crawl and every live session are retained with no
        // extra guard. Only closed rows past the window are eligible.
        {
            kind: 'table',
            label: 'crawl_run',
            table: crawlRun,
            column: crawlRun.finishedAt,
            retentionDays: days.retention,
        },
        {
            kind: 'table',
            label: 'node_connection_session',
            table: nodeConnectionSession,
            column: nodeConnectionSession.closedAt,
            retentionDays: days.retention,
        },
        // node_state is a changelog, but server_state flips every crawl on an unstable node, so a flapping
        // network can push it past 100k rows/month while old per-crawl state has no long-term value. The
        // other changelogs (validator_status, amendment_vote, node_version, node_geo, ...) grow slowly on
        // real changes and stay meaningful, so they are deliberately kept forever and are absent from this list.
        {
            kind: 'table',
            label: 'node_state',
            table: nodeState,
            column: nodeState.changedAt,
            retentionDays: days.retention,
        },
        // node_coverage is current-only state (one row per node) and node_prune_event / node_endpoint_change
        // are rare forever histories, so none of them enter this list. Only closed peer-listing intervals do.
        // Open topology intervals have no superseded_at and therefore remain current regardless of age.
        {
            kind: 'table',
            label: 'node_peer_listing',
            table: nodePeerListing,
            column: nodePeerListing.supersededAt,
            retentionDays: days.nodePeerListing,
        },
        // Rollups. Hourly is the fine-grained recent view. Daily is the long-range trend store: only ~10-14k
        // rows/month total (bounded by validator and node count), so days.daily of 0 keeps it forever for a
        // trivial cost. Raise ROLLUP_DAILY_RETENTION_DAYS, or edit these two lines, to put a cap on it.
        {
            kind: 'table',
            label: 'validation_rollup_hourly',
            table: validationRollupHourly,
            column: validationRollupHourly.hourStart,
            retentionDays: days.hourly,
        },
        {
            kind: 'table',
            label: 'node_probe_rollup_hourly',
            table: nodeProbeRollupHourly,
            column: nodeProbeRollupHourly.hourStart,
            retentionDays: days.hourly,
        },
        {
            kind: 'table',
            label: 'validation_rollup_daily',
            table: validationRollupDaily,
            column: validationRollupDaily.dayStart,
            retentionDays: days.daily,
        },
        {
            kind: 'table',
            label: 'node_probe_rollup_daily',
            table: nodeProbeRollupDaily,
            column: nodeProbeRollupDaily.dayStart,
            retentionDays: days.daily,
        },
        // Branch retention takes the strongest table lock. Run it last so transient compaction contention
        // cannot prevent independent time-retention policies, especially closed topology intervals.
        { kind: 'ledger_branch', label: 'ledger_branch', retentionDays: days.retention },
    ];
}

/**
 * Run every policy as a bounded, batched DELETE against the DB clock. Each policy is independent and each
 * batch is its own statement, so a crash mid-pass just leaves the rest for the next daily tick. Every
 * delete is idempotent (already-gone rows are simply not re-selected). `batchSize` is injectable so tests
 * can exercise the multi-batch loop without inserting ten thousand rows.
 */
export async function pruneExpired(
    db: Db,
    policies: readonly RetentionPolicy[],
    batchSize: number = DELETE_BATCH,
): Promise<RetentionOutcome[]> {
    const outcomes: RetentionOutcome[] = [];
    for (const policy of policies) {
        if (policy.retentionDays <= 0) {
            outcomes.push({ label: policy.label, deleted: 0, keptForever: true });
            continue;
        }
        outcomes.push({
            label: policy.label,
            deleted:
                policy.kind === 'ledger_branch'
                    ? await deleteOrdinaryLedgerBranchesInBatches(db, policy.retentionDays, batchSize)
                    : await deleteInBatches(db, policy, batchSize),
            keptForever: false,
        });
    }
    return outcomes;
}

// Private DB helpers
//
/**
 * Delete eligible rows in batches until a batch comes back short, which means the table drained. The
 * ctid subquery is the standard way to cap a Postgres DELETE, which has no LIMIT of its own. The cutoff
 * is re-evaluated per statement against now(), so a long first sweep stays correct as the clock advances.
 */
async function deleteInBatches(db: Db, policy: TableRetentionPolicy, batchSize: number): Promise<number> {
    const eligible = lt(policy.column, retentionCutoff(policy.retentionDays));
    let total = 0;
    for (;;) {
        const res = await db
            .delete(policy.table)
            .where(sql`ctid in (select ctid from ${policy.table} where ${eligible} limit ${batchSize})`);
        const deleted = res.rowCount ?? 0;
        total += deleted;
        if (deleted < batchSize) return total;
    }
}

/**
 * Delete aged singleton ledger indexes only after raw validation retention has moved beyond them. Each
 * bounded batch locks the physical branch table in SHARE ROW EXCLUSIVE mode, which waits for prior branch
 * inserts, blocks new ones until the singleton count and DELETE commit, and serializes retention writers.
 * A second branch that started first is therefore visible before an ordinary singleton can be pruned.
 */
async function deleteOrdinaryLedgerBranchesInBatches(
    db: Db,
    retentionDays: number,
    batchSize: number,
): Promise<number> {
    const branch = alias(ledgerBranch, 'branch');
    const conflict = alias(ledgerBranch, 'conflict');
    let total = 0;
    for (;;) {
        const deleted = await db.transaction(async (tx) => {
            await tx.execute(sql`lock table ${ledgerBranch} in share row exclusive mode`);
            const rawFloorLedgerIndex = await loadOrInitializeValidationRawFloor(tx);
            if (rawFloorLedgerIndex === 0) {
                return 0;
            }
            const conflictingBranch = tx
                .select({ value: sql`1` })
                .from(conflict)
                .where(and(eq(conflict.ledgerIndex, branch.ledgerIndex), ne(conflict.ledgerHash, branch.ledgerHash)));
            const candidates = tx
                .select({ ctid: sql<string>`${branch}.ctid`.as('ctid') })
                .from(branch)
                .where(
                    and(
                        lt(branch.closeTime, retentionCutoff(retentionDays)),
                        lt(branch.ledgerIndex, rawFloorLedgerIndex),
                        notExists(conflictingBranch),
                    ),
                )
                .orderBy(branch.ledgerIndex)
                .limit(batchSize);
            const result = await tx.delete(ledgerBranch).where(inArray(sql<string>`${ledgerBranch}.ctid`, candidates));
            return result.rowCount ?? 0;
        });
        total += deleted;
        if (deleted < batchSize) {
            return total;
        }
    }
}

// Retention boundary evaluated against the DB clock (now()), not the app clock, so pruning stays correct
// regardless of app/DB skew. The days count is the only bound value. The rest is a fixed fragment.
function retentionCutoff(days: number): SQL {
    return sql`now() - make_interval(days => ${days})`;
}
