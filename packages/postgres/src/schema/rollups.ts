import { sql } from 'drizzle-orm';
import { pgTable, text, integer, bigint, timestamp, primaryKey, index, check } from 'drizzle-orm/pg-core';
import { validator } from './validators.ts';
import { node } from './nodes.ts';

const maxSafeIntegerSql = sql.raw(String(Number.MAX_SAFE_INTEGER));

// The single sanctioned derived-data exception. Raw validations are dropped by partition retention,
// so the per-validator opportunity classification survives as decomposable counts. Missed and
// agreement remain derived: missed = opportunity_count - signed_in_window, agreement is their ratio.
// Arrival buckets classify the lowest branch-relative latency among full validations matching any
// corroborated branch for each validator/ledger candidate.
export const validationRollupHourly = pgTable(
    'validation_rollup_hourly',
    {
        validatorMasterKey: text('validator_master_key')
            .notNull()
            .references(() => validator.masterKey),
        hourStart: timestamp('hour_start', { withTimezone: true }).notNull(),
        opportunityCount: integer('opportunity_count').notNull(),
        signedInWindow: integer('signed_in_window').notNull(),
        fullInWindowObserved: integer('full_in_window_observed').notNull(),
        lateFullOnly: integer('late_full_only').notNull(),
        partialOnly: integer('partial_only').notNull(),
        confirmedFullObserved: integer('confirmed_full_observed').notNull(),
        unconfirmedFullObserved: integer('unconfirmed_full_observed').notNull(),
        validationObserved: integer('validation_observed').notNull(),
        arrLt500ms: integer('arr_lt_500ms').notNull(),
        arrLt1s: integer('arr_lt_1s').notNull(),
        arrLt2s: integer('arr_lt_2s').notNull(),
        arrLt4s: integer('arr_lt_4s').notNull(),
        arrLt8s: integer('arr_lt_8s').notNull(),
        arrLt30s: integer('arr_lt_30s').notNull(),
        arrGte30s: integer('arr_gte_30s').notNull(),
    },
    (t) => [
        primaryKey({ columns: [t.validatorMasterKey, t.hourStart] }),
        index('validation_rollup_hourly_hour_brin').using('brin', t.hourStart),
        check(
            'validation_rollup_hourly_counts_nonneg',
            sql`
                ${t.opportunityCount} >= 0
                and ${t.signedInWindow} >= 0
                and ${t.fullInWindowObserved} >= 0
                and ${t.lateFullOnly} >= 0
                and ${t.partialOnly} >= 0
                and ${t.confirmedFullObserved} >= 0
                and ${t.unconfirmedFullObserved} >= 0
                and ${t.validationObserved} >= 0
                and ${t.arrLt500ms} >= 0
                and ${t.arrLt1s} >= 0
                and ${t.arrLt2s} >= 0
                and ${t.arrLt4s} >= 0
                and ${t.arrLt8s} >= 0
                and ${t.arrLt30s} >= 0
                and ${t.arrGte30s} >= 0
            `,
        ),
        check(
            'validation_rollup_hourly_classification_consistent',
            sql`
                ${t.signedInWindow} <= ${t.opportunityCount}
                and ${t.signedInWindow} <= ${t.fullInWindowObserved}
                and ${t.confirmedFullObserved} = ${t.fullInWindowObserved} + ${t.lateFullOnly}
                and ${t.confirmedFullObserved} + ${t.partialOnly} <= ${t.validationObserved}
                and ${t.unconfirmedFullObserved} + ${t.partialOnly} <= ${t.validationObserved}
                and ${t.validationObserved}
                    <= ${t.confirmedFullObserved} + ${t.unconfirmedFullObserved} + ${t.partialOnly}
                and ${t.arrLt500ms}
                    + ${t.arrLt1s}
                    + ${t.arrLt2s}
                    + ${t.arrLt4s}
                    + ${t.arrLt8s}
                    + ${t.arrLt30s}
                    + ${t.arrGte30s}
                    = ${t.confirmedFullObserved}
            `,
        ),
    ],
);

// Internal per-partition contributions let compaction classify one ledger range at a time without
// publishing incomplete hours. Finalization sums and removes these rows after all contributors close.
export const validationPartitionRollupHourly = pgTable(
    'validation_partition_rollup_hourly',
    {
        partitionStart: bigint('partition_start', { mode: 'number' }).notNull(),
        validatorMasterKey: text('validator_master_key')
            .notNull()
            .references(() => validator.masterKey),
        hourStart: timestamp('hour_start', { withTimezone: true }).notNull(),
        opportunityCount: integer('opportunity_count').notNull(),
        signedInWindow: integer('signed_in_window').notNull(),
        fullInWindowObserved: integer('full_in_window_observed').notNull(),
        lateFullOnly: integer('late_full_only').notNull(),
        partialOnly: integer('partial_only').notNull(),
        confirmedFullObserved: integer('confirmed_full_observed').notNull(),
        unconfirmedFullObserved: integer('unconfirmed_full_observed').notNull(),
        validationObserved: integer('validation_observed').notNull(),
        arrLt500ms: integer('arr_lt_500ms').notNull(),
        arrLt1s: integer('arr_lt_1s').notNull(),
        arrLt2s: integer('arr_lt_2s').notNull(),
        arrLt4s: integer('arr_lt_4s').notNull(),
        arrLt8s: integer('arr_lt_8s').notNull(),
        arrLt30s: integer('arr_lt_30s').notNull(),
        arrGte30s: integer('arr_gte_30s').notNull(),
    },
    (t) => [
        primaryKey({ columns: [t.partitionStart, t.validatorMasterKey, t.hourStart] }),
        check(
            'validation_partition_rollup_hourly_partition_start_safe_nonneg',
            sql`${t.partitionStart} >= 0 and ${t.partitionStart} <= ${maxSafeIntegerSql}`,
        ),
        check(
            'validation_partition_rollup_hourly_counts_nonneg',
            sql`
                ${t.opportunityCount} >= 0
                and ${t.signedInWindow} >= 0
                and ${t.fullInWindowObserved} >= 0
                and ${t.lateFullOnly} >= 0
                and ${t.partialOnly} >= 0
                and ${t.confirmedFullObserved} >= 0
                and ${t.unconfirmedFullObserved} >= 0
                and ${t.validationObserved} >= 0
                and ${t.arrLt500ms} >= 0
                and ${t.arrLt1s} >= 0
                and ${t.arrLt2s} >= 0
                and ${t.arrLt4s} >= 0
                and ${t.arrLt8s} >= 0
                and ${t.arrLt30s} >= 0
                and ${t.arrGte30s} >= 0
            `,
        ),
        check(
            'validation_partition_rollup_hourly_classification_consistent',
            sql`
                ${t.signedInWindow} <= ${t.opportunityCount}
                and ${t.signedInWindow} <= ${t.fullInWindowObserved}
                and ${t.confirmedFullObserved} = ${t.fullInWindowObserved} + ${t.lateFullOnly}
                and ${t.confirmedFullObserved} + ${t.partialOnly} <= ${t.validationObserved}
                and ${t.unconfirmedFullObserved} + ${t.partialOnly} <= ${t.validationObserved}
                and ${t.validationObserved}
                    <= ${t.confirmedFullObserved} + ${t.unconfirmedFullObserved} + ${t.partialOnly}
                and ${t.arrLt500ms}
                    + ${t.arrLt1s}
                    + ${t.arrLt2s}
                    + ${t.arrLt4s}
                    + ${t.arrLt8s}
                    + ${t.arrLt30s}
                    + ${t.arrGte30s}
                    = ${t.confirmedFullObserved}
            `,
        ),
    ],
);

// Daily twin of validation_rollup_hourly. Every column is the sum of complete hourly rows, so no ratio
// or non-decomposable statistic is materialized.
export const validationRollupDaily = pgTable(
    'validation_rollup_daily',
    {
        validatorMasterKey: text('validator_master_key')
            .notNull()
            .references(() => validator.masterKey),
        dayStart: timestamp('day_start', { withTimezone: true }).notNull(),
        opportunityCount: integer('opportunity_count').notNull(),
        signedInWindow: integer('signed_in_window').notNull(),
        fullInWindowObserved: integer('full_in_window_observed').notNull(),
        lateFullOnly: integer('late_full_only').notNull(),
        partialOnly: integer('partial_only').notNull(),
        confirmedFullObserved: integer('confirmed_full_observed').notNull(),
        unconfirmedFullObserved: integer('unconfirmed_full_observed').notNull(),
        validationObserved: integer('validation_observed').notNull(),
        arrLt500ms: integer('arr_lt_500ms').notNull(),
        arrLt1s: integer('arr_lt_1s').notNull(),
        arrLt2s: integer('arr_lt_2s').notNull(),
        arrLt4s: integer('arr_lt_4s').notNull(),
        arrLt8s: integer('arr_lt_8s').notNull(),
        arrLt30s: integer('arr_lt_30s').notNull(),
        arrGte30s: integer('arr_gte_30s').notNull(),
    },
    (t) => [
        primaryKey({ columns: [t.validatorMasterKey, t.dayStart] }),
        index('validation_rollup_daily_day_brin').using('brin', t.dayStart),
        check(
            'validation_rollup_daily_counts_nonneg',
            sql`
                ${t.opportunityCount} >= 0
                and ${t.signedInWindow} >= 0
                and ${t.fullInWindowObserved} >= 0
                and ${t.lateFullOnly} >= 0
                and ${t.partialOnly} >= 0
                and ${t.confirmedFullObserved} >= 0
                and ${t.unconfirmedFullObserved} >= 0
                and ${t.validationObserved} >= 0
                and ${t.arrLt500ms} >= 0
                and ${t.arrLt1s} >= 0
                and ${t.arrLt2s} >= 0
                and ${t.arrLt4s} >= 0
                and ${t.arrLt8s} >= 0
                and ${t.arrLt30s} >= 0
                and ${t.arrGte30s} >= 0
            `,
        ),
        check(
            'validation_rollup_daily_classification_consistent',
            sql`
                ${t.signedInWindow} <= ${t.opportunityCount}
                and ${t.signedInWindow} <= ${t.fullInWindowObserved}
                and ${t.confirmedFullObserved} = ${t.fullInWindowObserved} + ${t.lateFullOnly}
                and ${t.confirmedFullObserved} + ${t.partialOnly} <= ${t.validationObserved}
                and ${t.unconfirmedFullObserved} + ${t.partialOnly} <= ${t.validationObserved}
                and ${t.validationObserved}
                    <= ${t.confirmedFullObserved} + ${t.unconfirmedFullObserved} + ${t.partialOnly}
                and ${t.arrLt500ms}
                    + ${t.arrLt1s}
                    + ${t.arrLt2s}
                    + ${t.arrLt4s}
                    + ${t.arrLt8s}
                    + ${t.arrLt30s}
                    + ${t.arrGte30s}
                    = ${t.confirmedFullObserved}
            `,
        ),
    ],
);

// Per-node, per-hour probe tally: the decomposable counts that survive raw node_probe partition drop.
// Every column is an integer count or a summable rtt total, never an average/ratio/percentile/score:
// avg = sum_rtt_ms / success_count, p50/p95 derived in SQL, agreement never applies. The rtt_* buckets
// count status='success' probes only (failures have no rtt). Daily = column-wise sum of hourly.
export const nodeProbeRollupHourly = pgTable(
    'node_probe_rollup_hourly',
    {
        nodePublicKey: text('node_public_key')
            .notNull()
            .references(() => node.publicKey),
        hourStart: timestamp('hour_start', { withTimezone: true }).notNull(),
        rttLt10ms: integer('rtt_lt_10ms').notNull(),
        rttLt25ms: integer('rtt_lt_25ms').notNull(),
        rttLt50ms: integer('rtt_lt_50ms').notNull(),
        rttLt100ms: integer('rtt_lt_100ms').notNull(),
        rttLt250ms: integer('rtt_lt_250ms').notNull(),
        rttLt500ms: integer('rtt_lt_500ms').notNull(),
        rttLt1s: integer('rtt_lt_1s').notNull(),
        rttGte1s: integer('rtt_gte_1s').notNull(),
        sumRttMs: bigint('sum_rtt_ms', { mode: 'number' }).notNull(),
        successCount: integer('success_count').notNull(),
        timeoutCount: integer('timeout_count').notNull(),
        connectFailedCount: integer('connect_failed_count').notNull(),
        handshakeFailedCount: integer('handshake_failed_count').notNull(),
        identityMismatchCount: integer('identity_mismatch_count').notNull(),
    },
    (t) => [
        primaryKey({ columns: [t.nodePublicKey, t.hourStart] }),
        index('node_probe_rollup_hourly_hour_brin').using('brin', t.hourStart),
        check(
            'node_probe_rollup_hourly_counts_nonneg',
            sql`
                ${t.rttLt10ms} >= 0
                and ${t.rttLt25ms} >= 0
                and ${t.rttLt50ms} >= 0
                and ${t.rttLt100ms} >= 0
                and ${t.rttLt250ms} >= 0
                and ${t.rttLt500ms} >= 0
                and ${t.rttLt1s} >= 0
                and ${t.rttGte1s} >= 0
                and ${t.sumRttMs} >= 0
                and ${t.successCount} >= 0
                and ${t.timeoutCount} >= 0
                and ${t.connectFailedCount} >= 0
                and ${t.handshakeFailedCount} >= 0
                and ${t.identityMismatchCount} >= 0
            `,
        ),
        check(
            'node_probe_rollup_hourly_buckets_match_successes',
            sql`
                ${t.rttLt10ms}
                + ${t.rttLt25ms}
                + ${t.rttLt50ms}
                + ${t.rttLt100ms}
                + ${t.rttLt250ms}
                + ${t.rttLt500ms}
                + ${t.rttLt1s}
                + ${t.rttGte1s}
                = ${t.successCount}
            `,
        ),
        check('node_probe_rollup_hourly_zero_success_rtt_sum', sql`${t.successCount} <> 0 or ${t.sumRttMs} = 0`),
    ],
);

// Daily twin of node_probe_rollup_hourly with the same decomposable-count contract. Coarser time key:
// the day-grained probe tally that outlives raw node_probe retention.
export const nodeProbeRollupDaily = pgTable(
    'node_probe_rollup_daily',
    {
        nodePublicKey: text('node_public_key')
            .notNull()
            .references(() => node.publicKey),
        dayStart: timestamp('day_start', { withTimezone: true }).notNull(),
        rttLt10ms: integer('rtt_lt_10ms').notNull(),
        rttLt25ms: integer('rtt_lt_25ms').notNull(),
        rttLt50ms: integer('rtt_lt_50ms').notNull(),
        rttLt100ms: integer('rtt_lt_100ms').notNull(),
        rttLt250ms: integer('rtt_lt_250ms').notNull(),
        rttLt500ms: integer('rtt_lt_500ms').notNull(),
        rttLt1s: integer('rtt_lt_1s').notNull(),
        rttGte1s: integer('rtt_gte_1s').notNull(),
        sumRttMs: bigint('sum_rtt_ms', { mode: 'number' }).notNull(),
        successCount: integer('success_count').notNull(),
        timeoutCount: integer('timeout_count').notNull(),
        connectFailedCount: integer('connect_failed_count').notNull(),
        handshakeFailedCount: integer('handshake_failed_count').notNull(),
        identityMismatchCount: integer('identity_mismatch_count').notNull(),
    },
    (t) => [
        primaryKey({ columns: [t.nodePublicKey, t.dayStart] }),
        index('node_probe_rollup_daily_day_brin').using('brin', t.dayStart),
        check(
            'node_probe_rollup_daily_counts_nonneg',
            sql`
                ${t.rttLt10ms} >= 0
                and ${t.rttLt25ms} >= 0
                and ${t.rttLt50ms} >= 0
                and ${t.rttLt100ms} >= 0
                and ${t.rttLt250ms} >= 0
                and ${t.rttLt500ms} >= 0
                and ${t.rttLt1s} >= 0
                and ${t.rttGte1s} >= 0
                and ${t.sumRttMs} >= 0
                and ${t.successCount} >= 0
                and ${t.timeoutCount} >= 0
                and ${t.connectFailedCount} >= 0
                and ${t.handshakeFailedCount} >= 0
                and ${t.identityMismatchCount} >= 0
            `,
        ),
        check(
            'node_probe_rollup_daily_buckets_match_successes',
            sql`
                ${t.rttLt10ms}
                + ${t.rttLt25ms}
                + ${t.rttLt50ms}
                + ${t.rttLt100ms}
                + ${t.rttLt250ms}
                + ${t.rttLt500ms}
                + ${t.rttLt1s}
                + ${t.rttGte1s}
                = ${t.successCount}
            `,
        ),
        check('node_probe_rollup_daily_zero_success_rtt_sum', sql`${t.successCount} <> 0 or ${t.sumRttMs} = 0`),
    ],
);
