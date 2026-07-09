import { sql } from 'drizzle-orm';
import { pgTable, text, integer, bigint, timestamp, primaryKey, index, check } from 'drizzle-orm/pg-core';
import { validator } from './validators.ts';
import { node } from './nodes.ts';

// The single sanctioned derived-data exception. Every other current-state, agreement, or scoring
// figure is derived in SQL from irreducible facts, but raw validations are dropped by partition
// retention, so their per-validator, per-hour tally is the irreducible fact that survives the drop.
// Each column is a decomposable integer count, never a ratio, rate, or score: agreement and miss
// figures stay derivable in SQL by combining these counts with UNL membership. The BRIN on
// hour_start keeps retention deletes and time scans cheap, as it does for collector_event.
// The arr_* buckets count only status='full' validations against their matched ledger close, since
// partial validations have no arrival breakdown by design.
export const validationRollupHourly = pgTable(
    'validation_rollup_hourly',
    {
        validatorMasterKey: text('validator_master_key')
            .notNull()
            .references(() => validator.masterKey),
        hourStart: timestamp('hour_start', { withTimezone: true }).notNull(),
        signedFull: integer('signed_full').notNull(),
        signedPartial: integer('signed_partial').notNull(),
        divergent: integer('divergent').notNull(),
        ledgersObserved: integer('ledgers_observed').notNull(),
        arrLt500ms: integer('arr_lt_500ms').notNull(),
        arrLt1s: integer('arr_lt_1s').notNull(),
        arrLt2s: integer('arr_lt_2s').notNull(),
        arrLt4s: integer('arr_lt_4s').notNull(),
        arrLt8s: integer('arr_lt_8s').notNull(),
        arrLt30s: integer('arr_lt_30s').notNull(),
        arrGte30s: integer('arr_gte_30s').notNull(),
        arrUnknown: integer('arr_unknown').notNull(),
    },
    (t) => [
        primaryKey({ columns: [t.validatorMasterKey, t.hourStart] }),
        index('validation_rollup_hourly_hour_brin').using('brin', t.hourStart),
        // Every column is a decomposable tally, so a negative value can only come from a rollup
        // subtraction underflowing, which would silently corrupt every SQL agreement/miss derivation.
        check(
            'validation_rollup_hourly_counts_nonneg',
            sql`${t.signedFull} >= 0 and ${t.signedPartial} >= 0 and ${t.divergent} >= 0 and ${t.ledgersObserved} >= 0 and ${t.arrLt500ms} >= 0 and ${t.arrLt1s} >= 0 and ${t.arrLt2s} >= 0 and ${t.arrLt4s} >= 0 and ${t.arrLt8s} >= 0 and ${t.arrLt30s} >= 0 and ${t.arrGte30s} >= 0 and ${t.arrUnknown} >= 0`,
        ),
    ],
);

// Daily twin of validation_rollup_hourly with the same decomposable-count contract. Same surviving
// fact, coarser time key: the day-grained tally that outlives raw validation retention.
// The arr_* buckets count only status='full' validations against their matched ledger close, since
// partial validations have no arrival breakdown by design.
export const validationRollupDaily = pgTable(
    'validation_rollup_daily',
    {
        validatorMasterKey: text('validator_master_key')
            .notNull()
            .references(() => validator.masterKey),
        dayStart: timestamp('day_start', { withTimezone: true }).notNull(),
        signedFull: integer('signed_full').notNull(),
        signedPartial: integer('signed_partial').notNull(),
        divergent: integer('divergent').notNull(),
        ledgersObserved: integer('ledgers_observed').notNull(),
        arrLt500ms: integer('arr_lt_500ms').notNull(),
        arrLt1s: integer('arr_lt_1s').notNull(),
        arrLt2s: integer('arr_lt_2s').notNull(),
        arrLt4s: integer('arr_lt_4s').notNull(),
        arrLt8s: integer('arr_lt_8s').notNull(),
        arrLt30s: integer('arr_lt_30s').notNull(),
        arrGte30s: integer('arr_gte_30s').notNull(),
        arrUnknown: integer('arr_unknown').notNull(),
    },
    (t) => [
        primaryKey({ columns: [t.validatorMasterKey, t.dayStart] }),
        index('validation_rollup_daily_day_brin').using('brin', t.dayStart),
        // Every column is a decomposable tally, so a negative value can only come from a rollup
        // subtraction underflowing, which would silently corrupt every SQL agreement/miss derivation.
        check(
            'validation_rollup_daily_counts_nonneg',
            sql`${t.signedFull} >= 0 and ${t.signedPartial} >= 0 and ${t.divergent} >= 0 and ${t.ledgersObserved} >= 0 and ${t.arrLt500ms} >= 0 and ${t.arrLt1s} >= 0 and ${t.arrLt2s} >= 0 and ${t.arrLt4s} >= 0 and ${t.arrLt8s} >= 0 and ${t.arrLt30s} >= 0 and ${t.arrGte30s} >= 0 and ${t.arrUnknown} >= 0`,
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
            sql`${t.rttLt10ms} >= 0 and ${t.rttLt25ms} >= 0 and ${t.rttLt50ms} >= 0 and ${t.rttLt100ms} >= 0 and ${t.rttLt250ms} >= 0 and ${t.rttLt500ms} >= 0 and ${t.rttLt1s} >= 0 and ${t.rttGte1s} >= 0 and ${t.sumRttMs} >= 0 and ${t.successCount} >= 0 and ${t.timeoutCount} >= 0 and ${t.connectFailedCount} >= 0 and ${t.handshakeFailedCount} >= 0 and ${t.identityMismatchCount} >= 0`,
        ),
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
            sql`${t.rttLt10ms} >= 0 and ${t.rttLt25ms} >= 0 and ${t.rttLt50ms} >= 0 and ${t.rttLt100ms} >= 0 and ${t.rttLt250ms} >= 0 and ${t.rttLt500ms} >= 0 and ${t.rttLt1s} >= 0 and ${t.rttGte1s} >= 0 and ${t.sumRttMs} >= 0 and ${t.successCount} >= 0 and ${t.timeoutCount} >= 0 and ${t.connectFailedCount} >= 0 and ${t.handshakeFailedCount} >= 0 and ${t.identityMismatchCount} >= 0`,
        ),
    ],
);
