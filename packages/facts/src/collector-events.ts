import type { CrawlIncompleteReason, LedgerIndex, NodePublicKey } from '@vhs-plus/domain';
import type { FactForTable, FactTable } from './envelope.ts';

/** Diagnostic event a collector (or the writer itself) records so ingestion health is queryable. */
export interface CollectorEvent {
    readonly observedAt: Date;
    readonly kind: string;
    readonly subject?: string | null;
    readonly ledgerIndex?: LedgerIndex | null;
    readonly reason?: string | null;
    readonly count?: number | null;
}

/** Diagnostic events the writer itself emits. `kind` stays an open set at the DB. */
export const WriterEvent = {
    kind: 'writer_backpressure',
    reason: 'buffer_over_capacity',
} as const;

/** Diagnostic the writer emits when one table's flush has failed enough consecutive times to be stalled. */
export const WriterFlushStalledEvent = {
    kind: 'writer_flush_stalled',
} as const;

/**
 * Stable collector-event reasons owned by the observer and persistence layers: store conflicts,
 * off-cadence flag signals, unresolved signing keys, and similar observer-internal outcomes.
 * Reason vocabularies produced by xrpl wire parsing are not owned here. They live in that layer's
 * closed, compiler-checked unions (ValidatorListParseReason, ManifestDecodeReason) and flow through
 * the open `reason` field unchanged, so a rename there cannot silently diverge from a facts mirror.
 */
export const IdentityIngestionEventReason = {
    manifestMasterMismatch: 'manifest_master_mismatch',
    unlSequenceConflict: 'unl_sequence_conflict',
    unlExpiredWhenFetched: 'unl_expired_when_fetched',
    invalidAmendmentId: 'invalid_amendment_id',
    invalidServerVersion: 'invalid_server_version',
    offCadenceFlagSignal: 'off_cadence_flag_signal',
    unresolvedSigningKey: 'unresolved_signing_key',
    signingKeyMasterMismatch: 'signing_key_master_mismatch',
    manifestConflict: 'manifest_conflict',
    validatorStatusConflict: 'validator_status_conflict',
    amendmentVoteConflict: 'amendment_vote_conflict',
    unlStoreFailed: 'unl_store_failed',
} as const;

/**
 * Build the diagnostic fact the writer emits after dropping sample facts under backpressure. It
 * stays `sample`-shaped because it is best-effort telemetry, not product history, so it remains
 * eligible for the same memory fuse it reports on. `reason` stays groupable, while `count` carries
 * the dropped fact total for SQL aggregation.
 */
export function makeBackpressureEvent(args: { observedAt: Date; dropped: number }): FactForTable<'collector_event'> {
    return {
        table: 'collector_event',
        payload: {
            observedAt: args.observedAt,
            kind: WriterEvent.kind,
            subject: 'sample',
            reason: WriterEvent.reason,
            count: args.dropped,
        },
    };
}

/**
 * Build the diagnostic fact the writer emits when a table's flush has failed enough consecutive times
 * to be operationally stalled. Emitted once per streak escalation, not per failed flush. `subject` carries
 * the affected table and `count` carries the consecutive-failure streak for SQL aggregation. It stays
 * `sample`-shaped like the other writer diagnostics: best-effort telemetry, not product history.
 */
export function makeWriterFlushStalledEvent(args: {
    observedAt: Date;
    table: FactTable;
    consecutiveFailures: number;
}): FactForTable<'collector_event'> {
    return {
        table: 'collector_event',
        payload: {
            observedAt: args.observedAt,
            kind: WriterFlushStalledEvent.kind,
            subject: args.table,
            count: args.consecutiveFailures,
        },
    };
}

/**
 * Build the diagnostic payload emitted when identity ingestion rejects or quarantines evidence.
 * `reason` is an open string on purpose, like `kind`: each reason vocabulary is owned by its
 * producing layer (the xrpl closed unions for wire-parse failures, this package's
 * `IdentityIngestionEventReason` for observer and persistence outcomes), and the DB column is an
 * open set. The producer's string is forwarded verbatim so a rename there stays compiler-checked
 * at its source instead of drifting from a second registry here.
 */
export function identityIngestionRejection(args: {
    readonly observedAt: Date;
    readonly subject: string;
    readonly reason: string;
}): CollectorEvent {
    return {
        observedAt: args.observedAt,
        kind: 'identity_ingestion_rejected',
        subject: args.subject,
        reason: args.reason,
    };
}

/** Build the diagnostic fact emitted when identity ingestion rejects or quarantines evidence. */
export function makeIdentityIngestionRejectedEvent(args: {
    readonly observedAt: Date;
    readonly subject: string;
    readonly reason: string;
}): FactForTable<'collector_event'> {
    return {
        table: 'collector_event',
        payload: identityIngestionRejection(args),
    };
}

/** Build the diagnostic fact emitted when a completed crawl did not reach a success result. */
export function makeCrawlIncompleteEvent(args: {
    readonly observedAt: Date;
    readonly reason: CrawlIncompleteReason;
    readonly failedFetches: number;
}): FactForTable<'collector_event'> {
    return {
        table: 'collector_event',
        payload: {
            observedAt: args.observedAt,
            kind: 'crawl_incomplete',
            subject: 'crawl',
            reason: args.reason,
            count: args.failedFetches,
        },
    };
}

/**
 * Build the aggregate diagnostic fact for one completed failed connection attempt to one node.
 * One event per attempt, not per failed URL. `count` carries the attempted URL total.
 */
export function makeStreamConnectFailedEvent(args: {
    readonly observedAt: Date;
    readonly nodePublicKey: NodePublicKey;
    readonly reason: string;
    readonly attemptedUrls: number;
}): FactForTable<'collector_event'> {
    return streamEvent('stream_connect_failed', args.observedAt, {
        subject: args.nodePublicKey,
        reason: args.reason,
        count: args.attemptedUrls,
    });
}

/** Build the aggregate diagnostic fact for one attempt whose socket opened but whose subscribe failed. */
export function makeStreamSubscribeFailedEvent(args: {
    readonly observedAt: Date;
    readonly nodePublicKey: NodePublicKey;
    readonly reason: string;
    readonly attemptedUrls: number;
}): FactForTable<'collector_event'> {
    return streamEvent('stream_subscribe_failed', args.observedAt, {
        subject: args.nodePublicKey,
        reason: args.reason,
        count: args.attemptedUrls,
    });
}

/** Build the diagnostic fact for a subscribed session that closed or errored. Close codes stay diagnostics. */
export function makeStreamDisconnectedEvent(args: {
    readonly observedAt: Date;
    readonly nodePublicKey: NodePublicKey;
    readonly reason: string;
}): FactForTable<'collector_event'> {
    return streamEvent('stream_disconnected', args.observedAt, {
        subject: args.nodePublicKey,
        reason: args.reason,
    });
}

/** Build the diagnostic fact for a reconnect scheduled after a subscribed session dropped. */
export function makeStreamReconnectScheduledEvent(args: {
    readonly observedAt: Date;
    readonly nodePublicKey: NodePublicKey;
    readonly retryCount: number;
}): FactForTable<'collector_event'> {
    return streamEvent('stream_reconnect_scheduled', args.observedAt, {
        subject: args.nodePublicKey,
        count: args.retryCount,
    });
}

/** Build the diagnostic fact for a node whose subscribed session became active. */
export function makeStreamSubscribedEvent(args: {
    readonly observedAt: Date;
    readonly nodePublicKey: NodePublicKey;
}): FactForTable<'collector_event'> {
    return streamEvent('stream_subscribed', args.observedAt, { subject: args.nodePublicKey });
}

/** Build the diagnostic fact for a stale open session row superseded by the node's next successful open. */
export function makeStreamSessionSupersededEvent(args: {
    readonly observedAt: Date;
    readonly nodePublicKey: NodePublicKey;
}): FactForTable<'collector_event'> {
    return streamEvent('stream_session_superseded', args.observedAt, {
        subject: args.nodePublicKey,
        reason: 'superseded',
    });
}

/** Build the diagnostic fact for a stream message the parser or fact converter rejected. */
export function makeStreamMessageRejectedEvent(args: {
    readonly observedAt: Date;
    readonly streamType: string | null;
    readonly reason: string;
}): FactForTable<'collector_event'> {
    return streamEvent('stream_message_rejected', args.observedAt, {
        subject: args.streamType ?? 'unknown',
        reason: args.reason,
    });
}

/**
 * Build the diagnostic fact for a `ledgerClosed` whose index failed to parse at the supervisor
 * boundary (fractional, negative, or unsafe). Its own `kind` keeps it a distinct series: unlike
 * `makeStreamMessageRejectedEvent`, whose `subject` is a stream type, this event's `subject` is the
 * reporting node public key, so sharing a kind would mix node keys and stream types under a
 * group-by (kind, reason). `ledgerIndex` is null because the index itself was the reason it was rejected.
 */
export function makeStreamLedgerRejectedEvent(args: {
    readonly observedAt: Date;
    readonly nodePublicKey: NodePublicKey;
    readonly reason: string;
    readonly ledgerIndex: LedgerIndex | null;
}): FactForTable<'collector_event'> {
    return {
        table: 'collector_event',
        payload: {
            observedAt: args.observedAt,
            kind: 'stream_ledger_rejected',
            subject: args.nodePublicKey,
            reason: args.reason,
            ledgerIndex: args.ledgerIndex,
        },
    };
}

/**
 * Build the diagnostic fact for a validation the supervisor dropped at the hot-window ingestion guard,
 * before it could reach the ledger-range-partitioned table. `subject` carries the reporting node so the
 * source is attributable, `reason` is the stable drop cause owned by the quorum's admission gate (see
 * ledger-quorum in the observer, per this file's rule that reason vocabularies stay with their producer),
 * and `ledgerIndex` records the out-of-window index. `count` stays 1 (one dropped fact) so a burst of drops
 * groups by kind and reason under SQL aggregation, exactly like the other counted stream diagnostics.
 */
export function makeStreamValidationRejectedEvent(args: {
    readonly observedAt: Date;
    readonly nodePublicKey: NodePublicKey;
    readonly reason: string;
    readonly ledgerIndex: LedgerIndex | null;
}): FactForTable<'collector_event'> {
    return {
        table: 'collector_event',
        payload: {
            observedAt: args.observedAt,
            kind: 'stream_validation_rejected',
            subject: args.nodePublicKey,
            reason: args.reason,
            ledgerIndex: args.ledgerIndex,
            count: 1,
        },
    };
}

function streamEvent(
    kind: string,
    observedAt: Date,
    fields: Pick<CollectorEvent, 'subject' | 'reason' | 'count'>,
): FactForTable<'collector_event'> {
    return {
        table: 'collector_event',
        payload: { observedAt, kind, ...fields },
    };
}
