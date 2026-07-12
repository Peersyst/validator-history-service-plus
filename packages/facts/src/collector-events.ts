import {
    ledgerHashToString,
    ledgerIndexToNumber,
    type CrawlIncompleteReason,
    type LedgerHash,
    type LedgerIndex,
    type NodePublicKey,
} from '@vhs-plus/domain';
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

/**
 * Stable collector-event reasons owned by the observer and persistence layers: store conflicts,
 * off-cadence flag signals, and similar observer-internal outcomes.
 * Reason vocabularies produced by xrpl wire parsing are not owned here. They live in that layer's
 * closed, compiler-checked unions (ValidatorListParseReason, ManifestDecodeReason) and flow through
 * the open `reason` field unchanged, so a rename there cannot silently diverge from a facts mirror.
 */
export const IdentityIngestionEventReason = {
    manifestMasterMismatch: 'manifest_master_mismatch',
    manifestClaimMismatch: 'manifest_claim_mismatch',
    unlSequenceConflict: 'unl_sequence_conflict',
    negativeUnlConflict: 'negative_unl_conflict',
    unlExpiredWhenFetched: 'unl_expired_when_fetched',
    invalidAmendmentId: 'invalid_amendment_id',
    invalidServerVersion: 'invalid_server_version',
    offCadenceFlagSignal: 'off_cadence_flag_signal',
    signingKeyMasterMismatch: 'signing_key_master_mismatch',
    manifestConflict: 'manifest_conflict',
    validatorStatusConflict: 'validator_status_conflict',
    amendmentVoteConflict: 'amendment_vote_conflict',
    unlStoreFailed: 'unl_store_failed',
} as const;

export const NegativeUnlReadRejectedReason = {
    fetchFailed: 'fetch_failed',
    staleRead: 'stale_read',
    responseInvalid: 'response_invalid',
    storeFailed: 'store_failed',
} as const;
export type NegativeUnlReadRejectedReason =
    (typeof NegativeUnlReadRejectedReason)[keyof typeof NegativeUnlReadRejectedReason];

export const AmendmentRefreshRejectedReason = {
    fetchFailed: 'fetch_failed',
    responseInvalid: 'response_invalid',
    storeFailed: 'store_failed',
} as const;
export type AmendmentRefreshRejectedReason =
    (typeof AmendmentRefreshRejectedReason)[keyof typeof AmendmentRefreshRejectedReason];

/**
 * Stable reasons the geo-refresh worker reports: a lookup error (`lookup_failed`, geo may be down for
 * every node), a store write failure (`store_failed`), or a target-load failure (`load_failed`).
 */
export const GeoRefreshRejectedReason = {
    lookupFailed: 'lookup_failed',
    storeFailed: 'store_failed',
    loadFailed: 'load_failed',
} as const;
export type GeoRefreshRejectedReason = (typeof GeoRefreshRejectedReason)[keyof typeof GeoRefreshRejectedReason];

/**
 * Stable reasons the probe path reports as diagnostics rather than latency/identity result rows: a peer
 * that is up but full (`peer_full`, 503), an active-connection protocol or socket error
 * (`protocol_error`), a target-load failure (`load_failed`), or an observation dropped by the
 * raw-retention admission guard (`stale_observation`).
 */
export const ProbeRejectedReason = {
    peerFull: 'peer_full',
    protocolError: 'protocol_error',
    loadFailed: 'load_failed',
    staleObservation: 'stale_observation',
} as const;
export type ProbeRejectedReason = (typeof ProbeRejectedReason)[keyof typeof ProbeRejectedReason];

/** Stable persistence rejection when a validation batch arrives below the committed raw floor. */
export const ValidationRejectedReason = {
    belowRawFloor: 'below_raw_floor',
} as const;
export type ValidationRejectedReason = (typeof ValidationRejectedReason)[keyof typeof ValidationRejectedReason];

/** Stable reason recorded when exact-hash enrichment observes a second, different parent for one branch. */
export const LedgerParentConflictReason = {
    differentParentHash: 'different_parent_hash',
} as const;
export type LedgerParentConflictReason =
    (typeof LedgerParentConflictReason)[keyof typeof LedgerParentConflictReason];

/**
 * Build the conflict event persisted when exact-hash `ledger` enrichment reports a non-null parent that
 * differs from the parent already stored for one `(ledger_index, ledger_hash)` branch. The first stored
 * parent is preserved, never overwritten, so this event is the only record of the divergence.
 * `subject` is `<ledger_index>#<ledger_hash>`, keeping the branch identity queryable without merging it
 * into node or validator subject vocabularies.
 */
export function ledgerParentConflict(args: {
    readonly observedAt: Date;
    readonly ledgerIndex: LedgerIndex;
    readonly ledgerHash: LedgerHash;
}): CollectorEvent {
    return {
        observedAt: args.observedAt,
        kind: 'ledger_parent_conflict',
        subject: `${ledgerIndexToNumber(args.ledgerIndex)}#${ledgerHashToString(args.ledgerHash)}`,
        ledgerIndex: args.ledgerIndex,
        reason: LedgerParentConflictReason.differentParentHash,
    };
}

/**
 * Build the aggregate diagnostic payload for one validation batch rejected by the raw-retention fence.
 * `ledgerIndex` is the highest rejected index, the closest stale ledger to the committed floor.
 */
export function validationRetentionRejection(args: {
    readonly observedAt: Date;
    readonly ledgerIndex: LedgerIndex;
    readonly count: number;
}): CollectorEvent {
    return {
        observedAt: args.observedAt,
        kind: 'validation_rejected',
        ledgerIndex: args.ledgerIndex,
        reason: ValidationRejectedReason.belowRawFloor,
        count: args.count,
    };
}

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
            kind: 'writer_backpressure',
            subject: 'sample',
            reason: 'buffer_over_capacity',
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
            kind: 'writer_flush_stalled',
            subject: args.table,
            count: args.consecutiveFailures,
        },
    };
}

/** Build the sample diagnostic fact for one successfully processed UNL publisher response. */
export function makeUnlRefreshSucceededEvent(args: {
    readonly observedAt: Date;
    readonly subject: string;
    readonly count: number;
}): FactForTable<'collector_event'> {
    return {
        table: 'collector_event',
        payload: {
            observedAt: args.observedAt,
            kind: 'unl_refresh_succeeded',
            subject: args.subject,
            ledgerIndex: null,
            reason: null,
            count: args.count,
        },
    };
}

/** Build the sample diagnostic fact for one successfully processed NegativeUNL response. */
export function makeNegativeUnlRefreshSucceededEvent(args: {
    readonly observedAt: Date;
    readonly subject: string;
    readonly ledgerIndex: LedgerIndex;
    readonly count: number;
}): FactForTable<'collector_event'> {
    return {
        table: 'collector_event',
        payload: {
            observedAt: args.observedAt,
            kind: 'negative_unl_refresh_succeeded',
            subject: args.subject,
            ledgerIndex: args.ledgerIndex,
            reason: null,
            count: args.count,
        },
    };
}

/** Build the sample diagnostic fact for one successfully processed amendment feature response. */
export function makeAmendmentRefreshSucceededEvent(args: {
    readonly observedAt: Date;
    readonly subject: string;
    readonly count: number;
}): FactForTable<'collector_event'> {
    return {
        table: 'collector_event',
        payload: {
            observedAt: args.observedAt,
            kind: 'amendment_refresh_succeeded',
            subject: args.subject,
            ledgerIndex: null,
            reason: null,
            count: args.count,
        },
    };
}

/**
 * Build the diagnostic fact for a NegativeUNL refresh read that failed before usable evidence reached
 * identity ingestion. Its own `kind` keeps URL-attributed read failures separate from
 * `identity_ingestion_rejected`: `subject` is the attributable URL, or null when the whole pool failed
 * without attribution. NegativeUNL evidence-conflict events stay under the existing
 * `identity_ingestion_rejected` kind because their subjects are validator master keys, and URL subjects
 * must not mix with master-key subjects under a group-by (kind, reason).
 */
export function makeNegativeUnlReadRejectedEvent(args: {
    readonly observedAt: Date;
    readonly subject: string | null;
    readonly reason: NegativeUnlReadRejectedReason;
    readonly ledgerIndex?: LedgerIndex | null;
    readonly count?: number | null;
}): FactForTable<'collector_event'> {
    return {
        table: 'collector_event',
        payload: {
            observedAt: args.observedAt,
            kind: 'negative_unl_read_rejected',
            subject: args.subject,
            reason: args.reason,
            ledgerIndex: args.ledgerIndex ?? null,
            count: args.count ?? null,
        },
    };
}

/**
 * Build the diagnostic fact for an amendment feature refresh that failed before accepted state reached
 * storage. Its own `kind` keeps URL-attributed refresh failures separate from identity ingestion rejects,
 * so group-by (kind, reason) stays scoped to one subject vocabulary.
 */
export function makeAmendmentRefreshRejectedEvent(args: {
    readonly observedAt: Date;
    readonly subject: string | null;
    readonly reason: AmendmentRefreshRejectedReason;
    readonly count?: number | null;
}): FactForTable<'collector_event'> {
    return {
        table: 'collector_event',
        payload: {
            observedAt: args.observedAt,
            kind: 'amendment_refresh_rejected',
            subject: args.subject,
            reason: args.reason,
            count: args.count ?? null,
        },
    };
}

/**
 * Build the diagnostic fact for a geo-refresh outcome the worker could not carry through: a lookup
 * error, a store write failure, or a target-load failure. Its own `kind` keeps geo failures a distinct
 * series. `subject` is the node public key or IP when attributable, else null; `count` is reserved for
 * batched failures.
 */
export function makeGeoRefreshRejectedEvent(args: {
    readonly observedAt: Date;
    readonly subject: string | null;
    readonly reason: GeoRefreshRejectedReason;
    readonly count?: number | null;
}): FactForTable<'collector_event'> {
    return {
        table: 'collector_event',
        payload: {
            observedAt: args.observedAt,
            kind: 'geo_refresh_rejected',
            subject: args.subject,
            reason: args.reason,
            count: args.count ?? null,
        },
    };
}

/**
 * Build the diagnostic fact for a probe outcome that is not a latency/identity result row: a peer that
 * is up but full (503), an active-connection protocol or socket error, a target-load failure, or an
 * observation dropped by the raw-retention admission guard. Its own `kind` keeps probe diagnostics
 * separate from the `node_probe` result rows. `subject` is the node public key or IP when attributable,
 * else null.
 */
export function makeProbeRejectedEvent(args: {
    readonly observedAt: Date;
    readonly subject: string | null;
    readonly reason: ProbeRejectedReason;
}): FactForTable<'collector_event'> {
    return {
        table: 'collector_event',
        payload: {
            observedAt: args.observedAt,
            kind: 'probe_rejected',
            subject: args.subject,
            reason: args.reason,
        },
    };
}

/**
 * Build the diagnostic payload emitted when identity ingestion rejects evidence or records conflicting
 * evidence.
 * `reason` is an open string on purpose, like `kind`, and the DB column stays an open set. Closed
 * wire-parse unions stay in packages/xrpl and flow through verbatim, so a rename there cannot
 * silently diverge from a mirror here. Observer and persistence reasons are pooled in
 * `IdentityIngestionEventReason` because facts is the one contract layer both depend on, and some
 * (e.g. `unlSequenceConflict`) genuinely straddle the observer/postgres seam.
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

/** Build the diagnostic fact emitted when identity ingestion rejects evidence or records conflicting evidence. */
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
 * ledger-quorum in the observer, an observer vocabulary carried through the open `reason` field per this
 * file's rule), and `ledgerIndex` records the out-of-window index. `count` stays 1 (one dropped fact) so a burst of drops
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
