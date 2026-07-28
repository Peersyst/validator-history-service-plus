import { parseLedgerIndex, Result, type NodePublicKey } from '@vhs-plus/domain';
import {
    FactType,
    makeStreamLedgerRejectedEvent,
    makeStreamMessageRejectedEvent,
    makeStreamValidationRejectedEvent,
    queuedFact,
    type FactForType,
} from '@vhs-plus/facts';
import {
    createStreamMessageParser,
    parseStreamNetworkId,
    type StreamName,
    type XrplStreamMessage,
} from '@vhs-plus/xrpl';
import type { AgreedLedgerReporter } from '../../runtime/agreed-ledger.ts';
import type { Logger } from '../../runtime/logger.ts';
import type { FactWriter } from '../../writer/writer.ts';
import { streamLedgerMessageToClose, streamMessageToFacts, type ValidationVerifier } from './facts.ts';
import type { ManifestBackfill, SigningKeyResolver } from './identity.ts';
import type { StreamHealth } from './health.ts';
import type { ValidationDeduper } from './deduper.ts';
import type { LedgerQuorum } from './ledger-quorum.ts';
import { enqueueFactThenWarmCache, type ManifestCacheSink } from '../identity/accepted-manifest.ts';

const REJECTION_LOG_INTERVAL_MS = 60_000;
const MAX_REJECTION_LOG_KEYS = 4_096;

interface RejectionLogState {
    lastLoggedAtMs: number;
    suppressedCount: number;
}

export interface MessageDispatchDeps {
    readonly writer: FactWriter;
    readonly health: StreamHealth;
    readonly deduper: ValidationDeduper;
    readonly ledgerQuorum: LedgerQuorum;
    readonly agreedLedger: AgreedLedgerReporter;
    readonly logger: Logger;
    readonly expectedNetworkId: number | null;
    readonly validationMaxLedgerLag: number;
    // Intersection on purpose: the converter reads the resolve half and enqueueFactThenWarmCache holds
    // the write half, so neither side sees more capability than it owns.
    readonly signingKeys: SigningKeyResolver & ManifestCacheSink;
    readonly manifestBackfill: ManifestBackfill;
    // Optional verifier override for tests. Undefined in production, where the converter uses real crypto.
    readonly verifyValidation?: ValidationVerifier;
}

export type MessageDispatchOutcome =
    | { readonly kind: 'handled' }
    | { readonly kind: 'network-mismatch'; readonly actualNetworkId: number };

export interface MessageDispatch {
    dispatch(node: NodePublicKey, json: unknown, arrivalTime: Date): MessageDispatchOutcome;
}

/**
 * The per-message ingestion pipeline: parse one untrusted frame, convert it to facts, gate validation
 * facts on the ledger quorum, warm the signing-key cache only after an accepted manifest, and advance
 * per-stream freshness. Every path is synchronous with fire-and-forget writer enqueues, so the socket
 * callback that drives it never awaits Postgres. The connection state machine and quorum eviction on
 * teardown stay in the supervisor. This module never touches sockets, sessions, or the entries map.
 */
export function createMessageDispatch(deps: MessageDispatchDeps): MessageDispatch {
    const parseStreamMessage = createStreamMessageParser();
    const rejectionLogs = new Map<string, RejectionLogState>();

    function logRejection(
        node: NodePublicKey,
        streamType: string | null,
        reason: string,
        arrivalTime: Date,
        message: string,
    ): void {
        const normalizedStreamType = streamType ?? 'unknown';
        const key = JSON.stringify([node, normalizedStreamType, reason]);
        const nowMs = arrivalTime.getTime();
        const state = rejectionLogs.get(key);
        if (
            state !== undefined &&
            nowMs >= state.lastLoggedAtMs &&
            nowMs - state.lastLoggedAtMs < REJECTION_LOG_INTERVAL_MS
        ) {
            state.suppressedCount += 1;
            rejectionLogs.delete(key);
            rejectionLogs.set(key, state);
            return;
        }

        deps.logger.warn(
            {
                module: 'streams',
                data: { node, reason, streamType: normalizedStreamType, suppressedCount: state?.suppressedCount ?? 0 },
            },
            message,
        );
        rejectionLogs.delete(key);
        rejectionLogs.set(key, { lastLoggedAtMs: nowMs, suppressedCount: 0 });
        if (rejectionLogs.size > MAX_REJECTION_LOG_KEYS) {
            const oldestKey = rejectionLogs.keys().next().value;
            if (oldestKey !== undefined) {
                rejectionLogs.delete(oldestKey);
            }
        }
    }

    // Build the fact list from validation or manifest messages. Ledger closes stay normalized XRPL data
    // until dispatch observes their branch cross the independent-source threshold.
    function toFacts(
        node: NodePublicKey,
        message: Exclude<XrplStreamMessage, { readonly type: 'ledger' }>,
        arrivalTime: Date,
    ) {
        return streamMessageToFacts({
            message,
            node,
            arrivalTime,
            deduper: deps.deduper,
            logger: deps.logger,
            logRejection: ({ streamType, reason, message }) =>
                logRejection(node, streamType, reason, arrivalTime, message),
            expectedNetworkId: deps.expectedNetworkId,
            agreedLedgerIndex: deps.ledgerQuorum.agreedLedgerIndex(),
            validationMaxLedgerLag: deps.validationMaxLedgerLag,
            signingKeys: deps.signingKeys,
            manifestBackfill: deps.manifestBackfill,
            verifyValidation: deps.verifyValidation,
        });
    }

    /** The dispatch callback never throws: a throwing handler drops one message, not the socket. */
    function dispatch(node: NodePublicKey, json: unknown, arrivalTime: Date): MessageDispatchOutcome {
        try {
            const actualNetworkId = parseStreamNetworkId(json);
            if (
                actualNetworkId !== null &&
                deps.expectedNetworkId !== null &&
                actualNetworkId !== deps.expectedNetworkId
            ) {
                return { kind: 'network-mismatch', actualNetworkId };
            }
            const result = parseStreamMessage(json);
            switch (result.kind) {
                case 'message': {
                    // Ledger messages drive the agreed ledger index, so they run the quorum path where an
                    // uncorroborated far-future report cannot feed the agreed ledger state.
                    if (result.message.type === 'ledger') {
                        dispatchLedgerMessage(node, result.message, arrivalTime);
                        return { kind: 'handled' };
                    }
                    const facts = toFacts(node, result.message, arrivalTime);
                    // Validation facts are the only family gated here by their relation to the agreed ledger
                    // index. Manifest, validator status, and amendment vote facts keep their own flag-ledger
                    // and identity logic and enqueue unconditionally.
                    let ingested = false;
                    for (const fact of facts) {
                        if (fact.factType === FactType.validation) {
                            if (enqueueGatedValidation(node, fact, arrivalTime)) {
                                ingested = true;
                            }
                            continue;
                        }
                        // Accept-then-warm runs per fact, not deferred past the loop: a later fact in
                        // the same message throwing WriterQueueFullError must not skip the warm for a
                        // manifest fact the writer already accepted.
                        enqueueFactThenWarmCache(deps.writer, deps.signingKeys, fact);
                        if (fact.factType !== FactType.collectorEvent) {
                            ingested = true;
                        }
                    }
                    // Freshness tracks ingested data, not raw arrivals: advance the per-stream
                    // heartbeat only when an ingested fact was actually enqueued, so a frame filtered
                    // by network id, dropped as stale, rejected, or dropped by the hot-window guard
                    // leaves it untouched and the observer_status heartbeat stays distinguishable from
                    // chain staleness.
                    if (ingested) {
                        deps.health.markMessage(streamNameOf(result.message.type), arrivalTime);
                    }
                    return { kind: 'handled' };
                }
                case 'rejected': {
                    logRejection(node, result.streamType, result.reason, arrivalTime, 'stream message rejected');
                    enqueueDiagnostic(
                        makeStreamMessageRejectedEvent({
                            observedAt: arrivalTime,
                            streamType: result.streamType,
                            reason: result.reason,
                        }),
                    );
                    return { kind: 'handled' };
                }
                case 'ignored':
                    return { kind: 'handled' };
            }
        } catch (error: unknown) {
            deps.logger.error(
                { module: 'streams', err: error, data: { node } },
                'stream message dispatch failed, message dropped',
            );
            return { kind: 'handled' };
        }
    }

    /**
     * Ledger messages update index progress and cast one node vote for their complete retained tuple. Index
     * progress can start from one source, while a ledger close is enqueued only on the transition where
     * its hash reaches quorum. The agreed ledger state uses the stricter clock-safe index view.
     */
    function dispatchLedgerMessage(
        node: NodePublicKey,
        message: Extract<XrplStreamMessage, { readonly type: 'ledger' }>,
        arrivalTime: Date,
    ): void {
        const parsed = parseLedgerIndex(message.raw.ledgerIndex);
        if (Result.isError(parsed)) {
            // Defensive backstop: the wire parser already rejects a non-integer index, so this reparse
            // only guards the agreed index against a fractional, negative, or unsafe value reaching it.
            rejectInvalidLedgerIndex(node, message.raw.ledgerIndex, arrivalTime);
            return;
        }
        const ledgerIndex = parsed.value;

        const conversion = streamLedgerMessageToClose({
            message,
            arrivalTime,
            expectedNetworkId: deps.expectedNetworkId,
            logger: deps.logger,
            logRejection: ({ streamType, reason, message }) =>
                logRejection(node, streamType, reason, arrivalTime, message),
        });
        if (conversion.kind === 'rejected') {
            enqueueDiagnostic(conversion.fact);
            return;
        }

        // A normalized ledger close passed network-id and hash validation. Only then does this node's
        // report count toward index progress and branch quorum. The far-future
        // signal is checked before the report overwrites the node's prior entry. The agreed index read
        // here is still the pre-report value the warn line quotes. A network-id or hash rejection produces
        // only a diagnostic and returned above.
        if (deps.ledgerQuorum.shouldWarnFarFuture(node, ledgerIndex)) {
            deps.logger.warn(
                {
                    module: 'streams',
                    data: {
                        node,
                        index: ledgerIndex,
                        agreedLedgerIndex: deps.ledgerQuorum.agreedLedgerIndex(),
                    },
                },
                'stream ledger far past agreed ledger index from a single node',
            );
        }
        const ledgerReport = {
            ledgerIndex: conversion.close.ledgerIndex,
            ledgerHash: conversion.close.ledgerHash,
            closeTime: conversion.close.closeTime,
            txnCount: conversion.close.txnCount,
            observedAt: arrivalTime,
        };
        const quorumOutcome = deps.ledgerQuorum.report(node, ledgerReport);
        const clockSafeAgreedLedgerIndex = deps.ledgerQuorum.clockSafeAgreedLedgerIndex();
        if (clockSafeAgreedLedgerIndex !== null) {
            deps.agreedLedger.reportAgreedLedger({
                ledgerIndex: clockSafeAgreedLedgerIndex,
                observedAt: arrivalTime,
            });
        }

        if (quorumOutcome.kind !== 'corroborated') return;

        // Promotion happens only on the threshold transition, so the observer timestamp cannot be
        // confused with an uncorroborated source report's arrival time.
        try {
            deps.writer.enqueue(
                queuedFact.ledgerBranch({
                    ...conversion.close,
                    firstCorroboratedAt: quorumOutcome.firstCorroboratedAt,
                }),
            );
        } catch (error: unknown) {
            // Quorum crossed, but the must-not-drop fact never entered the queue. Re-arm only this
            // branch's transition so another source report can retry after backpressure clears.
            quorumOutcome.retryCorroboration();
            throw error;
        }
        deps.health.markMessage(streamNameOf(message.type), arrivalTime);
    }

    function rejectInvalidLedgerIndex(node: NodePublicKey, rawLedgerIndex: number, arrivalTime: Date): void {
        deps.logger.warn(
            {
                module: 'streams',
                data: { node, streamType: 'ledgerClosed', reason: 'invalid_ledger_index', ledgerIndex: rawLedgerIndex },
            },
            'stream ledger rejected: invalid ledger index',
        );
        enqueueDiagnostic(
            makeStreamLedgerRejectedEvent({
                observedAt: arrivalTime,
                nodePublicKey: node,
                reason: 'invalid_ledger_index',
                ledgerIndex: null,
            }),
        );
    }

    /**
     * Enqueue one validation fact only when the ledger quorum admits its index into the hot window around
     * the agreed ledger index. A drop emits a stable diagnostic whose reason is the admission verdict and
     * never counts as ingested. Returns true only when the fact was enqueued. The gated fact already won
     * the first-arrival deduper inside the converter, so a burst of relayed copies of the same validation
     * collapses to one drop diagnostic rather than flooding the queue.
     */
    function enqueueGatedValidation(
        node: NodePublicKey,
        fact: FactForType<typeof FactType.validation>,
        arrivalTime: Date,
    ): boolean {
        const ledgerIndex = fact.payload.ledgerIndex;
        const verdict = deps.ledgerQuorum.admitValidation(ledgerIndex);
        if (verdict === 'admitted') {
            deps.writer.enqueue(fact);
            return true;
        }
        enqueueDiagnostic(
            makeStreamValidationRejectedEvent({
                observedAt: arrivalTime,
                nodePublicKey: node,
                reason: verdict,
                ledgerIndex,
            }),
        );
        return false;
    }

    // Collector events are sample facts, and the writer's sample contract is drop-oldest under
    // pressure, never throw. The helper is not a guard: it names the call site as diagnostic
    // emission so product-fact dispatch and telemetry stay visually distinct.
    function enqueueDiagnostic(fact: FactForType<typeof FactType.collectorEvent>): void {
        deps.writer.enqueue(fact);
    }

    return { dispatch };
}

function streamNameOf(type: 'validation' | 'ledger' | 'manifest'): StreamName {
    switch (type) {
        case 'validation':
            return 'validations';
        case 'ledger':
            return 'ledger';
        case 'manifest':
            return 'manifests';
    }
}
