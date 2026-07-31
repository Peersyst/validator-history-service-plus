import { describe, it, expect } from '@jest/globals';
import {
    classifyManifestSequence,
    isCrawlIncompleteResult,
    parseAmendmentId,
    parseLedgerHash,
    parseLedgerIndex,
    parseManifestSequence,
    parseNodePublicKey,
    parseValidatorMasterPublicKey,
    parseValidatorSigningPublicKey,
    parseXrplServerVersion,
    Result,
} from '@vhs-plus/domain';
import {
    AmendmentRefreshRejectedReason,
    GeoRefreshRejectedReason,
    IdentityIngestionEventReason,
    NegativeUnlReadRejectedReason,
    ProbeRejectedReason,
    ValidationCompactionExclusionReason,
    ValidationRejectedReason,
    identityIngestionRejection,
    validationRetentionRejection,
    makeBackpressureEvent,
    makeAmendmentRefreshSucceededEvent,
    makeAmendmentRefreshRejectedEvent,
    makeCrawlIncompleteEvent,
    makeGeoRefreshRejectedEvent,
    makeProbeRejectedEvent,
    makeIdentityIngestionRejectedEvent,
    makeNegativeUnlReadRejectedEvent,
    makeNegativeUnlRefreshSucceededEvent,
    makeStreamConnectFailedEvent,
    makeStreamDisconnectedEvent,
    makeStreamLedgerRejectedEvent,
    makeStreamMessageRejectedEvent,
    makeStreamReconnectScheduledEvent,
    makeStreamSessionSupersededEvent,
    makeStreamSubscribeFailedEvent,
    makeStreamSubscribedEvent,
    makeStreamValidationRejectedEvent,
    makeUnlProbeResultEvent,
    UnlProbeOutcome,
    makeValidationCompactionIndexesExcludedEvent,
    makeWriterFlushStalledEvent,
    FactType,
    queuedFact,
    shapeByFactType,
} from '../src/index.ts';

const canonicalLedgerHash = 'A'.repeat(64);

function ledgerIndex(value: number) {
    const result = parseLedgerIndex(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function ledgerHash(value: string) {
    const result = parseLedgerHash(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function validatorKey(value: string) {
    const result = parseValidatorMasterPublicKey(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function nodeKey(value: string) {
    const result = parseNodePublicKey(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function signingKey(value: string) {
    const result = parseValidatorSigningPublicKey(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function manifestSeq(value: number) {
    const result = parseManifestSequence(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    const classified = classifyManifestSequence(result.value);
    if (classified.revoked) {
        throw new Error('manifest fact fixture must use an active sequence');
    }
    return classified.seq;
}

function amendmentId(value: string) {
    const result = parseAmendmentId(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

function serverVersion(value: string) {
    const result = parseXrplServerVersion(value);
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

// Captured from the public validations stream of a real node.
const capturedMasterKey = 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf';
const capturedSigningKey = 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc';
const capturedNodeKey = Buffer.from(new Uint8Array(33).fill(2)).toString('base64');

describe('fact', () => {
    it('exposes retention shapes as an immutable fact-type contract', () => {
        const attemptMutation = () => {
            // @ts-expect-error The closed retention contract must not be mutable by consumers.
            shapeByFactType[FactType.ledgerBranch] = 'sample';
        };

        expect(Object.isFrozen(shapeByFactType)).toBe(true);
        expect(attemptMutation).toThrow(TypeError);
        expect(shapeByFactType[FactType.ledgerBranch]).toBe('changelog');
    });

    it('constructs a non-droppable stream network mismatch observation', () => {
        const observedAt = new Date('2026-07-28T00:00:00.000Z');
        const recentUntil = new Date('2026-07-28T01:01:00.000Z');
        const nodePublicKey = nodeKey(capturedNodeKey);
        const fact = queuedFact.streamNetworkMismatch({
            nodePublicKey,
            endpointUrl: 'ws://203.0.113.7:6006',
            expectedNetworkId: 0,
            actualNetworkId: 1,
            observedAt,
            recentUntil,
        });

        expect(shapeByFactType[FactType.streamNetworkMismatch]).toBe('changelog');
        expect(fact).toEqual({
            factType: FactType.streamNetworkMismatch,
            payload: {
                nodePublicKey,
                endpointUrl: 'ws://203.0.113.7:6006',
                expectedNetworkId: 0,
                actualNetworkId: 1,
                observedAt,
                recentUntil,
            },
        });
    });

    it('constructs a validation fact without a caller-provided routing string', () => {
        const fact = queuedFact.validation({
            validatorMasterKey: validatorKey(capturedMasterKey),
            ledgerIndex: ledgerIndex(42),
            ledgerHash: ledgerHash(canonicalLedgerHash),
            status: 'full',
            signingTime: null,
            arrivalTime: new Date('2026-06-25T00:00:01.000Z'),
        });

        expect(fact.factType).toBe(FactType.validation);
        expect(shapeByFactType[fact.factType]).toBe('sample');
        expect(fact.payload.ledgerIndex).toBe(42);
    });

    it('derives the one retention shape of every fact type from shapeByFactType', () => {
        expect(shapeByFactType).toEqual({
            [FactType.ledgerBranch]: 'changelog',
            [FactType.validation]: 'sample',
            [FactType.manifest]: 'changelog',
            [FactType.validatorStatus]: 'changelog',
            [FactType.amendmentVote]: 'changelog',
            [FactType.nodeProbe]: 'sample',
            [FactType.observerStatus]: 'sample',
            [FactType.collectorEvent]: 'sample',
            [FactType.unlProbeResult]: 'changelog',
            [FactType.streamNetworkMismatch]: 'changelog',
        });
    });

    it('constructs corroborated ledger branch facts as changelog observations', () => {
        const firstCorroboratedAt = new Date('2026-06-25T00:00:02.000Z');
        const fact = queuedFact.ledgerBranch({
            ledgerIndex: ledgerIndex(42),
            ledgerHash: ledgerHash(canonicalLedgerHash),
            closeTime: new Date('2026-06-25T00:00:00.000Z'),
            txnCount: 3,
            firstCorroboratedAt,
        });

        expect(fact.factType).toBe(FactType.ledgerBranch);
        expect(shapeByFactType[fact.factType]).toBe('changelog');
        expect(fact.payload.firstCorroboratedAt).toBe(firstCorroboratedAt);
    });

    it('constructs node probe facts as sample observations', () => {
        const observedAt = new Date('2026-06-26T00:00:00.000Z');
        const fact = queuedFact.nodeProbe({
            nodePublicKey: nodeKey(capturedNodeKey),
            observedAt,
            rttMs: 42,
            result: 'success',
        });

        expect(fact.factType).toBe(FactType.nodeProbe);
        expect(shapeByFactType[fact.factType]).toBe('sample');
        expect(fact.payload.result).toBe('success');
        expect(fact.payload.rttMs).toBe(42);
    });

    it('builds geo refresh rejected events with the reserved reason strings', () => {
        const observedAt = new Date('2026-06-26T00:00:00.000Z');

        const fact = makeGeoRefreshRejectedEvent({
            observedAt,
            subject: '203.0.113.5',
            reason: GeoRefreshRejectedReason.lookupFailed,
        });

        expect(fact.factType).toBe(FactType.collectorEvent);
        expect(shapeByFactType[fact.factType]).toBe('sample');
        expect(fact.payload).toMatchObject({
            observedAt,
            kind: 'geo_refresh_rejected',
            subject: '203.0.113.5',
            reason: 'lookup_failed',
            count: null,
        });
        expect(GeoRefreshRejectedReason).toEqual({
            lookupFailed: 'lookup_failed',
            storeFailed: 'store_failed',
            loadFailed: 'load_failed',
        });
    });

    it('builds probe rejected events with the reserved reason strings', () => {
        const observedAt = new Date('2026-06-26T00:00:00.000Z');

        const fact = makeProbeRejectedEvent({
            observedAt,
            subject: nodeKey(capturedNodeKey),
            reason: ProbeRejectedReason.peerFull,
        });

        expect(fact.factType).toBe(FactType.collectorEvent);
        expect(shapeByFactType[fact.factType]).toBe('sample');
        expect(fact.payload).toMatchObject({
            observedAt,
            kind: 'probe_rejected',
            reason: 'peer_full',
        });
        expect(ProbeRejectedReason).toEqual({
            peerFull: 'peer_full',
            protocolError: 'protocol_error',
            loadFailed: 'load_failed',
            staleObservation: 'stale_observation',
        });
    });

    it('builds groupable writer backpressure events with a numeric count', () => {
        const observedAt = new Date('2026-06-26T00:00:00.000Z');

        const fact = makeBackpressureEvent({ observedAt, dropped: 7 });

        expect(fact.factType).toBe(FactType.collectorEvent);
        expect(shapeByFactType[fact.factType]).toBe('sample');
        expect(fact.payload).toMatchObject({
            observedAt,
            kind: 'writer_backpressure',
            subject: 'sample',
            reason: 'buffer_over_capacity',
            count: 7,
        });
    });

    it('builds groupable validation compaction exclusion events', () => {
        const observedAt = new Date('2026-06-26T00:00:00.000Z');
        const firstExcluded = ledgerIndex(100);

        const fact = makeValidationCompactionIndexesExcludedEvent({
            observedAt,
            reason: ValidationCompactionExclusionReason.missingLedgerBranch,
            count: 7,
            firstExcludedLedgerIndex: firstExcluded,
        });

        expect(fact.factType).toBe(FactType.collectorEvent);
        expect(shapeByFactType[fact.factType]).toBe('sample');
        expect(fact.payload).toEqual({
            observedAt,
            kind: 'validation_compaction_indexes_excluded',
            subject: 'validation',
            ledgerIndex: firstExcluded,
            reason: 'missing_ledger_branch',
            count: 7,
        });

        const internalGapFact = makeValidationCompactionIndexesExcludedEvent({
            observedAt,
            reason: ValidationCompactionExclusionReason.internalUnlEligibilityGap,
            count: 3,
            firstExcludedLedgerIndex: firstExcluded,
        });
        expect(internalGapFact.payload).toMatchObject({
            reason: 'internal_unl_eligibility_gap',
            count: 3,
        });

        const cutoverFact = makeValidationCompactionIndexesExcludedEvent({
            observedAt,
            reason: ValidationCompactionExclusionReason.cutoverBelowCursor,
            count: 5,
            firstExcludedLedgerIndex: null,
        });
        expect(cutoverFact.payload).toEqual({
            observedAt,
            kind: 'validation_compaction_indexes_excluded',
            subject: 'validation',
            ledgerIndex: null,
            reason: 'cutover_below_cursor',
            count: 5,
        });

        const anomalousFact = makeValidationCompactionIndexesExcludedEvent({
            observedAt,
            reason: ValidationCompactionExclusionReason.anomalousBelowCursor,
            count: 2,
            firstExcludedLedgerIndex: firstExcluded,
        });
        expect(anomalousFact.payload).toMatchObject({
            ledgerIndex: firstExcluded,
            reason: 'anomalous_below_cursor',
            count: 2,
        });
        expect(ValidationCompactionExclusionReason).toMatchObject({
            cutoverBelowCursor: 'cutover_below_cursor',
            anomalousBelowCursor: 'anomalous_below_cursor',
        });
    });

    it('builds writer flush stalled events keyed by fact type with the failure streak', () => {
        const observedAt = new Date('2026-06-26T00:00:00.000Z');

        const fact = makeWriterFlushStalledEvent({ observedAt, factType: FactType.validation, consecutiveFailures: 5 });

        expect(fact.factType).toBe(FactType.collectorEvent);
        expect(shapeByFactType[fact.factType]).toBe('sample');
        expect(fact.payload).toMatchObject({
            observedAt,
            kind: 'writer_flush_stalled',
            subject: 'validation',
            count: 5,
        });
    });

    it('builds crawl incomplete events only for incomplete crawl results', () => {
        const observedAt = new Date('2026-06-26T00:00:00.000Z');
        const result = 'timeout';

        if (!isCrawlIncompleteResult(result)) {
            throw new Error('expected timeout to be incomplete');
        }

        const fact = makeCrawlIncompleteEvent({ observedAt, reason: result, failedFetches: 3 });

        expect(isCrawlIncompleteResult('success')).toBe(false);
        expect(fact.factType).toBe(FactType.collectorEvent);
        expect(fact.payload).toMatchObject({
            observedAt,
            kind: 'crawl_incomplete',
            subject: 'crawl',
            reason: 'timeout',
            count: 3,
        });
    });

    it('builds identity ingestion rejection payloads and facts', () => {
        const observedAt = new Date('2026-06-26T00:00:00.000Z');
        const payload = identityIngestionRejection({ observedAt, subject: capturedMasterKey, reason: 'test_reason' });
        const fact = makeIdentityIngestionRejectedEvent({
            observedAt,
            subject: capturedMasterKey,
            reason: 'test_reason',
        });

        expect(fact.factType).toBe(FactType.collectorEvent);
        expect(fact.payload).toEqual(payload);
    });

    it('builds canonical UNL probe results as dedicated changelog facts', () => {
        const observedAt = new Date('2026-06-26T00:00:00.000Z');
        const subject = 'https://vl.example/validator-list.json';

        expect(Object.isFrozen(UnlProbeOutcome)).toBe(true);
        expect(Object.values(UnlProbeOutcome)).toEqual([
            'success',
            'http',
            'tls',
            'dns',
            'timeout',
            'transport',
            'body',
            'parse',
            'crypto',
            'expiry',
            'cancel',
            'store',
            'internal',
        ]);

        const success = makeUnlProbeResultEvent({
            observedAt,
            subject,
            outcome: UnlProbeOutcome.success,
            count: 7,
        });
        const failure = makeUnlProbeResultEvent({
            observedAt,
            subject,
            outcome: UnlProbeOutcome.tls,
        });

        expect(shapeByFactType[success.factType]).toBe('changelog');
        expect(success).toEqual({
            factType: FactType.unlProbeResult,
            payload: {
                observedAt,
                kind: 'unl_probe_result',
                subject,
                ledgerIndex: null,
                reason: 'success',
                count: 7,
            },
        });
        expect(failure.payload).toEqual({
            observedAt,
            kind: 'unl_probe_result',
            subject,
            ledgerIndex: null,
            reason: 'tls',
            count: null,
        });
    });

    it('builds NegativeUNL refresh success events as sample facts with ledger context', () => {
        const observedAt = new Date('2026-06-26T00:00:00.000Z');
        const index = ledgerIndex(9001);

        const fact = makeNegativeUnlRefreshSucceededEvent({
            observedAt,
            subject: 'https://rpc.example',
            ledgerIndex: index,
            count: 3,
        });

        expect(shapeByFactType[fact.factType]).toBe('sample');
        expect(fact).toEqual({
            factType: FactType.collectorEvent,
            payload: {
                observedAt,
                kind: 'negative_unl_refresh_succeeded',
                subject: 'https://rpc.example',
                ledgerIndex: index,
                reason: null,
                count: 3,
            },
        });
    });

    it('builds amendment refresh success events as sample facts with the response count', () => {
        const observedAt = new Date('2026-06-26T00:00:00.000Z');

        const fact = makeAmendmentRefreshSucceededEvent({
            observedAt,
            subject: 'https://features.example',
            count: 5,
        });

        expect(shapeByFactType[fact.factType]).toBe('sample');
        expect(fact).toEqual({
            factType: FactType.collectorEvent,
            payload: {
                observedAt,
                kind: 'amendment_refresh_succeeded',
                subject: 'https://features.example',
                ledgerIndex: null,
                reason: null,
                count: 5,
            },
        });
    });

    it('builds NegativeUNL read rejected events with nullable subjects, ledger indexes, and counts', () => {
        const observedAt = new Date('2026-06-26T00:00:00.000Z');
        const index = ledgerIndex(9001);

        const fact = makeNegativeUnlReadRejectedEvent({
            observedAt,
            subject: null,
            reason: NegativeUnlReadRejectedReason.fetchFailed,
            ledgerIndex: index,
            count: 4,
        });

        expect(fact.factType).toBe(FactType.collectorEvent);
        expect(fact.payload).toEqual({
            observedAt,
            kind: 'negative_unl_read_rejected',
            subject: null,
            reason: 'fetch_failed',
            ledgerIndex: index,
            count: 4,
        });
    });

    it('exposes a stable terminal reason for an exact NegativeUNL target skipped after retry', () => {
        expect(NegativeUnlReadRejectedReason.targetUnavailableAfterRetry).toBe('target_unavailable_after_retry');
    });

    it('normalizes null and absent NegativeUNL ledger indexes like collector event row projection', () => {
        const observedAt = new Date('2026-06-26T00:00:00.000Z');
        const nullLedgerFact = makeNegativeUnlReadRejectedEvent({
            observedAt,
            subject: 'https://vl.example/unl',
            reason: NegativeUnlReadRejectedReason.staleRead,
            ledgerIndex: null,
            count: null,
        });
        const absentLedgerFact = makeNegativeUnlReadRejectedEvent({
            observedAt,
            subject: 'https://vl.example/unl',
            reason: NegativeUnlReadRejectedReason.responseInvalid,
        });

        expect(nullLedgerFact.payload.ledgerIndex).toBeNull();
        expect(nullLedgerFact.payload.count).toBeNull();
        expect(absentLedgerFact.payload.ledgerIndex).toBeNull();
        expect(absentLedgerFact.payload.count).toBeNull();
    });

    it('builds aggregate validation retention rejection payloads with stable ledger context', () => {
        const observedAt = new Date('2026-06-27T00:00:00.000Z');
        const index = ledgerIndex(511);

        const payload = validationRetentionRejection({ observedAt, ledgerIndex: index, count: 3 });

        expect(ValidationRejectedReason.belowRawFloor).toBe('below_raw_floor');
        expect(payload).toEqual({
            observedAt,
            kind: 'validation_rejected',
            ledgerIndex: index,
            reason: 'below_raw_floor',
            count: 3,
        });
    });

    it('builds amendment refresh rejected events with nullable subjects and counts', () => {
        const observedAt = new Date('2026-06-26T00:00:00.000Z');

        const fact = makeAmendmentRefreshRejectedEvent({
            observedAt,
            subject: null,
            reason: AmendmentRefreshRejectedReason.storeFailed,
            count: 2,
        });
        const absentCountFact = makeAmendmentRefreshRejectedEvent({
            observedAt,
            subject: 'https://features.example/amendments',
            reason: AmendmentRefreshRejectedReason.responseInvalid,
        });

        expect(fact.factType).toBe(FactType.collectorEvent);
        expect(fact.payload).toEqual({
            observedAt,
            kind: 'amendment_refresh_rejected',
            subject: null,
            reason: 'store_failed',
            count: 2,
        });
        expect(absentCountFact.payload.count).toBeNull();
    });

    it('exposes the NegativeUNL identity conflict reason', () => {
        expect(IdentityIngestionEventReason.negativeUnlConflict).toBe('negative_unl_conflict');
    });

    it('constructs manifest facts with observer-relative relay context as changelogs', () => {
        const reportingNodePublicKey = nodeKey(capturedNodeKey);
        const fact = queuedFact.manifest({
            manifest: {
                evidence: 'claim',
                masterKey: validatorKey(capturedMasterKey),
                seq: manifestSeq(4),
                observedAt: new Date('2026-06-25T00:00:00.000Z'),
                signingKey: signingKey(capturedSigningKey),
                domain: 'example.com',
                revoked: false,
            },
            reportingNodePublicKey,
        });

        expect(fact.factType).toBe(FactType.manifest);
        expect(shapeByFactType[fact.factType]).toBe('changelog');
        expect(fact.payload).toEqual({
            manifest: expect.objectContaining({ seq: 4 }),
            reportingNodePublicKey,
        });
    });

    it('constructs validator status and amendment vote facts as changelogs', () => {
        const observedAt = new Date('2026-06-25T00:00:00.000Z');
        const flagLedgerIndex = ledgerIndex(256);
        const statusFact = queuedFact.validatorStatus({
            validatorMasterKey: validatorKey(capturedMasterKey),
            changedAt: observedAt,
            version: serverVersion('1745990418282389504'),
            flagLedgerIndex,
        });
        const voteFact = queuedFact.amendmentVote({
            validatorMasterKey: validatorKey(capturedMasterKey),
            amendmentIds: [amendmentId('0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef')],
            changedAt: observedAt,
            flagLedgerIndex,
        });

        expect(shapeByFactType[statusFact.factType]).toBe('changelog');
        expect(shapeByFactType[voteFact.factType]).toBe('changelog');
    });

    it('constructs observer status facts as samples', () => {
        const observedAt = new Date('2026-06-25T00:00:00.000Z');
        const fact = queuedFact.observerStatus({
            observedAt,
            connectedNodes: 0,
            ledgerStreamLastMsg: null,
            validationsStreamLastMsg: null,
            manifestsStreamLastMsg: null,
            version: '0.0.0',
        });

        expect(fact.factType).toBe(FactType.observerStatus);
        expect(fact.payload.connectedNodes).toBe(0);
    });

    it('builds aggregate stream connect failure events keyed by node public key', () => {
        const observedAt = new Date('2026-06-26T00:00:00.000Z');
        const key = nodeKey(Buffer.from(new Uint8Array(33).fill(2)).toString('base64'));

        const fact = makeStreamConnectFailedEvent({
            observedAt,
            nodePublicKey: key,
            reason: 'all_endpoints_failed',
            attemptedUrls: 12,
        });

        expect(fact.factType).toBe(FactType.collectorEvent);
        expect(fact.payload).toMatchObject({
            observedAt,
            kind: 'stream_connect_failed',
            subject: key,
            reason: 'all_endpoints_failed',
            count: 12,
        });
    });

    it('builds aggregate stream subscribe failure events keyed by node public key', () => {
        const observedAt = new Date('2026-06-26T00:00:00.000Z');
        const key = nodeKey(Buffer.from(new Uint8Array(33).fill(2)).toString('base64'));

        const fact = makeStreamSubscribeFailedEvent({
            observedAt,
            nodePublicKey: key,
            reason: 'subscribe_timeout',
            attemptedUrls: 4,
        });

        expect(fact.factType).toBe(FactType.collectorEvent);
        expect(fact.payload).toMatchObject({
            observedAt,
            kind: 'stream_subscribe_failed',
            subject: key,
            reason: 'subscribe_timeout',
            count: 4,
        });
    });

    it('builds stream disconnected events keyed by node public key with a close reason', () => {
        const observedAt = new Date('2026-06-26T00:00:00.000Z');
        const key = nodeKey(Buffer.from(new Uint8Array(33).fill(2)).toString('base64'));

        const fact = makeStreamDisconnectedEvent({ observedAt, nodePublicKey: key, reason: 'socket_closed' });

        expect(fact.factType).toBe(FactType.collectorEvent);
        expect(fact.payload).toMatchObject({
            observedAt,
            kind: 'stream_disconnected',
            subject: key,
            reason: 'socket_closed',
        });
    });

    it('builds stream reconnect scheduled events keyed by node public key with the retry count', () => {
        const observedAt = new Date('2026-06-26T00:00:00.000Z');
        const key = nodeKey(Buffer.from(new Uint8Array(33).fill(2)).toString('base64'));

        const fact = makeStreamReconnectScheduledEvent({ observedAt, nodePublicKey: key, retryCount: 3 });

        expect(fact.factType).toBe(FactType.collectorEvent);
        expect(fact.payload).toMatchObject({
            observedAt,
            kind: 'stream_reconnect_scheduled',
            subject: key,
            count: 3,
        });
    });

    it('builds stream subscribed events keyed by node public key', () => {
        const observedAt = new Date('2026-06-26T00:00:00.000Z');
        const key = nodeKey(Buffer.from(new Uint8Array(33).fill(2)).toString('base64'));

        const fact = makeStreamSubscribedEvent({ observedAt, nodePublicKey: key });

        expect(fact.factType).toBe(FactType.collectorEvent);
        expect(fact.payload).toMatchObject({
            observedAt,
            kind: 'stream_subscribed',
            subject: key,
        });
    });

    it('builds stream session superseded events keyed by node public key with the superseded reason', () => {
        const observedAt = new Date('2026-06-26T00:00:00.000Z');
        const key = nodeKey(Buffer.from(new Uint8Array(33).fill(2)).toString('base64'));

        const fact = makeStreamSessionSupersededEvent({ observedAt, nodePublicKey: key });

        expect(fact.factType).toBe(FactType.collectorEvent);
        expect(fact.payload).toMatchObject({
            observedAt,
            kind: 'stream_session_superseded',
            subject: key,
            reason: 'superseded',
        });
    });

    it('builds stream message rejection events with a stable unknown subject fallback', () => {
        const observedAt = new Date('2026-06-26T00:00:00.000Z');

        const fact = makeStreamMessageRejectedEvent({ observedAt, streamType: null, reason: 'invalid_json_shape' });

        expect(fact.payload).toMatchObject({
            observedAt,
            kind: 'stream_message_rejected',
            subject: 'unknown',
            reason: 'invalid_json_shape',
        });
    });

    it('builds stream ledger rejection events under their own kind keyed by node public key', () => {
        const observedAt = new Date('2026-06-26T00:00:00.000Z');
        const key = nodeKey(Buffer.from(new Uint8Array(33).fill(2)).toString('base64'));

        const fact = makeStreamLedgerRejectedEvent({
            observedAt,
            nodePublicKey: key,
            reason: 'invalid_ledger_index',
            ledgerIndex: null,
        });

        expect(fact.factType).toBe(FactType.collectorEvent);
        // Distinct kind from makeStreamMessageRejectedEvent: subject here is the node key, not a stream
        // type, so a shared kind would mix vocabularies under a group-by (kind, reason).
        expect(fact.payload).toMatchObject({
            observedAt,
            kind: 'stream_ledger_rejected',
            subject: key,
            reason: 'invalid_ledger_index',
        });
        // The index was itself the reason for rejection, so it is carried through as null.
        expect(fact.payload.ledgerIndex).toBeNull();
    });

    it('forwards a present ledger index on stream ledger rejection events', () => {
        const observedAt = new Date('2026-06-26T00:00:00.000Z');
        const key = nodeKey(Buffer.from(new Uint8Array(33).fill(2)).toString('base64'));

        const fact = makeStreamLedgerRejectedEvent({
            observedAt,
            nodePublicKey: key,
            reason: 'invalid_ledger_index',
            ledgerIndex: ledgerIndex(9001),
        });

        expect(fact.payload.ledgerIndex).toBe(9001);
    });

    it('counts each stream validation rejection as one so bursts group by kind and reason', () => {
        const observedAt = new Date('2026-06-26T00:00:00.000Z');
        const key = nodeKey(Buffer.from(new Uint8Array(33).fill(2)).toString('base64'));

        const fact = makeStreamValidationRejectedEvent({
            observedAt,
            nodePublicKey: key,
            reason: 'outside_hot_window',
            ledgerIndex: ledgerIndex(9001),
        });

        expect(fact.payload.count).toBe(1);
    });
});
