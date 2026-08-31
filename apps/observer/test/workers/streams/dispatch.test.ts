import { describe, expect, it } from '@jest/globals';
import { Result, type ManifestObservation, type NodePublicKey } from '@vhs-plus/domain';
import { FactType, type Fact } from '@vhs-plus/facts';
import {
    createAgreedLedgerState,
    type AgreedLedgerReporter,
    type AgreedLedgerSnapshot,
} from '../../../src/runtime/agreed-ledger.ts';
import type { ErrorLogFields, LogFields, Logger } from '../../../src/runtime/logger.ts';
import { createStreamHealth } from '../../../src/workers/streams/health.ts';
import { WriterQueueFullError } from '../../../src/writer/writer.ts';
import { createMessageDispatch } from '../../../src/workers/streams/dispatch.ts';
import { createValidationDeduper } from '../../../src/workers/streams/deduper.ts';
import { createLedgerQuorum } from '../../../src/workers/streams/ledger-quorum.ts';
import type { ValidationVerifier } from '../../../src/workers/streams/facts.ts';
import type { ManifestBackfill, SigningKeyResolver } from '../../../src/workers/streams/identity.ts';
import type { ManifestCacheSink } from '../../../src/workers/identity/accepted-manifest.ts';
import { SigningKeyResolverCache } from '../../../src/workers/identity/signing-key.ts';

// These dispatch tests craft synthetic validations with edited keys and ledger indices, which have no
// matching signed blob, so they stub verification. A real verifier decodes signingTime, amendments, and
// serverVersion from the signed blob. The raw envelope no longer carries those echoes, so the stub
// synthesizes the decoded values directly. signingTime is the captured fixture's signing time. The flag
// signals default to an omitted (null) signed set and are overridden per test. Real crypto is exercised
// in packages/xrpl.
const CAPTURED_SIGNING_TIME = 836253972;

function acceptingVerifierWith(
    signed: { readonly amendments?: readonly string[] | null; readonly serverVersion?: string | null } = {},
): ValidationVerifier {
    return (raw) =>
        Result.ok({
            signingPublicKey: raw.validationPublicKey,
            ledgerIndex: raw.ledgerIndex,
            ledgerHash: raw.ledgerHash.toUpperCase(),
            full: raw.full,
            signingTime: CAPTURED_SIGNING_TIME,
            amendments: signed.amendments ?? null,
            serverVersion: signed.serverVersion ?? null,
        });
}

const acceptingVerifier: ValidationVerifier = acceptingVerifierWith();

// Captured from a real public XRPL node (wss://xrplcluster.com, 2026-07-01).
const capturedLedgerClosed = {
    fee_base: 10,
    ledger_hash: 'D382A045346FC1BA91E0D7DECFA5B0FA5D6B7B024BEAC2F64931C57014E4F01E',
    ledger_index: 105308231,
    ledger_time: 836253971,
    network_id: 0,
    reserve_base: 1000000,
    reserve_inc: 200000,
    txn_count: 31,
    type: 'ledgerClosed',
    validated_ledgers: '32570-105308231',
} as const;

const capturedValidation = {
    cookie: '0',
    flags: 2147483648,
    full: false,
    ledger_hash: 'D382A045346FC1BA91E0D7DECFA5B0FA5D6B7B024BEAC2F64931C57014E4F01E',
    ledger_index: '105308231',
    master_key: 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf',
    network_id: 0,
    signing_time: 836253972,
    type: 'validationReceived',
    validation_public_key: 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc',
} as const;

const bloblessManifest = {
    domain: 'example.com',
    master_key: 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf',
    seq: 2,
    signing_key: 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc',
    type: 'manifestReceived',
} as const;

const signedManifestFixture = {
    masterKey: 'nHBWa56Vr7csoFcCnEPzCCKVvnDQw3L28mATgHYQMGtbEfUjuYyB',
    signingKey: 'n94a894ARPe5RdcaRgdMBB9gG9ukS5mqsd7q2oNmC1NKqtZqEJnb',
    manifest:
        'JAAAAAFxIe0Tqvy2qHvLXQk8LvN/BEMcKREm1nQpMwUVLZd2xquk1nMhA9RioHJW8Kz6IjnHOOktbvbaHsZqwJb8otgoIu+4' +
        '6QbWdkYwRAIgE0pz8HpSKrUsJ8E390K8KCwmvExB00jLvqPv9LZr6roCIAl9zLWeIRSsBRIaOl5alblYMYMXrpbxJZ7t+jtb' +
        'iT9Ldwd4cnAudmV0cBJADEZOQPQJcWj0zPjulcvH1o8WhQ9jrKzWV/mkXSHGjmzIiekkOzUcEnzmJXwJYWZZnA0jTLE30OYm' +
        'xCRXfCm9Bg==',
} as const;

const signedManifest = {
    manifest: signedManifestFixture.manifest,
    master_key: signedManifestFixture.masterKey,
    network_id: 0,
    seq: 1,
    type: 'manifestReceived',
} as const;

function withoutNetworkId<T extends { readonly network_id?: unknown }>(input: T): Omit<T, 'network_id'> {
    const { network_id: ignoredNetworkId, ...rest } = input;
    void ignoredNetworkId;
    return rest;
}

function manifestQueueFullError(): WriterQueueFullError {
    return new WriterQueueFullError({
        factType: FactType.manifest,
        shape: 'changelog',
        queuedFacts: 1,
        maxBufferedFacts: 1,
    });
}

function ledgerBranchQueueFullError(): WriterQueueFullError {
    return new WriterQueueFullError({
        factType: FactType.ledgerBranch,
        shape: 'changelog',
        queuedFacts: 1,
        maxBufferedFacts: 1,
    });
}

function capturedSigningKeys(): SigningKeyResolverCache {
    const cache = new SigningKeyResolverCache();
    cache.seed([
        {
            signingKey: capturedValidation.validation_public_key,
            masterKey: capturedValidation.master_key,
            seq: 2,
            domain: null,
            revoked: false,
            manifestHex: 'AA',
        },
    ]);
    return cache;
}

// Direct unit harness for the message dispatcher: no fake socket, no session lifecycle. arrivalTime is
// supplied per send from the injected clock, mirroring the supervisor's onMessage callback, which passes
// deps.now() into dispatch.
function dispatchHarness(
    options: {
        readonly expectedNetworkId?: number | null;
        readonly validationMaxLedgerLag?: number;
        readonly validationHotWindowLedgers?: number;
        readonly signingKeys?: SigningKeyResolver & ManifestCacheSink;
        readonly manifestBackfill?: ManifestBackfill;
        readonly verifyValidation?: ValidationVerifier;
        readonly agreedLedger?: AgreedLedgerReporter;
        readonly onAcceptedFact?: (fact: Fact) => void;
        readonly onRejectedFact?: (fact: Fact) => void;
    } = {},
) {
    const clock = { ms: Date.parse('2026-07-01T00:00:00.000Z') };
    const health = createStreamHealth();
    const facts: Fact[] = [];
    const agreedLedgerReports: AgreedLedgerSnapshot[] = [];
    const warns: LogFields[] = [];
    const errors: ErrorLogFields[] = [];
    let enqueueError: Error | null = null;
    let enqueueErrorForTable: { readonly factType: Fact['factType']; readonly error: Error } | null = null;
    const logger: Logger = {
        debug() {},
        info() {},
        warn(fields) {
            warns.push(fields);
        },
        error(fields) {
            errors.push(fields);
        },
    };
    const dispatch = createMessageDispatch({
        writer: {
            enqueue: (fact) => {
                if (enqueueErrorForTable !== null && enqueueErrorForTable.factType === fact.factType) {
                    const error = enqueueErrorForTable.error;
                    enqueueErrorForTable = null;
                    options.onRejectedFact?.(fact);
                    throw error;
                }
                if (enqueueError !== null) {
                    const error = enqueueError;
                    enqueueError = null;
                    throw error;
                }
                facts.push(fact);
                options.onAcceptedFact?.(fact);
            },
        },
        health,
        deduper: createValidationDeduper(),
        ledgerQuorum: createLedgerQuorum({ hotWindowLedgers: options.validationHotWindowLedgers ?? 1024 }),
        agreedLedger: options.agreedLedger ?? {
            reportAgreedLedger: (snapshot) => {
                agreedLedgerReports.push(snapshot);
            },
        },
        logger,
        // Only an omitted option falls back to network 0. An explicit null must survive so the
        // disabled-filter path is exercised.
        expectedNetworkId: options.expectedNetworkId === undefined ? 0 : options.expectedNetworkId,
        validationMaxLedgerLag: options.validationMaxLedgerLag ?? 256,
        signingKeys: options.signingKeys ?? capturedSigningKeys(),
        manifestBackfill: options.manifestBackfill ?? { enqueue: () => false },
        verifyValidation: options.verifyValidation ?? acceptingVerifier,
    });

    const send = (node: string, json: unknown) => dispatch.dispatch(node as NodePublicKey, json, new Date(clock.ms));
    const eventsOf = (kind: string) => facts.filter((f) => f.factType === 'collector_event' && f.payload.kind === kind);

    return {
        clock,
        health,
        facts,
        agreedLedgerReports,
        warns,
        errors,
        send,
        eventsOf,
        throwOnNextEnqueue: (error: Error) => {
            enqueueError = error;
        },
        throwOnTableEnqueue: (factType: Fact['factType'], error: Error) => {
            enqueueErrorForTable = { factType, error };
        },
    };
}

describe('message dispatch', () => {
    it('routes each stream type to its fact family and marks that stream fresh', () => {
        const h = dispatchHarness({ validationMaxLedgerLag: 256 });
        const health = () => h.health.snapshot({ observedAt: new Date(), version: 'v' });
        expect(health().ledgerStreamLastMsg).toBeNull();
        expect(health().validationsStreamLastMsg).toBeNull();
        expect(health().manifestsStreamLastMsg).toBeNull();

        // One ledger source advances index progress but cannot confirm or persist its hash.
        h.send('N1', capturedLedgerClosed);
        expect(h.facts.filter((f) => f.factType === 'ledger_branch')).toHaveLength(0);
        expect(health().ledgerStreamLastMsg).toBeNull();

        // The second independent source confirms the same branch and marks only the ledger stream fresh.
        h.clock.ms += 1_000;
        h.send('N2', capturedLedgerClosed);
        const [ledgerBranch] = h.facts.filter((f) => f.factType === 'ledger_branch');
        // The live corroborated branch is enqueued immediately with a null parent. Enrichment fills it later.
        expect(ledgerBranch).toMatchObject({
            payload: { firstCorroboratedAt: new Date(h.clock.ms) },
        });
        expect(health().ledgerStreamLastMsg).not.toBeNull();
        expect(health().validationsStreamLastMsg).toBeNull();
        expect(health().manifestsStreamLastMsg).toBeNull();

        // A validation at the agreed index routes to the validation family and marks the validations stream.
        h.send('N1', capturedValidation);
        expect(h.facts.filter((f) => f.factType === 'validation')).toHaveLength(1);
        expect(health().validationsStreamLastMsg).not.toBeNull();
        expect(health().manifestsStreamLastMsg).toBeNull();

        // A verified manifest routes to the manifest family and marks the manifests stream.
        h.send('N1', signedManifest);
        expect(h.facts.filter((f) => f.factType === 'manifest')).toHaveLength(1);
        expect(health().manifestsStreamLastMsg).not.toBeNull();
    });

    it('keeps cross-node validation dispatch semantics when relays repeat one signing key', () => {
        const h = dispatchHarness();
        h.send('N1', capturedLedgerClosed);
        h.send('N2', capturedLedgerClosed);

        h.send('N1', capturedValidation);
        h.send('N2', capturedValidation);

        expect(h.facts.filter((fact) => fact.factType === 'validation')).toHaveLength(1);
        expect(h.eventsOf('stream_message_rejected')).toHaveLength(0);
    });

    it('ignores a non-fact stream message without producing facts or diagnostics', () => {
        const h = dispatchHarness();

        // Subscribe/command responses and unknown message types parse as `ignored`: no fact, no event.
        h.send('N1', { type: 'response', status: 'success', id: 1 });
        h.send('N1', { type: 'serverStatus', server_status: 'full' });

        expect(h.facts).toHaveLength(0);
        expect(h.warns).toHaveLength(0);
        expect(h.errors).toHaveLength(0);
    });

    it('rate-limits parser rejection warnings while retaining every collector event', () => {
        const h = dispatchHarness();

        for (let i = 0; i < 10; i += 1) {
            h.send('N1', 'not json {');
        }
        h.send('N2', 'not json {');

        expect(h.eventsOf('stream_message_rejected')).toHaveLength(11);
        expect(h.eventsOf('stream_message_rejected')[0]).toMatchObject({
            payload: { subject: 'unknown', reason: 'not_an_object' },
        });
        expect(h.warns).toHaveLength(2);
        expect(h.warns[0]?.data).toMatchObject({
            node: 'N1',
            streamType: 'unknown',
            reason: 'not_an_object',
            suppressedCount: 0,
        });

        h.clock.ms += 60_000;
        h.send('N1', 'not json {');

        expect(h.eventsOf('stream_message_rejected')).toHaveLength(12);
        expect(h.warns).toHaveLength(3);
        expect(h.warns[2]?.data).toMatchObject({ node: 'N1', suppressedCount: 9 });
    });

    it.each([
        { name: 'validation', frame: capturedValidation },
        { name: 'ledger', frame: capturedLedgerClosed },
        { name: 'manifest', frame: signedManifest },
    ])('returns a connection-level network mismatch for a wrong-network $name frame', ({ frame }) => {
        const h = dispatchHarness();

        expect(h.send('N1', { ...frame, network_id: 1 })).toEqual({
            kind: 'network-mismatch',
            actualNetworkId: 1,
        });
        expect(h.facts).toHaveLength(0);
        expect(h.warns).toHaveLength(0);
    });

    it('dispatches a foreign-network frame normally when network filtering is disabled', () => {
        const h = dispatchHarness({ expectedNetworkId: null });

        // Two independent sources corroborate the branch, which also gives the validation an agreed index.
        expect(h.send('N1', { ...capturedLedgerClosed, network_id: 1 })).toEqual({ kind: 'handled' });
        expect(h.send('N2', { ...capturedLedgerClosed, network_id: 1 })).toEqual({ kind: 'handled' });
        expect(h.send('N1', { ...capturedValidation, network_id: 1 })).toEqual({ kind: 'handled' });

        expect(h.facts.filter((fact) => fact.factType === 'validation')).toHaveLength(1);
        expect(h.facts.filter((fact) => fact.factType === 'ledger_branch')).toHaveLength(1);
        expect(h.eventsOf('stream_message_rejected')).toHaveLength(0);
    });

    it('returns a network mismatch before parsing the rest of a malformed fact-bearing frame', () => {
        const h = dispatchHarness();

        expect(h.send('N1', { type: 'validationReceived', network_id: 1 })).toEqual({
            kind: 'network-mismatch',
            actualNetworkId: 1,
        });
        expect(h.facts).toHaveLength(0);
    });

    it('ingests a validation without network_id', () => {
        const h = dispatchHarness();

        h.send('N1', capturedLedgerClosed);
        h.send('N1', withoutNetworkId(capturedValidation));

        expect(h.facts.filter((fact) => fact.factType === 'validation')).toHaveLength(1);
        expect(h.eventsOf('stream_message_rejected')).toHaveLength(0);
    });

    it('ingests a corroborated ledger without network_id', () => {
        const h = dispatchHarness();
        const ledgerWithoutNetworkId = withoutNetworkId(capturedLedgerClosed);

        h.send('N1', ledgerWithoutNetworkId);
        h.send('N2', ledgerWithoutNetworkId);

        expect(h.facts.filter((fact) => fact.factType === 'ledger_branch')).toHaveLength(1);
        expect(h.eventsOf('stream_message_rejected')).toHaveLength(0);
    });

    it('ingests a signed manifest without network_id', () => {
        const h = dispatchHarness();

        h.send('N1', withoutNetworkId(signedManifest));

        expect(h.facts.filter((fact) => fact.factType === 'manifest')).toHaveLength(1);
        expect(h.eventsOf('stream_message_rejected')).toHaveLength(0);
    });

    it('uses accepted ledger stream messages as the stale-validation watermark', () => {
        const h = dispatchHarness({ validationMaxLedgerLag: 256 });

        h.send('N1', capturedLedgerClosed);
        h.send('N1', { ...capturedValidation, ledger_index: '105307000' });
        h.send('N1', capturedValidation);

        expect(h.facts.filter((f) => f.factType === 'ledger_branch')).toHaveLength(0);
        expect(h.facts.filter((f) => f.factType === 'validation')).toHaveLength(1);
        expect(h.eventsOf('stream_message_rejected')).toHaveLength(0);
    });

    it('drops a validation with no_agreed_ledger_index before any ledger corroborates an index', () => {
        const h = dispatchHarness();

        // No ledger stream message has set the watermark yet: the validation cannot be placed in a hot
        // window, so it is dropped rather than written with an uncorroborated index.
        h.send('N1', capturedValidation);

        expect(h.facts.filter((f) => f.factType === 'validation')).toHaveLength(0);
        const rejected = h.eventsOf('stream_validation_rejected');
        expect(rejected).toHaveLength(1);
        expect(rejected[0]).toMatchObject({
            payload: { kind: 'stream_validation_rejected', reason: 'no_agreed_ledger_index', subject: 'N1' },
        });
        // A dropped validation is not fresh ingestion, so the validations-stream heartbeat stays null.
        expect(h.health.snapshot({ observedAt: new Date(), version: 'v' }).validationsStreamLastMsg).toBeNull();
    });

    it('exercises the outside_hot_window backstop with a production-illegal lag that bypasses the converter pre-filter', () => {
        // This lag > hotWindow config is ILLEGAL in production: config.ts rejects it at startup because it
        // requires lag <= hotWindow. It is used here intentionally, and only here, to reach the gate's
        // outside_hot_window backstop verdict, which the converter's stale pre-filter always shadows under
        // any legal config. The large stale-lag stops the converter pre-dropping a below-window validation
        // as stale, so the hot-window bounds are the only thing under test.
        const h = dispatchHarness({ validationMaxLedgerLag: 10_000_000, validationHotWindowLedgers: 1024 });

        // One connection advances index progress without confirming the ledger hash.
        const agreedIndex = capturedLedgerClosed.ledger_index;
        h.send('N1', capturedLedgerClosed);
        expect(h.facts.filter((f) => f.factType === 'ledger_branch')).toHaveLength(0);

        const validationAt = (index: number) => ({ ...capturedValidation, ledger_index: String(index) });

        // Just outside each edge: one ledger below the lower bound reaches the gate. One past the ahead
        // slack is intercepted earlier by the converter pre-filter (which shares the same slack).
        h.send('N1', validationAt(agreedIndex - 1024 - 1));
        h.send('N1', validationAt(agreedIndex + 17));
        expect(h.facts.filter((f) => f.factType === 'validation')).toHaveLength(0);

        // Exactly on each edge: the lower bound and the ahead-slack bound both ingest unchanged.
        h.send('N1', validationAt(agreedIndex - 1024));
        h.send('N1', validationAt(agreedIndex + 16));
        expect(h.facts.filter((f) => f.factType === 'validation')).toHaveLength(2);

        // Only the below-window edge reaches the admission gate: the above-slack edge was pre-filtered out
        // silently (debug log only, no diagnostic), so exactly one gate rejection is recorded.
        const rejected = h.eventsOf('stream_validation_rejected');
        expect(rejected).toHaveLength(1);
        expect(rejected[0]).toMatchObject({
            payload: {
                kind: 'stream_validation_rejected',
                reason: 'outside_hot_window',
                subject: 'N1',
                ledgerIndex: agreedIndex - 1024 - 1,
            },
        });

        // In-window ingestion advanced the validations-stream heartbeat.
        expect(h.health.snapshot({ observedAt: new Date(), version: 'v' }).validationsStreamLastMsg).not.toBeNull();
    });

    it('a single reporter initializes index progress without persisting an unconfirmed hash', () => {
        const h = dispatchHarness({ validationMaxLedgerLag: 256 });

        // One source is sufficient for the validation window, but never for branch corroboration.
        h.send('N1', capturedLedgerClosed);
        expect(h.facts.filter((f) => f.factType === 'ledger_branch')).toHaveLength(0);
        expect(h.health.snapshot({ observedAt: new Date(), version: 'v' }).ledgerStreamLastMsg).toBeNull();

        // A validation at that agreed index clears the stale cutoff keyed on the initialized watermark.
        h.send('N1', capturedValidation);
        expect(h.facts.filter((f) => f.factType === 'validation')).toHaveLength(1);
    });

    it('retries a corroborated branch after the writer initially rejects queue acceptance', () => {
        const h = dispatchHarness();
        h.send('N1', capturedLedgerClosed);
        h.throwOnTableEnqueue('ledger_branch', ledgerBranchQueueFullError());

        h.clock.ms += 1_000;
        const firstCorroboratedAt = new Date(h.clock.ms);
        h.send('N2', capturedLedgerClosed);
        expect(h.facts.filter((fact) => fact.factType === 'ledger_branch')).toHaveLength(0);
        expect(h.errors).toHaveLength(1);
        expect(h.health.snapshot({ observedAt: new Date(), version: 'v' }).ledgerStreamLastMsg).toBeNull();

        h.clock.ms += 1_000;
        h.send('N3', capturedLedgerClosed);
        expect(h.facts.filter((fact) => fact.factType === 'ledger_branch')).toEqual([
            expect.objectContaining({
                payload: expect.objectContaining({ firstCorroboratedAt }),
            }),
        ]);
        expect(h.health.snapshot({ observedAt: new Date(), version: 'v' }).ledgerStreamLastMsg).not.toBeNull();
    });

    it('feeds accepted clock-safe ledger quorum updates to the agreed ledger state', () => {
        const h = dispatchHarness({ validationMaxLedgerLag: 256 });

        h.send('N1', capturedLedgerClosed);
        expect(h.agreedLedgerReports).toEqual([]);

        h.send('N2', capturedLedgerClosed);
        expect(h.agreedLedgerReports).toEqual([
            { ledgerIndex: capturedLedgerClosed.ledger_index, observedAt: new Date(h.clock.ms) },
        ]);
    });

    it('does not feed rejected ledger messages to the agreed ledger state', () => {
        const h = dispatchHarness({ expectedNetworkId: 0 });

        h.send('N1', { ...capturedLedgerClosed, network_id: 21337 });
        h.send('N1', { ...capturedLedgerClosed, ledger_index: -5 });
        h.send('N1', { ...capturedLedgerClosed, ledger_hash: 'not-a-ledger-hash' });

        expect(h.agreedLedgerReports).toEqual([]);
    });

    it('does not poison a real monotonic agreed ledger state from a one-node startup report', () => {
        const agreedLedger = createAgreedLedgerState();
        const h = dispatchHarness({ agreedLedger, validationMaxLedgerLag: 256 });
        const farFuture = capturedLedgerClosed.ledger_index + 5_000;

        h.send('N1', { ...capturedLedgerClosed, ledger_index: farFuture });
        expect(agreedLedger.currentAgreedLedger()).toBeNull();

        h.send('N2', capturedLedgerClosed);
        expect(agreedLedger.currentAgreedLedger()).toEqual({
            ledgerIndex: capturedLedgerClosed.ledger_index,
            observedAt: new Date(h.clock.ms),
        });
    });

    it('feeds the agreed ledger, not an uncorroborated far-future report, to the agreed ledger state', () => {
        const h = dispatchHarness({ validationMaxLedgerLag: 256 });
        h.send('N1', capturedLedgerClosed);
        h.send('N2', capturedLedgerClosed);
        h.agreedLedgerReports.length = 0;

        const gap = capturedLedgerClosed.ledger_index + 5_000;
        h.send('N1', { ...capturedLedgerClosed, ledger_index: gap });
        expect(h.agreedLedgerReports).toEqual([
            { ledgerIndex: capturedLedgerClosed.ledger_index, observedAt: new Date(h.clock.ms) },
        ]);

        h.agreedLedgerReports.length = 0;
        h.send('N2', { ...capturedLedgerClosed, ledger_index: gap });
        expect(h.agreedLedgerReports).toEqual([{ ledgerIndex: gap, observedAt: new Date(h.clock.ms) }]);
    });

    it('advances the agreed index on a large gap only once a second node corroborates the far index', () => {
        const h = dispatchHarness({ validationMaxLedgerLag: 256 });

        // Both nodes report the index: with two reporters k = 2 and the watermark settles at the agreed index.
        h.send('N1', capturedLedgerClosed);
        h.send('N2', capturedLedgerClosed);
        expect(h.facts.filter((f) => f.factType === 'ledger_branch')).toHaveLength(1);

        // A real stall then jump. The first far-future report is uncorroborated: no ledger fact, and the
        // watermark stays at the agreed index because the far value is only the single highest.
        const gap = capturedLedgerClosed.ledger_index + 5_000;
        h.send('N1', { ...capturedLedgerClosed, ledger_index: gap });
        expect(h.facts.filter((f) => f.factType === 'ledger_branch' && f.payload.ledgerIndex === gap)).toHaveLength(0);

        // The second node corroborates the same far index: k = 2 is met, the far index becomes the second
        // highest, so the watermark advances and the ledger fact is written.
        h.send('N2', { ...capturedLedgerClosed, ledger_index: gap });
        expect(h.facts.filter((f) => f.factType === 'ledger_branch' && f.payload.ledgerIndex === gap)).toHaveLength(1);

        // The watermark advanced past the old index, so a validation back at the old index is now stale.
        h.send('N1', capturedValidation);
        expect(h.facts.filter((f) => f.factType === 'validation')).toHaveLength(0);
    });

    it('warns with the renamed agreed-ledger-index log field when a lone node reports far past it', () => {
        const h = dispatchHarness({ validationMaxLedgerLag: 256 });

        // Initialize the agreed index, then report far past it (beyond the far-future log gap) from the
        // same node.
        h.send('N1', capturedLedgerClosed);
        const agreedIndex = capturedLedgerClosed.ledger_index;
        h.send('N1', { ...capturedLedgerClosed, ledger_index: agreedIndex + 2000 });

        // The far-future warn quotes the pre-report agreed index. The log field is queryable surface, so it
        // is named `agreedLedgerIndex` now, not the old `watermark`.
        const farWarn = h.warns.find((w) => w.data !== undefined && 'index' in w.data);
        expect(farWarn).toBeDefined();
        expect(farWarn?.data).toMatchObject({
            node: 'N1',
            index: agreedIndex + 2000,
            agreedLedgerIndex: agreedIndex,
        });
        expect(farWarn?.data).not.toHaveProperty('watermark');
    });

    it('rejects a fractional or negative ledger index at the parser boundary without advancing the watermark', () => {
        const h = dispatchHarness();

        // Initialize at the real index so a later bad index cannot be confused with first-message init.
        h.send('N1', capturedLedgerClosed);
        expect(h.facts.filter((f) => f.factType === 'ledger_branch')).toHaveLength(0);

        h.send('N1', { ...capturedLedgerClosed, ledger_index: capturedLedgerClosed.ledger_index + 0.5 });
        h.send('N1', { ...capturedLedgerClosed, ledger_index: -5 });

        // A fractional or negative ledger_index is rejected at the parser boundary before the watermark
        // guard sees it, so neither produced a ledger fact and neither advanced the watermark. The reject
        // carries the parser reason keyed on the stream type.
        expect(h.facts.filter((f) => f.factType === 'ledger_branch')).toHaveLength(0);
        const rejected = h.eventsOf('stream_message_rejected');
        expect(rejected).toHaveLength(2);
        expect(rejected[0]).toMatchObject({ payload: { subject: 'ledgerClosed', reason: 'invalid_ledger_index' } });
        expect(rejected[1]).toMatchObject({ payload: { subject: 'ledgerClosed', reason: 'invalid_ledger_index' } });
    });

    it('a wrong-network validation flood does not advance stream freshness', () => {
        const h = dispatchHarness({ expectedNetworkId: 0 });

        // Corroborate an agreed index so the matching-network validation clears the hot-window guard.
        h.send('N1', capturedLedgerClosed);

        // A burst of validations from the wrong network returns connection-level teardown signals with no
        // product or diagnostic facts, so the validations-stream heartbeat must stay null.
        const wrongNetwork = { ...capturedValidation, network_id: 21337 };
        const outcomes = Array.from({ length: 5 }, () => h.send('N1', wrongNetwork));

        expect(outcomes).toEqual(
            Array.from({ length: 5 }, () => ({ kind: 'network-mismatch', actualNetworkId: 21337 })),
        );
        expect(h.facts.filter((f) => f.factType === 'validation')).toHaveLength(0);
        expect(h.eventsOf('stream_message_rejected')).toHaveLength(0);
        expect(h.health.snapshot({ observedAt: new Date(), version: 'v' }).validationsStreamLastMsg).toBeNull();

        // A matching-network validation ingests and does advance freshness, proving the mark works.
        h.send('N1', capturedValidation);
        expect(h.facts.filter((f) => f.factType === 'validation')).toHaveLength(1);
        expect(h.health.snapshot({ observedAt: new Date(), version: 'v' }).validationsStreamLastMsg).not.toBeNull();
    });

    it('a throwing dispatch is caught and logged, and the next message still dispatches', () => {
        const h = dispatchHarness();

        h.throwOnNextEnqueue(new Error('writer queue is full'));
        expect(() => h.send('N1', 'not json {')).not.toThrow();
        expect(h.errors.length).toBeGreaterThan(0);

        h.send('N1', 'not json {');
        expect(h.eventsOf('stream_message_rejected')).toHaveLength(1);
    });

    it('applies a verified manifest only after its fact is accepted by the writer', () => {
        let acceptedManifestPayload: ManifestObservation | null = null;
        const appliedAfterAccepted: ManifestObservation[] = [];
        const signingKeys: SigningKeyResolver & ManifestCacheSink = {
            resolve: () => null,
            applyManifest: (manifest) => {
                if (acceptedManifestPayload !== null) {
                    appliedAfterAccepted.push(manifest);
                }
            },
        };
        const h = dispatchHarness({
            signingKeys,
            onAcceptedFact: (fact) => {
                if (fact.factType === 'manifest') {
                    acceptedManifestPayload = fact.payload.manifest;
                }
            },
        });

        h.send('N1', signedManifest);

        expect(acceptedManifestPayload).not.toBeNull();
        expect(appliedAfterAccepted).toContain(acceptedManifestPayload);
        expect(h.facts.filter((f) => f.factType === 'manifest')).toHaveLength(1);
    });

    it('does not warm the cache when the manifest fact is rejected by writer backpressure', () => {
        let rejectedManifestEnqueue = false;
        const appliedAfterRejected: ManifestObservation[] = [];
        const signingKeys: SigningKeyResolver & ManifestCacheSink = {
            resolve: () => null,
            applyManifest: (manifest) => {
                if (rejectedManifestEnqueue) {
                    appliedAfterRejected.push(manifest);
                }
            },
        };
        const h = dispatchHarness({
            signingKeys,
            onRejectedFact: (fact) => {
                if (fact.factType === 'manifest') {
                    rejectedManifestEnqueue = true;
                }
            },
        });

        h.throwOnTableEnqueue('manifest', manifestQueueFullError());
        expect(() => h.send('N1', signedManifest)).not.toThrow();
        expect(rejectedManifestEnqueue).toBe(true);
        expect(appliedAfterRejected).toEqual([]);
        expect(h.errors.length).toBeGreaterThan(0);
    });

    it('warms the cache for an accepted manifest even when a later fact in the message hits backpressure', () => {
        const applied: ManifestObservation[] = [];
        const signingKeys: SigningKeyResolver & ManifestCacheSink = {
            resolve: () => null,
            applyManifest: (manifest) => {
                applied.push(manifest);
            },
        };
        // The signed blob decodes the server version the fixture declares, so the pre-flag full validation
        // yields a validator_status fact.
        const h = dispatchHarness({
            signingKeys,
            verifyValidation: acceptingVerifierWith({ serverVersion: '1745990418282389504' }),
        });

        // Corroborate an agreed index at the pre-flag index so the hot-window guard admits the validation.
        h.send('N1', { ...capturedLedgerClosed, ledger_index: 255 });

        // A full pre-flag validation carrying the verified manifest blob plus a server_version yields
        // [validation, manifest, validator_status]. The last fact hits a full queue.
        const preFlagValidationWithManifest = {
            ...capturedValidation,
            full: true,
            ledger_index: '255',
            master_key: signedManifestFixture.masterKey,
            validation_public_key: signedManifestFixture.signingKey,
            manifest: signedManifestFixture.manifest,
            server_version: '1745990418282389504',
        };
        h.throwOnTableEnqueue(
            FactType.validatorStatus,
            new WriterQueueFullError({
                factType: FactType.validatorStatus,
                shape: 'changelog',
                queuedFacts: 1,
                maxBufferedFacts: 1,
            }),
        );
        expect(() => h.send('N1', preFlagValidationWithManifest)).not.toThrow();

        // The writer accepted the manifest fact before the later throw, so the cache is warmed.
        expect(h.facts.filter((f) => f.factType === 'validation')).toHaveLength(1);
        expect(h.facts.filter((f) => f.factType === 'manifest')).toHaveLength(1);
        expect(h.facts.filter((f) => f.factType === 'validator_status')).toHaveLength(0);
        expect(applied).toHaveLength(1);
        expect(applied[0]).toMatchObject({
            masterKey: signedManifestFixture.masterKey,
            signingKey: signedManifestFixture.signingKey,
        });
        expect(h.errors.length).toBeGreaterThan(0);
    });

    it('applies a duplicate-carried verified manifest only after its fact is accepted by the writer', () => {
        let acceptedManifestPayload: ManifestObservation | null = null;
        const appliedAfterAccepted: ManifestObservation[] = [];
        const signingKeys: SigningKeyResolver & ManifestCacheSink = {
            resolve: () => null,
            applyManifest: (manifest) => {
                if (acceptedManifestPayload !== null) {
                    appliedAfterAccepted.push(manifest);
                }
            },
        };
        const h = dispatchHarness({
            signingKeys,
            onAcceptedFact: (fact) => {
                if (fact.factType === 'manifest') {
                    acceptedManifestPayload = fact.payload.manifest;
                }
            },
        });

        // Corroborate an agreed index at the validation's ledger so the hot-window guard admits it.
        h.send('N1', capturedLedgerClosed);

        const validationWithoutManifest = {
            ...capturedValidation,
            master_key: signedManifestFixture.signingKey,
            validation_public_key: signedManifestFixture.signingKey,
        };
        const validationWithManifest = { ...validationWithoutManifest, manifest: signedManifestFixture.manifest };
        h.send('N1', validationWithoutManifest);
        expect(h.facts.filter((f) => f.factType === 'validation')).toHaveLength(1);
        expect(h.facts.filter((f) => f.factType === 'manifest')).toHaveLength(0);
        expect(acceptedManifestPayload).toBeNull();

        h.send('N1', validationWithManifest);

        expect(acceptedManifestPayload).not.toBeNull();
        expect(appliedAfterAccepted).toContain(acceptedManifestPayload);
        expect(h.facts.filter((f) => f.factType === 'validation')).toHaveLength(1);
        expect(h.facts.filter((f) => f.factType === 'manifest')).toHaveLength(1);
    });

    it('does not apply a blobless manifest claim after enqueue', () => {
        const applied: ManifestObservation[] = [];
        const signingKeys: SigningKeyResolver & ManifestCacheSink = {
            resolve: () => null,
            applyManifest: (manifest) => {
                applied.push(manifest);
            },
        };
        const h = dispatchHarness({ signingKeys });

        h.send('N1', bloblessManifest);

        const manifestFacts = h.facts.filter(
            (fact): fact is Extract<Fact, { readonly factType: 'manifest' }> => fact.factType === 'manifest',
        );
        expect(manifestFacts).toHaveLength(1);
        expect(manifestFacts[0]?.payload).toMatchObject({
            manifest: { evidence: 'claim' },
            reportingNodePublicKey: 'N1',
        });
        expect(applied).toEqual([]);
    });
});
