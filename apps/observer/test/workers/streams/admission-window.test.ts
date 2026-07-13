import { describe, expect, it } from '@jest/globals';
import { parseLedgerHash, parseLedgerIndex, Result, type NodePublicKey } from '@vhs-plus/domain';
import { parseStreamMessage } from '@vhs-plus/xrpl';
import { streamMessageToFacts, type ValidationVerifier } from '../../../src/workers/streams/facts.ts';
import { createValidationDeduper } from '../../../src/workers/streams/deduper.ts';
import { createLedgerQuorum, VALIDATION_AHEAD_SLACK_LEDGERS } from '../../../src/workers/streams/ledger-quorum.ts';
import type { ManifestBackfill } from '../../../src/workers/streams/identity.ts';
import { SigningKeyResolverCache } from '../../../src/workers/identity/signing-key.ts';
import { silentLogger } from '../../support/logger.ts';

// The validation admission decision has two deliberate implementations: the converter pre-filter in
// facts.ts (isStaleValidationLedger / isFarFutureValidationLedger, using validationMaxLedgerLag and
// VALIDATION_AHEAD_SLACK_LEDGERS) and the partition-protection backstop admitValidation in
// ledger-quorum.ts (using hotWindowLedgers and the same slack constant). A boot-time config rule
// (validationMaxLedgerLag <= hotWindowLedgers) keeps them consistent. This test sweeps ledger indexes
// across both boundaries and asserts the converter admits a SUBSET of what the gate admits, so the gate
// can never reject something the converter already let through.

const arrivalTime = new Date('2026-07-01T21:00:00.000Z');

// A captured validation reused from a real public node, with the ledger index rewritten per sweep step.
// Its signing mapping is seeded below as verified evidence, so an admitted index yields a validation fact.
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

// No signed blob travels in the fixture, so verification is stubbed to accept: this test measures the
// admission pre-filter, not signature crypto (exercised in packages/xrpl).
const acceptingVerifier: ValidationVerifier = (raw) =>
    Result.ok({
        signingPublicKey: raw.validationPublicKey,
        ledgerIndex: raw.ledgerIndex,
        ledgerHash: raw.ledgerHash.toUpperCase(),
        full: raw.full,
        signingTime: 836253972,
        amendments: null,
        serverVersion: null,
    });

const signingKeys = new SigningKeyResolverCache();
signingKeys.seed([
    {
        signingKey: capturedValidation.validation_public_key,
        masterKey: capturedValidation.master_key,
        seq: 2,
        domain: null,
        revoked: false,
        manifestHex: 'AA',
    },
]);
const acceptingBackfill: ManifestBackfill = { enqueue: () => true };

// Admission per the real converter: an admitted index produces a validation fact; a stale or far-future
// index is pre-filtered to no facts.
function converterAdmits(ledgerIndex: number, agreedLedgerIndex: number, validationMaxLedgerLag: number): boolean {
    const result = parseStreamMessage({ ...capturedValidation, ledger_index: String(ledgerIndex) });
    if (result.kind !== 'message' || result.message.type === 'ledger') {
        throw new Error(`expected a stream message, got ${result.kind}`);
    }
    const facts = streamMessageToFacts({
        message: result.message,
        node: 'N1' as NodePublicKey,
        arrivalTime,
        deduper: createValidationDeduper(),
        logger: silentLogger,
        expectedNetworkId: 0,
        agreedLedgerIndex,
        validationMaxLedgerLag,
        signingKeys,
        manifestBackfill: acceptingBackfill,
        verifyValidation: acceptingVerifier,
    });
    return facts.some((fact) => fact.table === 'validation');
}

// Admission per the real partition-protection gate. One report pins the agreed index (k = 1).
function gateAdmits(ledgerIndex: number, agreedLedgerIndex: number, hotWindowLedgers: number): boolean {
    const quorum = createLedgerQuorum({ hotWindowLedgers });
    const parsedIndex = parseLedgerIndex(agreedLedgerIndex);
    const parsedHash = parseLedgerHash(capturedValidation.ledger_hash);
    if (Result.isError(parsedIndex)) {
        throw parsedIndex.error;
    }
    if (Result.isError(parsedHash)) {
        throw parsedHash.error;
    }
    quorum.report('N1' as NodePublicKey, {
        ledgerIndex: parsedIndex.value,
        ledgerHash: parsedHash.value,
        closeTime: new Date('2026-07-01T00:00:00.000Z'),
        txnCount: 1,
        observedAt: new Date('2026-07-01T00:00:00.000Z'),
    });
    return quorum.admitValidation(ledgerIndex) === 'admitted';
}

const AGREED = 100_000;

// Legal pairs under the config rule validationMaxLedgerLag <= hotWindowLedgers, including the
// equal boundary where the two admission windows coincide.
const legalPairs: ReadonlyArray<{ readonly lag: number; readonly hotWindow: number }> = [
    { lag: 1, hotWindow: 1 },
    { lag: 16, hotWindow: 16 },
    { lag: 256, hotWindow: 256 },
    { lag: 64, hotWindow: 256 },
    { lag: 1, hotWindow: 512 },
    { lag: 512, hotWindow: 512 },
];

describe('validation admission window', () => {
    it.each(legalPairs)(
        'converter pre-filter admits a subset of admitValidation (lag=$lag, hotWindow=$hotWindow)',
        ({ lag, hotWindow }) => {
            expect(lag).toBeLessThanOrEqual(hotWindow); // the config rule this sweep assumes

            // Sweep well past both lower boundaries (agreed - hotWindow, agreed - lag) and the shared
            // upper boundary (agreed + slack).
            const lowest = AGREED - hotWindow - VALIDATION_AHEAD_SLACK_LEDGERS - 4;
            const highest = AGREED + VALIDATION_AHEAD_SLACK_LEDGERS + 4;

            let converterAdmitted = 0;
            let gateAdmitted = 0;
            for (let ledgerIndex = lowest; ledgerIndex <= highest; ledgerIndex++) {
                const converter = converterAdmits(ledgerIndex, AGREED, lag);
                const gate = gateAdmits(ledgerIndex, AGREED, hotWindow);
                if (converter) {
                    converterAdmitted++;
                    // The subset guarantee: nothing the converter admits is outside the gate's window.
                    expect(gate).toBe(true);
                }
                if (gate) {
                    gateAdmitted++;
                }
            }

            // Both windows are non-empty, and the converter's is never wider than the gate's.
            expect(converterAdmitted).toBeGreaterThan(0);
            expect(converterAdmitted).toBeLessThanOrEqual(gateAdmitted);
            // When lag == hotWindow the two windows coincide exactly.
            if (lag === hotWindow) {
                expect(converterAdmitted).toBe(gateAdmitted);
            }
        },
    );
});
