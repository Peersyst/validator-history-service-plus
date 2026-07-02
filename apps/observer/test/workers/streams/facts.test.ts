import { describe, expect, it } from '@jest/globals';
import { parseStreamMessage, type XrplStreamMessage } from '@vhs-plus/xrpl';
import type { Logger, LogFields } from '../../../src/runtime/logger.ts';
import { streamMessageToFacts } from '../../../src/workers/streams/facts.ts';
import { createValidationDeduper } from '../../../src/workers/streams/deduper.ts';

// Captured payloads from a real public XRPL node (wss://xrplcluster.com, 2026-07-01). The manifest
// is a documented-shape fixture (none arrived during capture) reusing captured validator keys.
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

const documentedShapeManifest = {
    type: 'manifestReceived',
    master_key: 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf',
    seq: 2,
    signing_key: 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc',
    domain: 'example.com',
} as const;

const arrivalTime = new Date('2026-07-01T21:00:00.000Z');

function parsed(json: unknown): XrplStreamMessage {
    const result = parseStreamMessage(json);
    if (result.kind !== 'message') {
        throw new Error(`expected a stream message, got ${result.kind}`);
    }
    return result.message;
}

function recordingLogger(): { logger: Logger; warns: LogFields[] } {
    const warns: LogFields[] = [];
    return {
        logger: {
            debug() {},
            info() {},
            warn(fields) {
                warns.push(fields);
            },
            error() {},
        },
        warns,
    };
}

function convert(
    json: unknown,
    deduper = createValidationDeduper(),
    filters: {
        readonly expectedNetworkId?: number | null;
        readonly latestLedgerIndex?: number | null;
        readonly validationMaxLedgerLag?: number | null;
    } = {},
) {
    const logs = recordingLogger();
    const facts = streamMessageToFacts({
        message: parsed(json),
        arrivalTime,
        deduper,
        logger: logs.logger,
        ...filters,
    });
    return { facts, warns: logs.warns, deduper };
}

describe('streamMessageToFacts', () => {
    it('converts a captured validation into one fact with callback-stamped arrival time', () => {
        const { facts } = convert(capturedValidation);

        expect(facts).toHaveLength(1);
        expect(facts[0]).toMatchObject({
            table: 'validation',
            payload: {
                validatorMasterKey: 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf',
                ledgerIndex: 105308231,
                ledgerHash: 'D382A045346FC1BA91E0D7DECFA5B0FA5D6B7B024BEAC2F64931C57014E4F01E',
                status: 'partial',
                signingTime: new Date('2026-07-01T20:46:12.000Z'),
                arrivalTime,
            },
        });
        // The transient validation public key is dedup input only and is never persisted.
        expect(facts[0] !== undefined && 'validationPublicKey' in facts[0].payload).toBe(false);
    });

    it('suppresses duplicates through the deduper, keeping the first arrival only', () => {
        const deduper = createValidationDeduper();
        const first = convert(capturedValidation, deduper);
        const second = convert(capturedValidation, deduper);

        expect(first.facts).toHaveLength(1);
        expect(second.facts).toHaveLength(0);
    });

    it('rejects a validation without a master key as a log plus collector event', () => {
        const withoutMasterKey: Record<string, unknown> = { ...capturedValidation };
        delete withoutMasterKey.master_key;

        const { facts, warns } = convert(withoutMasterKey);

        expect(facts).toHaveLength(1);
        expect(facts[0]).toMatchObject({
            table: 'collector_event',
            payload: { kind: 'stream_message_rejected', subject: 'validationReceived', reason: 'missing_master_key' },
        });
        expect(warns).toHaveLength(1);
    });

    it('rejects a validation with an invalid master key without burning the dedup key', () => {
        const deduper = createValidationDeduper();
        const bad = convert({ ...capturedValidation, master_key: 'not-a-key' }, deduper);
        expect(bad.facts[0]).toMatchObject({
            table: 'collector_event',
            payload: { kind: 'stream_message_rejected', reason: 'invalid_master_key' },
        });

        // A valid copy of the same validation from another node is still recorded.
        const good = convert(capturedValidation, deduper);
        expect(good.facts[0]).toMatchObject({ table: 'validation' });
    });

    it('rejects stream messages for another network when network_id is present', () => {
        const validation = convert({ ...capturedValidation, network_id: 1 }, createValidationDeduper(), {
            expectedNetworkId: 0,
        });
        expect(validation.facts[0]).toMatchObject({
            table: 'collector_event',
            payload: { kind: 'stream_message_rejected', subject: 'validationReceived', reason: 'network_id_mismatch' },
        });

        const ledger = convert({ ...capturedLedgerClosed, network_id: 1 }, createValidationDeduper(), {
            expectedNetworkId: 0,
        });
        expect(ledger.facts[0]).toMatchObject({
            table: 'collector_event',
            payload: { kind: 'stream_message_rejected', subject: 'ledgerClosed', reason: 'network_id_mismatch' },
        });
    });

    it('ignores stale validations behind the latest observed ledger window', () => {
        const stale = convert({ ...capturedValidation, ledger_index: '105307000' }, createValidationDeduper(), {
            latestLedgerIndex: 105308231,
            validationMaxLedgerLag: 256,
        });
        expect(stale.facts).toEqual([]);
        expect(stale.warns).toEqual([]);

        const current = convert(capturedValidation, createValidationDeduper(), {
            latestLedgerIndex: 105308231,
            validationMaxLedgerLag: 256,
        });
        expect(current.facts[0]).toMatchObject({ table: 'validation' });
    });

    it('uppercases a lowercase ledger hash before validation and persistence', () => {
        const lowercase = { ...capturedValidation, ledger_hash: capturedValidation.ledger_hash.toLowerCase() };

        const { facts } = convert(lowercase);

        expect(facts[0]).toMatchObject({
            table: 'validation',
            payload: { ledgerHash: capturedValidation.ledger_hash },
        });
    });

    it('converts a captured ledger close, ignoring fee and reserve fields', () => {
        const { facts } = convert(capturedLedgerClosed);

        expect(facts).toHaveLength(1);
        expect(facts[0]).toMatchObject({
            table: 'ledger',
            payload: {
                ledgerIndex: 105308231,
                closeTime: new Date('2026-07-01T20:46:11.000Z'),
                ledgerHash: 'D382A045346FC1BA91E0D7DECFA5B0FA5D6B7B024BEAC2F64931C57014E4F01E',
                txnCount: 31,
            },
        });
        expect(facts[0] !== undefined && 'feeBase' in facts[0].payload).toBe(false);
        expect(facts[0] !== undefined && 'reserveBase' in facts[0].payload).toBe(false);
    });

    it('dedups a lowercase hash copy against its uppercase original', () => {
        const deduper = createValidationDeduper();
        const lowercase = { ...capturedValidation, ledger_hash: capturedValidation.ledger_hash.toLowerCase() };

        const first = convert(lowercase, deduper);
        const second = convert(capturedValidation, deduper);

        expect(first.facts).toHaveLength(1);
        expect(second.facts).toHaveLength(0);
    });

    it('converts a manifest into a changelog fact even though domain verification is skipped', () => {
        const { facts } = convert(documentedShapeManifest);

        expect(facts).toHaveLength(1);
        expect(facts[0]).toMatchObject({
            table: 'manifest',
            payload: {
                masterKey: 'nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf',
                seq: 2,
                observedAt: arrivalTime,
                signingKey: 'n9JqfkBDaNkid4t6uiKnJ7bLcTsQNgx5UyYkFeGpFQk6p8zCyJEc',
                domain: 'example.com',
                revoked: false,
            },
        });
    });

    it('stores a revocation manifest with a null signing key', () => {
        const revocation = {
            type: 'manifestReceived',
            master_key: documentedShapeManifest.master_key,
            seq: 4294967295,
        };

        const { facts } = convert(revocation);

        expect(facts[0]).toMatchObject({
            table: 'manifest',
            payload: { seq: 4294967295, signingKey: null, revoked: true },
        });
    });

    it('rejects a malformed manifest as a log plus collector event with a stable reason', () => {
        const missingSigningKey = { type: 'manifestReceived', master_key: documentedShapeManifest.master_key, seq: 3 };

        const { facts, warns } = convert(missingSigningKey);

        expect(facts[0]).toMatchObject({
            table: 'collector_event',
            payload: { kind: 'stream_message_rejected', subject: 'manifestReceived', reason: 'invalid_manifest' },
        });
        expect(warns).toHaveLength(1);
    });

    it('never emits validator_status or amendment_vote facts', () => {
        const withBallot = {
            ...capturedValidation,
            amendments: ['0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF'],
            base_fee: 10,
            reserve_base: 1000000,
            reserve_inc: 200000,
            server_version: '1745990418282389504',
        };

        const { facts } = convert(withBallot);

        expect(facts.map((f) => f.table)).toEqual(['validation']);
    });
});
