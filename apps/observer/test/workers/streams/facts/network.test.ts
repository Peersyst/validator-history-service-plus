import { describe, expect, it } from '@jest/globals';
import { createValidationDeduper } from '../../../../src/workers/streams/deduper.ts';
import {
    capturedLedgerClosed,
    capturedValidation,
    convert,
    convertLedger,
    documentedShapeManifest,
    withoutNetworkId,
} from './support.ts';

describe('stream fact network filtering', () => {
    it('rejects stream messages for another network when network_id is present', () => {
        const validation = convert({ ...capturedValidation, network_id: 1 }, createValidationDeduper(), {
            expectedNetworkId: 0,
        });
        expect(validation.facts[0]).toMatchObject({
            factType: 'collector_event',
            payload: { kind: 'stream_message_rejected', subject: 'validationReceived', reason: 'network_id_mismatch' },
        });

        const ledger = convertLedger({ ...capturedLedgerClosed, network_id: 1 }, 0);
        expect(ledger.result).toMatchObject({
            kind: 'rejected',
            fact: {
                factType: 'collector_event',
                payload: { kind: 'stream_message_rejected', subject: 'ledgerClosed', reason: 'network_id_mismatch' },
            },
        });
    });

    it('accepts validation, ledger, and manifest messages when network_id is missing', () => {
        const validation = convert(withoutNetworkId(capturedValidation), createValidationDeduper(), {
            expectedNetworkId: 0,
        });
        expect(validation.facts[0]).toMatchObject({ factType: 'validation' });

        const ledger = convertLedger(withoutNetworkId(capturedLedgerClosed), 0);
        expect(ledger.result).toMatchObject({ kind: 'close' });

        const manifest = convert(documentedShapeManifest, createValidationDeduper(), { expectedNetworkId: 0 });
        expect(manifest.facts[0]).toMatchObject({ factType: 'manifest' });
    });
});
