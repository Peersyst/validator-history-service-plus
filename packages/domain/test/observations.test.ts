import { describe, expect, it } from '@jest/globals';
import {
    keepEarliestFirstSeenByKey,
    parseNodeConnectionSessionId,
    parseNodePublicKey,
    parseManifestSequence,
    parseValidatorMasterPublicKey,
    Result,
    type ManifestObservation,
    type NodeConnectionSessionClose,
    type NodeConnectionSessionStart,
    type ObserverStatusObservation,
} from '../src/index.ts';

function unwrap<Value, Error>(result: Result<Value, Error>): Value {
    if (Result.isError(result)) {
        throw result.error;
    }
    return result.value;
}

describe('keepEarliestFirstSeenByKey', () => {
    it('keeps one identity per key using the earliest first_seen', () => {
        const anchors = keepEarliestFirstSeenByKey(
            [
                { masterKey: 'V1', firstSeen: new Date('2026-01-01T00:00:03.000Z') },
                { masterKey: 'V1', firstSeen: new Date('2026-01-01T00:00:02.000Z') },
                { masterKey: 'V2', firstSeen: new Date('2026-01-01T00:00:04.000Z') },
            ],
            (identity) => identity.masterKey,
        );

        expect(anchors).toEqual([
            { masterKey: 'V1', firstSeen: new Date('2026-01-01T00:00:02.000Z') },
            { masterKey: 'V2', firstSeen: new Date('2026-01-01T00:00:04.000Z') },
        ]);
    });
});

describe('stream observation types', () => {
    const masterKey = unwrap(parseValidatorMasterPublicKey('nHUZefPLZQ7aAhDJqyAHVoG98Ss1eobdkFRGX6tUiQyWhEuYh5Sf'));
    const nodeKey = unwrap(parseNodePublicKey(Buffer.from(new Uint8Array(33).fill(2)).toString('base64')));

    it('constructs a manifest observation, storing a revocation with a null signing key', () => {
        const manifest: ManifestObservation = {
            masterKey,
            seq: unwrap(parseManifestSequence(0xffffffff)),
            observedAt: new Date('2026-01-01T00:00:00.000Z'),
            signingKey: null,
            domain: null,
            revoked: true,
        };

        expect(manifest.revoked).toBe(true);
        expect(manifest.signingKey).toBeNull();
    });

    it('constructs an observer status observation with null stream freshness before first messages', () => {
        const status: ObserverStatusObservation = {
            observedAt: new Date('2026-01-01T00:00:00.000Z'),
            connectedNodes: 0,
            ledgerStreamLastMsg: null,
            validationsStreamLastMsg: null,
            manifestsStreamLastMsg: null,
            version: '0.0.0',
        };

        expect(status.connectedNodes).toBe(0);
        expect(status.ledgerStreamLastMsg).toBeNull();
    });

    it('constructs session lifecycle values keyed by node public key and session id', () => {
        const start: NodeConnectionSessionStart = {
            nodePublicKey: nodeKey,
            endpointUrl: 'wss://198.51.100.7:51233',
            openedAt: new Date('2026-01-01T00:00:00.000Z'),
        };
        const close: NodeConnectionSessionClose = {
            sessionId: unwrap(parseNodeConnectionSessionId(7)),
            closedAt: new Date('2026-01-01T00:01:00.000Z'),
            reason: 'observer_restart',
            closeCode: null,
        };

        expect(start.endpointUrl).toBe('wss://198.51.100.7:51233');
        expect(close.reason).toBe('observer_restart');
    });
});
