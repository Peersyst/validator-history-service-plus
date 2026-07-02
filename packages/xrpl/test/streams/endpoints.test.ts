import { describe, expect, it } from '@jest/globals';
import { candidateStreamUrls } from '../../src/streams/endpoints.ts';

describe('candidateStreamUrls', () => {
    it('fans out ports then protocols for one IPv4 candidate', () => {
        const urls = candidateStreamUrls('203.0.113.7', { protocols: ['wss', 'ws'], ports: [443, 51233] });

        expect(urls).toEqual([
            'wss://203.0.113.7:443',
            'ws://203.0.113.7:443',
            'wss://203.0.113.7:51233',
            'ws://203.0.113.7:51233',
        ]);
    });

    it('brackets IPv6 literals', () => {
        const urls = candidateStreamUrls('2001:db8::7', { protocols: ['wss'], ports: [443] });

        expect(urls).toEqual(['wss://[2001:db8::7]:443']);
    });
});
