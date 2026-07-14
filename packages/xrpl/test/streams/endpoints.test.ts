import { describe, expect, it } from '@jest/globals';
import { candidateStreamUrls } from '../../src/streams/endpoints.ts';

describe('candidateStreamUrls', () => {
    it('fans out ports then protocols for one IPv4 candidate', () => {
        const urls = candidateStreamUrls('8.8.8.8', { protocols: ['wss', 'ws'], ports: [443, 51233] });

        expect(urls).toEqual(['wss://8.8.8.8:443', 'ws://8.8.8.8:443', 'wss://8.8.8.8:51233', 'ws://8.8.8.8:51233']);
    });

    it('brackets IPv6 literals', () => {
        const urls = candidateStreamUrls('2606:4700:4700::1111', { protocols: ['wss'], ports: [443] });

        expect(urls).toEqual(['wss://[2606:4700:4700::1111]:443']);
    });

    it('puts direct advertisements first, preserves their order, and collapses exact duplicates', () => {
        const urls = candidateStreamUrls('8.8.8.8', { protocols: ['wss', 'ws'], ports: [443, 51233] }, [
            { scheme: 'ws', port: 6006 },
            { scheme: 'wss', port: 443 },
            { scheme: 'ws', port: 6006 },
        ]);

        expect(urls).toEqual([
            'ws://8.8.8.8:6006',
            'wss://8.8.8.8:443',
            'ws://8.8.8.8:443',
            'wss://8.8.8.8:51233',
            'ws://8.8.8.8:51233',
        ]);
    });

    it('excludes advertised protocols that are not enabled', () => {
        const urls = candidateStreamUrls('8.8.8.8', { protocols: ['wss'], ports: [443] }, [
            { scheme: 'ws', port: 6006 },
            { scheme: 'wss', port: 8443 },
        ]);

        expect(urls).toEqual(['wss://8.8.8.8:8443', 'wss://8.8.8.8:443']);
    });

    it('returns no candidates for non-public, benchmarking, or garbage input', () => {
        const defaults = { protocols: ['wss', 'ws'] as const, ports: [443, 51233] };

        expect(candidateStreamUrls('192.168.1.10', defaults)).toEqual([]); // private
        expect(candidateStreamUrls('127.0.0.1', defaults)).toEqual([]); // loopback
        expect(candidateStreamUrls('198.18.0.1', defaults)).toEqual([]); // benchmarking
        expect(candidateStreamUrls('not-an-ip', defaults)).toEqual([]); // unparseable
        expect(candidateStreamUrls('', defaults)).toEqual([]); // empty
    });
});
