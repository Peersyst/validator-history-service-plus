import { describe, expect, it } from '@jest/globals';
import { parseCrawlPeer, parseCrawlResponse, parseCrawlServer } from '../../src/crawl/crawl-response.ts';

describe('parseCrawlResponse', () => {
    it('parses the server block and active peers, coercing string metrics', () => {
        const json = {
            server: {
                pubkey_node: 'nServer',
                complete_ledgers: '100-200',
                server_state: 'full',
                io_latency_ms: '7',
                load_factor_server: '1.5',
                uptime: 3600,
                build_version: '2.0.0',
            },
            overlay: {
                active: [
                    {
                        public_key: 'pPeer',
                        type: 'out',
                        ip: '10.0.0.1',
                        port: 51235,
                        complete_ledgers: '150-200',
                        version: '2.0.0',
                        uptime: 10,
                    },
                ],
            },
        };
        const parsed = parseCrawlResponse(json);
        expect(parsed?.thisNode).toEqual({
            publicKey: 'nServer',
            completeLedgers: '100-200',
            serverState: 'full',
            ioLatencyMs: 7,
            loadFactorServer: 1.5,
            uptimeS: 3600,
            version: '2.0.0',
        });
        expect(parsed?.peers).toHaveLength(1);
        expect(parsed?.peers[0]).toEqual({
            publicKey: 'pPeer',
            type: 'out',
            ip: '10.0.0.1',
            port: 51235,
            completeLedgers: '150-200',
            version: '2.0.0',
            uptimeS: 10,
        });
    });

    it('strips the software-name prefix from server and peer versions, keeping any suffix', () => {
        const json = {
            server: { pubkey_node: 'n', complete_ledgers: '1-2', build_version: 'rippled-3.1.3' },
            overlay: { active: [{ public_key: 'p', version: 'xrpld-2.0.0-rc1' }] },
        };
        const parsed = parseCrawlResponse(json);
        expect(parsed?.thisNode.version).toBe('3.1.3');
        expect(parsed?.peers[0]?.version).toBe('2.0.0-rc1');
    });

    it('returns null when the server pubkey or overlay.active is missing', () => {
        expect(parseCrawlResponse({ overlay: { active: [] } })).toBeNull();
        expect(parseCrawlResponse({ server: { pubkey_node: 'n' } })).toBeNull();
        expect(parseCrawlResponse('nope')).toBeNull();
        expect(parseCrawlResponse(null)).toBeNull();
    });

    it('returns null for a malformed root that is not a JSON object', () => {
        expect(parseCrawlResponse(42)).toBeNull();
        expect(parseCrawlResponse(['not', 'a', 'record'])).toBeNull();
        expect(parseCrawlResponse(undefined)).toBeNull();
    });

    it('returns null when overlay.active is present but not an array', () => {
        // A non-array active (string, object, null) is not a usable overlay, so the crawl is dropped.
        expect(parseCrawlResponse({ server: { pubkey_node: 'n' }, overlay: { active: 'peers' } })).toBeNull();
        expect(parseCrawlResponse({ server: { pubkey_node: 'n' }, overlay: { active: { 0: {} } } })).toBeNull();
        expect(parseCrawlResponse({ server: { pubkey_node: 'n' }, overlay: { active: null } })).toBeNull();
    });

    it('returns null when the server block parses to no usable node (missing pubkey_node)', () => {
        // overlay.active is a valid array, but the server block has no string pubkey_node, so
        // parseCrawlServer returns null and the whole crawl is treated as unusable.
        expect(parseCrawlResponse({ server: {}, overlay: { active: [] } })).toBeNull();
        expect(parseCrawlResponse({ server: { pubkey_node: 123 }, overlay: { active: [] } })).toBeNull();
    });
});

describe('parseCrawlServer', () => {
    it('maps fields and coerces string metrics, stripping the version prefix', () => {
        expect(
            parseCrawlServer({
                pubkey_node: 'nServer',
                complete_ledgers: '100-200',
                server_state: 'full',
                io_latency_ms: '7',
                load_factor_server: '1.5',
                uptime: 3600,
                build_version: 'rippled-2.0.0',
            }),
        ).toEqual({
            publicKey: 'nServer',
            completeLedgers: '100-200',
            serverState: 'full',
            ioLatencyMs: 7,
            loadFactorServer: 1.5,
            uptimeS: 3600,
            version: '2.0.0',
        });
    });

    it('defaults absent optional fields to null', () => {
        expect(parseCrawlServer({ pubkey_node: 'n' })).toEqual({
            publicKey: 'n',
            completeLedgers: null,
            serverState: null,
            ioLatencyMs: null,
            loadFactorServer: null,
            uptimeS: null,
            version: null,
        });
    });

    it('returns null when pubkey_node is missing or not a string', () => {
        expect(parseCrawlServer({})).toBeNull();
        expect(parseCrawlServer({ pubkey_node: 123 })).toBeNull();
    });
});

describe('parseCrawlPeer', () => {
    it('maps fields and coerces string metrics, stripping the version prefix', () => {
        expect(
            parseCrawlPeer({
                public_key: 'pPeer',
                type: 'out',
                ip: '10.0.0.1',
                port: 51235,
                complete_ledgers: '150-200',
                version: 'xrpld-2.0.0-rc1',
                uptime: 10,
            }),
        ).toEqual({
            publicKey: 'pPeer',
            type: 'out',
            ip: '10.0.0.1',
            port: 51235,
            completeLedgers: '150-200',
            version: '2.0.0-rc1',
            uptimeS: 10,
        });
    });

    it('discards non-integer or non-numeric advertised ports', () => {
        expect(parseCrawlPeer({ public_key: 'p', port: '51235' })?.port).toBeNull();
        expect(parseCrawlPeer({ public_key: 'p', port: 51235.5 })?.port).toBeNull();
        expect(parseCrawlPeer({ public_key: 'p', port: 0 })?.port).toBeNull();
        expect(parseCrawlPeer({ public_key: 'p', port: 65536 })?.port).toBeNull();
    });

    it('defaults absent optional fields to null', () => {
        expect(parseCrawlPeer({ public_key: 'p' })).toEqual({
            publicKey: 'p',
            type: null,
            ip: null,
            port: null,
            completeLedgers: null,
            version: null,
            uptimeS: null,
        });
    });

    it('returns null when the entry is not a record or has no string public_key', () => {
        expect(parseCrawlPeer('nope')).toBeNull();
        expect(parseCrawlPeer(null)).toBeNull();
        expect(parseCrawlPeer({})).toBeNull();
        expect(parseCrawlPeer({ public_key: 42 })).toBeNull();
    });
});
