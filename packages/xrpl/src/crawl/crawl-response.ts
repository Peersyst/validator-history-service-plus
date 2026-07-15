import {
    asRecord,
    toNonNegativeSafeIntegerNumberOrNull,
    toPortOrNull,
    toStringArrayOrNull,
    toStringOrNull,
} from '../value-parsers.ts';
import type { CrawlPeer, CrawlServer, RawCrawl, StreamEndpointAdvertisement } from './types.ts';
import { normalizeVersion } from './version.ts';

/**
 * Parse the `server` block of a `/crawl` body into this observer's own node facts. Returns null when
 * `pubkey_node` is absent or not a string, which the caller treats as "no usable crawl". The build
 * version is stripped of its software-name prefix (rippled-/xrpld-) onto the bare version number.
 * Network ID and directly advertised WebSocket ports are parsed without affecting crawl usability.
 */
export function parseCrawlServer(server: Record<string, unknown>): CrawlServer | null {
    const publicKey = toStringOrNull(server.pubkey_node);
    if (publicKey === null) {
        return null;
    }
    return {
        publicKey,
        completeLedgers: toStringOrNull(server.complete_ledgers),
        serverState: toStringOrNull(server.server_state),
        version: normalizeVersion(toStringOrNull(server.build_version)),
        networkId: toNonNegativeSafeIntegerNumberOrNull(server.network_id),
        advertisedEndpoints: parseStreamEndpointAdvertisements(server.ports),
    };
}

function parseStreamEndpointAdvertisements(value: unknown): readonly StreamEndpointAdvertisement[] {
    if (!Array.isArray(value)) {
        return [];
    }

    const advertisements = new Map<string, StreamEndpointAdvertisement>();
    for (const entry of value) {
        const descriptor = asRecord(entry);
        if (descriptor === null) {
            continue;
        }
        const port = toPortOrNull(descriptor.port);
        const protocols = toStringArrayOrNull(descriptor.protocol);
        if (port === null || protocols === null) {
            continue;
        }
        for (const protocol of protocols) {
            const scheme = streamScheme(protocol);
            if (scheme !== null) {
                advertisements.set(`${scheme}:${port}`, { scheme, port });
            }
        }
    }
    return [...advertisements.values()];
}

function streamScheme(protocol: string): StreamEndpointAdvertisement['scheme'] | null {
    switch (protocol) {
        case 'ws':
        case 'ws2':
            return 'ws';
        case 'wss':
        case 'wss2':
            return 'wss';
        default:
            return null;
    }
}

/**
 * Parse one `overlay.active` entry into a peer fact. Returns null when the entry is not a record or
 * has no string `public_key`, so the caller skips that peer instead of failing the whole crawl.
 */
export function parseCrawlPeer(entry: unknown): CrawlPeer | null {
    const peer = asRecord(entry);
    const publicKey = peer === null ? null : toStringOrNull(peer.public_key);
    if (peer === null || publicKey === null) {
        return null;
    }
    return {
        publicKey,
        ip: toStringOrNull(peer.ip),
        port: toPortOrNull(peer.port),
        completeLedgers: toStringOrNull(peer.complete_ledgers),
        version: normalizeVersion(toStringOrNull(peer.version)),
    };
}

/**
 * Parse a raw `/crawl` JSON body into a typed crawl. Returns null when the response is not a usable
 * crawl (missing server pubkey or overlay.active), mirroring VHS treating that as "no crawl". The
 * server block and each active peer are mapped by parseCrawlServer and parseCrawlPeer, and peers
 * that fail to parse are skipped rather than failing the crawl.
 */
export function parseCrawlResponse(json: unknown): RawCrawl | null {
    const root = asRecord(json);
    if (root === null) {
        return null;
    }
    const server = asRecord(root.server);
    const overlay = asRecord(root.overlay);
    const active = overlay?.active;
    if (server === null || !Array.isArray(active)) {
        return null;
    }
    const thisNode = parseCrawlServer(server);
    if (thisNode === null) {
        return null;
    }

    const peers: CrawlPeer[] = [];
    for (const entry of active) {
        const peer = parseCrawlPeer(entry);
        if (peer !== null) {
            peers.push(peer);
        }
    }

    return { thisNode, peers };
}
