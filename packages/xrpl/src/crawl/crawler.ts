import { observationProvenanceReplaces } from '@vhs-plus/domain';
import type {
    CrawlIncompleteReason,
    CrawlResult,
    NodeObservation,
    NodePeerListingSnapshot,
    NodePublicKey,
} from '@vhs-plus/domain';
import { isPublicIp, normalizeIpv4MappedAddress } from '../ip.ts';
import { ledgerInRange, parseCompleteLedgers } from './ledger-range.ts';
import { createSemaphore } from './semaphore.ts';
import type {
    CrawlData,
    CrawlDeps,
    CrawlPeer,
    CrawlSeed,
    CrawlServer,
    DirectEndpoint,
    RawCrawl,
    StreamEndpointAdvertisement,
    StreamEndpointCandidate,
} from './types.ts';

type SeedStatus = 'reached' | CrawlIncompleteReason;
type Endpoint = { readonly host: string; readonly port: number };
type VisitOrigin = 'seed' | 'peer';

/**
 * Recursively walk `/crawl` from the seeds. Cycle prevention is by normalized key. Out-of-range and
 * unknown-coverage peers remain in `peerListings` but are excluded from node discovery observations and
 * recursion. Each node is deduped to one observation (direct-fetch data beats a peer listing) stamped
 * with its own fetch time and a `direct` flag.
 * Concurrent fetches are bounded by `concurrency`.
 */
export async function crawl(seeds: readonly CrawlSeed[], deps: CrawlDeps): Promise<CrawlData> {
    const seen = new Set<string>(); // normalized keys whose own /crawl was fetched and verified
    const scheduledEndpoints = new Set<string>();
    const observations = new Map<string, NodeObservation>();
    const peerListings = new Map<string, NodePeerListingSnapshot>();
    const streamCandidates = new Map<string, StreamEndpointCandidate>();
    // Direct, probeable endpoints: only nodes the observer reached first-hand at a public IP, keyed by
    // node public key. A listed second-hand peer never lands here.
    const directEndpoints = new Map<string, DirectEndpoint>();
    const semaphore = createSemaphore(deps.concurrency);
    let failedFetches = 0;

    // Keep one preferred public IP per node key: a direct crawl IP wins over a listed IP, and the
    // latest sighting wins within the same source strength. Configured seed hosts never become
    // candidates by themselves. Only crawl-discovered public IPs do.
    const recordCandidate = (
        key: NodePublicKey,
        ip: string,
        source: StreamEndpointCandidate['source'],
        advertisedEndpoints: readonly StreamEndpointAdvertisement[] = [],
    ): void => {
        const existing = streamCandidates.get(key);
        if (
            existing !== undefined &&
            !observationProvenanceReplaces({ direct: existing.source === 'direct' }, { direct: source === 'direct' })
        ) {
            return;
        }
        streamCandidates.set(
            key,
            source === 'direct' && advertisedEndpoints.length > 0
                ? { nodePublicKey: key, ip, source, advertisedEndpoints }
                : { nodePublicKey: key, ip, source },
        );
    };

    // Record a direct endpoint for a first-hand-reached node at a public IP. A direct fetch is
    // authoritative, so a re-sighting overwrites. `peerPort` is the `/crawl` peer port that answered.
    const recordDirectEndpoint = (key: NodePublicKey, ip: string, peerPort: number): void => {
        directEndpoints.set(key, { nodePublicKey: key, ip, peerPort });
    };

    // Record this node's own server block. A direct fetch always wins, so it overwrites any prior listing.
    const recordDirect = (key: NodePublicKey, server: CrawlServer, at: Date): void => {
        observations.set(key, {
            nodePublicKey: key,
            observedAt: at,
            direct: true,
            serverState: server.serverState,
            version: server.version,
            ...coverageOf(server.completeLedgers),
        });
    };

    // Record a peer we only saw listed, unless a direct fetch or earlier listing already covered the key.
    const recordListed = (key: NodePublicKey, peer: CrawlPeer, at: Date): void => {
        if (observations.has(key)) {
            return;
        }
        observations.set(key, {
            nodePublicKey: key,
            observedAt: at,
            direct: false,
            serverState: null,
            version: peer.version,
            ...coverageOf(peer.completeLedgers),
        });
    };

    // Decide whether to recurse into a peer, returning its endpoint once (deduped) or null to skip it.
    const scheduleVisit = (key: NodePublicKey, peer: CrawlPeer): Endpoint | null => {
        if (seen.has(key)) {
            return null;
        }
        const endpoint = reachableEndpoint(peer);
        if (endpoint === null) {
            return null;
        }
        const endpointKey = `${endpoint.host}:${endpoint.port}`;
        if (scheduledEndpoints.has(endpointKey)) {
            return null;
        }
        scheduledEndpoints.add(endpointKey);
        return endpoint;
    };

    // Scan a node's peers: record each in-range peer as a listing and return the reachable, deduped
    // endpoints to recurse into. Out-of-range peers are excluded entirely (not recorded, not recursed).
    const scanPeers = (node: RawCrawl, at: Date): Endpoint[] => {
        const children: Endpoint[] = [];
        for (const peer of node.peers) {
            const peerKey = deps.normalizeKey(peer.publicKey);
            if (peerKey === null) {
                continue;
            }
            if (!ledgerInRange(node.thisNode.completeLedgers, peer.completeLedgers, deps.ledgerRangeThreshold)) {
                continue;
            }
            recordListed(peerKey, peer, at);
            if (peer.ip !== null && isPublicIp(normalizeIpv4MappedAddress(peer.ip))) {
                // A listed public IP is a stream candidate even without a usable crawl port: peer
                // ports are recursive crawl input only, never WebSocket ports.
                recordCandidate(peerKey, normalizeIpv4MappedAddress(peer.ip), 'listed');
            }
            const next = scheduleVisit(peerKey, peer);
            if (next !== null) {
                children.push(next);
            }
        }
        return children;
    };

    const visit = async (host: string, port: number | undefined, origin: VisitOrigin): Promise<SeedStatus> => {
        const res = await semaphore.run(() => deps.fetchCrawl(host, port, deps.signal));
        if (!res.ok) {
            failedFetches++;
            return res.reason;
        }
        // Reject the whole response before its direct facts or peer list can enter discovery.
        if (
            deps.expectedNetworkId !== null &&
            res.node.thisNode.networkId !== null &&
            deps.expectedNetworkId !== res.node.thisNode.networkId
        ) {
            failedFetches++;
            return 'error';
        }
        const at = deps.now();
        const selfKey = deps.normalizeKey(res.node.thisNode.publicKey);
        if (selfKey === null) {
            failedFetches++;
            return 'error';
        }
        seen.add(selfKey);
        recordDirect(selfKey, res.node.thisNode, at);
        const listedNodePublicKeys = new Set<NodePublicKey>();
        for (const peer of res.node.peers) {
            const peerKey = deps.normalizeKey(peer.publicKey);
            if (peerKey !== null && peerKey !== selfKey) {
                listedNodePublicKeys.add(peerKey);
            }
        }
        // This snapshot is independent from discovery policy below: an out-of-range peer is still an
        // irreducible observer-relative edge even though it is not recorded as discovered or recursed.
        const existingListing = peerListings.get(selfKey);
        if (existingListing === undefined || at.getTime() >= existingListing.observedAt.getTime()) {
            peerListings.set(selfKey, {
                sourceNodePublicKey: selfKey,
                listedNodePublicKeys: [...listedNodePublicKeys],
                observedAt: at,
            });
        }
        if (origin === 'peer') {
            // Peer-origin hosts came through reachableEndpoint, so they are public IPs discovered
            // by this crawl. Seed hosts are configuration, not discovery, and are never candidates.
            recordCandidate(selfKey, host, 'direct', res.node.thisNode.advertisedEndpoints);
        }
        // A first-hand-reached node at a public IP is directly probeable. Peer-origin hosts are always
        // public IPs (reachableEndpoint gated them). A seed-origin host is recorded only when the seed
        // literal is itself a public IP: there is no DNS resolver here, so a hostname seed has no IP to
        // store until it is rediscovered as a peer. Direct endpoints stay separate from stream
        // candidates, so a public-IP seed being a probe target does not make it a stream candidate.
        if (isPublicIp(host)) {
            recordDirectEndpoint(selfKey, host, res.peerPort);
        }

        // The semaphore slot is already released, so awaiting the children cannot deadlock.
        const children = scanPeers(res.node, at);
        await Promise.all(children.map((c) => visit(c.host, c.port, 'peer')));
        return 'reached';
    };

    const seedStatuses = await Promise.all(seeds.map((s) => visit(s.host, s.port, 'seed')));

    return {
        observations: [...observations.values()],
        peerListings: [...peerListings.values()],
        nodesDiscovered: observations.size,
        result: crawlResult(seedStatuses),
        failedFetches,
        streamCandidates: [...streamCandidates.values()],
        directEndpoints: [...directEndpoints.values()],
    };
}

/** Project a `complete_ledgers` string onto the four ledger-coverage fields of an observation. */
function coverageOf(
    completeLedgers: string | null,
): Pick<NodeObservation, 'oldestLedger' | 'newestLedger' | 'ledgerRanges' | 'ledgerCount'> {
    const cov = parseCompleteLedgers(completeLedgers);
    return {
        oldestLedger: cov?.oldest ?? null,
        newestLedger: cov?.newest ?? null,
        ledgerRanges: cov?.rangeCount ?? null,
        ledgerCount: cov?.ledgerCount ?? null,
    };
}

/**
 * Resolve a peer's advertised endpoint to a reachable public one, or null when it cannot or must not be
 * crawled: listed-only peers (no ip/port) and non-public addresses are rejected here. The port range is
 * guaranteed upstream by `toPortOrNull` in value-parsers.ts, the rule's single owner. The SSRF guard
 * keeps the crawler on public XRPL surfaces only. A null result must not mark the peer seen, so a later
 * sighting of the same key with a public endpoint can still be fetched directly.
 */
function reachableEndpoint(peer: CrawlPeer): Endpoint | null {
    if (peer.ip === null || peer.port === null) {
        return null;
    }
    const host = normalizeIpv4MappedAddress(peer.ip);
    if (!isPublicIp(host)) {
        return null;
    }
    return { host, port: peer.port };
}

/**
 * Reduce per-seed walk statuses into the run's overall result. Any seed that reached a live node is a
 * success. With none reached, a timeout outranks an error so a slow or unreachable network is not
 * reported as a hard failure.
 */
function crawlResult(seedStatuses: readonly SeedStatus[]): CrawlResult {
    if (seedStatuses.includes('reached')) {
        return 'success';
    }
    if (seedStatuses.includes('timeout')) {
        return 'timeout';
    }
    return 'error';
}
