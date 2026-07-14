import { hostForUrl, isPublicIp } from '../ip.ts';
import type { StreamEndpointAdvertisement } from '../crawl/types.ts';

/** Protocol and port fanout used to probe one candidate IP for a usable WebSocket endpoint. */
export interface StreamEndpointDefaults {
    readonly protocols: readonly ('wss' | 'ws')[];
    readonly ports: readonly number[];
}

/** Build direct advertised URLs for one public IP, preserving order and removing exact duplicates. */
export function advertisedStreamUrls(
    ip: string,
    advertisedEndpoints: readonly StreamEndpointAdvertisement[],
): readonly string[] {
    // Fail-closed backstop for future candidate sources. The primary public-IP guard runs at crawl
    // discovery, so a non-public or unparseable IP that reaches here yields no candidate URLs.
    if (!isPublicIp(ip)) return [];
    const host = hostForUrl(ip);
    return deduplicateUrls(advertisedEndpoints.map(({ scheme, port }) => `${scheme}://${host}:${port}`));
}

/**
 * Build the advertised-first candidate URL fanout for one public IP, keeping only advertisements
 * whose protocols are enabled, bracketing IPv6 literals, and removing exact duplicates.
 */
export function candidateStreamUrls(
    ip: string,
    defaults: StreamEndpointDefaults,
    advertisedEndpoints: readonly StreamEndpointAdvertisement[] = [],
): readonly string[] {
    if (!isPublicIp(ip)) return [];
    const host = hostForUrl(ip);
    const urls: string[] = [];
    urls.push(
        ...advertisedStreamUrls(
            ip,
            advertisedEndpoints.filter(({ scheme }) => defaults.protocols.includes(scheme)),
        ),
    );
    for (const port of defaults.ports) {
        for (const protocol of defaults.protocols) {
            urls.push(`${protocol}://${host}:${port}`);
        }
    }
    return deduplicateUrls(urls);
}

function deduplicateUrls(urls: readonly string[]): readonly string[] {
    return [...new Set(urls)];
}
