import { hostForUrl } from '../crawl/ip.ts';

/** Protocol and port fanout used to probe one candidate IP for a usable WebSocket endpoint. */
export interface StreamEndpointDefaults {
    readonly protocols: readonly ('wss' | 'ws')[];
    readonly ports: readonly number[];
}

/** Build the candidate URL fanout for one public IP, bracketing IPv6 literals. */
export function candidateStreamUrls(ip: string, defaults: StreamEndpointDefaults): readonly string[] {
    const host = hostForUrl(ip);
    const urls: string[] = [];
    for (const port of defaults.ports) {
        for (const protocol of defaults.protocols) {
            urls.push(`${protocol}://${host}:${port}`);
        }
    }
    return urls;
}
