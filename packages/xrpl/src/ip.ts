import { BlockList, isIP } from 'node:net';

/**
 * Normalize an IPv4-mapped IPv6 address (`::ffff:a.b.c.d`) to its bare IPv4 form so one peer keeps a
 * single endpoint identity regardless of spelling. Any valid v4-mapped spelling resolves the same
 * way (compressed `::ffff:8.8.8.8`, mixed case `::FFFF:8.8.8.8`, expanded
 * `0:0:0:0:0:ffff:8.8.8.8`), because classification works off the canonical 16-byte form.
 *
 * Only the v4-mapped prefix `::ffff:0:0/96` normalizes. Other IPv4-embedding forms (v4-compatible
 * `::/96`, NAT64 `64:ff9b::/96`, 6to4 `2002::/16`, Teredo `2001::/32`) are NOT the same endpoint as
 * their embedded IPv4, so they pass through unchanged (and the IPv6 blocklist rejects them anyway).
 * Non-IPv6 input (plain IPv4, hostnames, non-IP strings) passes through unchanged.
 */
export function normalizeIpv4MappedAddress(ip: string): string {
    if (isIP(ip) !== 6) return ip;
    const bytes = ipv6ToBytes(ip);
    if (bytes === null) return ip;

    const isV4Mapped = bytes.subarray(0, 10).every((b) => b === 0) && bytes[10] === 0xff && bytes[11] === 0xff;
    return isV4Mapped ? `${bytes[12]}.${bytes[13]}.${bytes[14]}.${bytes[15]}` : ip;
}

/** Format a host for a URL authority: bracket IPv6 literals, pass IPv4 and hostnames through. */
export function hostForUrl(host: string): string {
    return isIP(host) === 6 ? `[${host}]` : host;
}

// Non-public IPv4/IPv6 ranges the crawler must never recurse into. Discovered peer endpoints come
// from untrusted `/crawl` responses, so a malicious node can advertise a loopback, private, or
// link-local address (e.g. cloud metadata 169.254.169.254) to make the observer probe internal
// services. We follow only globally-routable addresses ("public XRPL surfaces only").
const NON_PUBLIC = new BlockList();
NON_PUBLIC.addSubnet('0.0.0.0', 8, 'ipv4'); // "this network" / unspecified
NON_PUBLIC.addSubnet('10.0.0.0', 8, 'ipv4'); // private
NON_PUBLIC.addSubnet('100.64.0.0', 10, 'ipv4'); // carrier-grade NAT
NON_PUBLIC.addSubnet('127.0.0.0', 8, 'ipv4'); // loopback
NON_PUBLIC.addSubnet('169.254.0.0', 16, 'ipv4'); // link-local (incl. cloud metadata)
NON_PUBLIC.addSubnet('172.16.0.0', 12, 'ipv4'); // private
NON_PUBLIC.addSubnet('192.0.0.0', 24, 'ipv4'); // IETF protocol assignments (incl. DNS64 discovery)
NON_PUBLIC.addSubnet('192.0.2.0', 24, 'ipv4'); // TEST-NET-1 (documentation)
NON_PUBLIC.addSubnet('192.88.99.0', 24, 'ipv4'); // 6to4 relay anycast
NON_PUBLIC.addSubnet('192.168.0.0', 16, 'ipv4'); // private
NON_PUBLIC.addSubnet('198.18.0.0', 15, 'ipv4'); // benchmarking (service-mesh internal virtual IPs)
NON_PUBLIC.addSubnet('198.51.100.0', 24, 'ipv4'); // TEST-NET-2 (documentation)
NON_PUBLIC.addSubnet('203.0.113.0', 24, 'ipv4'); // TEST-NET-3 (documentation)
NON_PUBLIC.addSubnet('224.0.0.0', 4, 'ipv4'); // multicast
NON_PUBLIC.addSubnet('240.0.0.0', 4, 'ipv4'); // reserved (incl. 255.255.255.255 broadcast)
NON_PUBLIC.addSubnet('::1', 128, 'ipv6'); // loopback
NON_PUBLIC.addSubnet('::', 128, 'ipv6'); // unspecified
NON_PUBLIC.addSubnet('fc00::', 7, 'ipv6'); // unique local (private)
NON_PUBLIC.addSubnet('fe80::', 10, 'ipv6'); // link-local
NON_PUBLIC.addSubnet('ff00::', 8, 'ipv6'); // multicast
// Transition/special-use IPv6 ranges that embed an IPv4 address. A malicious peer can hide a
// loopback or internal IPv4 inside one of these forms, so the literal itself is non-public. These
// subnets are a backstop: even if embedded-IPv4 extraction below misses a spelling, the address
// still fails closed. Node's BlockList matches these correctly against compressed forms.
NON_PUBLIC.addSubnet('::', 96, 'ipv6'); // IPv4-compatible (::a.b.c.d), deprecated
NON_PUBLIC.addSubnet('64:ff9b::', 96, 'ipv6'); // NAT64 well-known prefix
NON_PUBLIC.addSubnet('100::', 64, 'ipv6'); // discard-only
NON_PUBLIC.addSubnet('2001::', 32, 'ipv6'); // Teredo
NON_PUBLIC.addSubnet('2001:db8::', 32, 'ipv6'); // documentation
NON_PUBLIC.addSubnet('2002::', 16, 'ipv6'); // 6to4

/**
 * True only for a literal, globally-routable IP address. Hostnames and any
 * loopback/private/link-local/multicast/reserved address return false. Gates recursion into
 * untrusted peer endpoints discovered during a crawl: a non-IP or non-public value fails closed.
 *
 * An IPv6 literal is public only if neither its own form nor any IPv4 address it embeds is
 * non-public. Both checks run: extract-and-classify the embedded IPv4, then match the literal
 * against the IPv6 blocklist as an independent backstop.
 */
export function isPublicIp(ip: string): boolean {
    const family = isIP(ip);
    if (family === 4) return !NON_PUBLIC.check(ip, 'ipv4');
    if (family !== 6) return false;

    // Layer 1: if the address embeds an IPv4 (v4-mapped, v4-compatible, NAT64, 6to4, Teredo),
    // it is public only if that embedded IPv4 is itself public.
    const embedded = embeddedIPv4(ip);
    if (embedded !== null && NON_PUBLIC.check(embedded, 'ipv4')) return false;

    // Layer 2: reject any IPv6 literal that falls in a non-public or special-use range.
    return !NON_PUBLIC.check(ip, 'ipv6');
}

/**
 * Extract the IPv4 address embedded in an IPv6 literal, or null if it embeds none. `ip` must be a
 * valid IPv6 literal. Classification works off the canonical 16-byte form rather than hand-parsed
 * hex groups so every spelling (compressed, expanded, mixed case) resolves to the same bytes.
 */
function embeddedIPv4(ip: string): string | null {
    const bytes = ipv6ToBytes(ip);
    if (bytes === null) return null;

    const at = (i: number): number => bytes[i] ?? 0;
    const startsWith = (...prefix: number[]): boolean => prefix.every((b, i) => at(i) === b);
    const dotted = (offset: number): string => `${at(offset)}.${at(offset + 1)}.${at(offset + 2)}.${at(offset + 3)}`;

    // v4-mapped ::ffff:a.b.c.d -> IPv4 in the last 32 bits.
    if (startsWith(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0xff, 0xff)) return dotted(12);
    // NAT64 64:ff9b::/96 -> IPv4 in the last 32 bits.
    if (startsWith(0, 0x64, 0xff, 0x9b, 0, 0, 0, 0, 0, 0, 0, 0)) return dotted(12);
    // v4-compatible ::a.b.c.d (::/96) -> IPv4 in the last 32 bits.
    if (startsWith(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0)) return dotted(12);
    // 6to4 2002::/16 -> IPv4 in bits 16-47.
    if (startsWith(0x20, 0x02)) return dotted(2);
    // Teredo 2001::/32 -> IPv4 is the last 32 bits XORed with 0xffffffff.
    if (startsWith(0x20, 0x01, 0x00, 0x00)) {
        return `${at(12) ^ 0xff}.${at(13) ^ 0xff}.${at(14) ^ 0xff}.${at(15) ^ 0xff}`;
    }
    return null;
}

/** Expand a valid IPv6 literal to its canonical 16 bytes, or null if it cannot be parsed. */
function ipv6ToBytes(ip: string): Uint8Array | null {
    const halves = ip.split('::');
    if (halves.length > 2) return null;

    const head = groupsToBytes(halves[0] ?? '');
    if (head === null) return null;

    // No `::`: the address must already spell all 16 bytes.
    if (halves.length === 1) return head.length === 16 ? Uint8Array.from(head) : null;

    const tail = groupsToBytes(halves[1] ?? '');
    if (tail === null || head.length + tail.length > 16) return null;

    const bytes = new Uint8Array(16);
    bytes.set(head, 0);
    bytes.set(tail, 16 - tail.length);
    return bytes;
}

/** Convert one colon-separated side of an IPv6 literal to bytes, handling a trailing dotted IPv4. */
function groupsToBytes(side: string): number[] | null {
    if (side === '') return [];
    const out: number[] = [];
    for (const group of side.split(':')) {
        if (group.includes('.')) {
            const parts = group.split('.');
            if (parts.length !== 4) return null;
            for (const part of parts) {
                const octet = Number(part);
                if (!Number.isInteger(octet) || octet < 0 || octet > 0xff) return null;
                out.push(octet);
            }
            continue;
        }
        if (!/^[0-9a-f]{1,4}$/i.test(group)) return null;
        const value = parseInt(group, 16);
        out.push((value >> 8) & 0xff, value & 0xff);
    }
    return out;
}
