import { BlockList, isIP } from 'node:net';

/** Normalize an IPv6-mapped IPv4 address (`::ffff:a.b.c.d`) to its bare IPv4 form for recursion. */
export function toIPv4Address(ip: string): string {
    const prefix = '::ffff:';
    return ip.startsWith(prefix) ? ip.slice(prefix.length) : ip;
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
NON_PUBLIC.addSubnet('192.168.0.0', 16, 'ipv4'); // private
NON_PUBLIC.addSubnet('224.0.0.0', 4, 'ipv4'); // multicast
NON_PUBLIC.addSubnet('240.0.0.0', 4, 'ipv4'); // reserved (incl. 255.255.255.255 broadcast)
NON_PUBLIC.addSubnet('::1', 128, 'ipv6'); // loopback
NON_PUBLIC.addSubnet('::', 128, 'ipv6'); // unspecified
NON_PUBLIC.addSubnet('fc00::', 7, 'ipv6'); // unique local (private)
NON_PUBLIC.addSubnet('fe80::', 10, 'ipv6'); // link-local
NON_PUBLIC.addSubnet('ff00::', 8, 'ipv6'); // multicast

/**
 * True only for a literal, globally-routable IP address. Hostnames and any
 * loopback/private/link-local/multicast/reserved address return false. Gates recursion into
 * untrusted peer endpoints discovered during a crawl: a non-IP or non-public value fails closed.
 */
export function isPublicIp(ip: string): boolean {
    // Reduce an IPv4-mapped IPv6 address to its embedded IPv4 so it is classified by the v4 rules.
    const address = ip.replace(/^::ffff:/i, '');
    const family = isIP(address);
    if (family === 4) return !NON_PUBLIC.check(address, 'ipv4');
    if (family === 6) return !NON_PUBLIC.check(address, 'ipv6');
    return false;
}
