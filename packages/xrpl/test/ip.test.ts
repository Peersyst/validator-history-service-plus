import { describe, expect, it } from '@jest/globals';
import { isPublicIp, normalizeIpv4MappedAddress } from '../src/ip.ts';

describe('normalizeIpv4MappedAddress', () => {
    it('strips the IPv6-mapped IPv4 prefix', () => {
        expect(normalizeIpv4MappedAddress('::ffff:192.168.0.1')).toBe('192.168.0.1');
    });

    it('normalizes the mixed-case v4-mapped spelling', () => {
        expect(normalizeIpv4MappedAddress('::FFFF:8.8.8.8')).toBe('8.8.8.8');
    });

    it('normalizes the fully expanded v4-mapped spelling', () => {
        expect(normalizeIpv4MappedAddress('0:0:0:0:0:ffff:8.8.8.8')).toBe('8.8.8.8');
    });

    it('passes through a plain IPv4 address', () => {
        expect(normalizeIpv4MappedAddress('10.0.0.5')).toBe('10.0.0.5');
    });

    it('passes through a non-mapped IPv6 address unchanged', () => {
        expect(normalizeIpv4MappedAddress('2606:4700:4700::1111')).toBe('2606:4700:4700::1111');
    });

    it('passes through a non-IP value unchanged', () => {
        expect(normalizeIpv4MappedAddress('example.com')).toBe('example.com');
    });
});

describe('isPublicIp', () => {
    it('accepts globally-routable IPv4 and IPv6 addresses', () => {
        expect(isPublicIp('8.8.8.8')).toBe(true);
        expect(isPublicIp('1.1.1.1')).toBe(true);
        expect(isPublicIp('2606:4700:4700::1111')).toBe(true);
    });

    it('rejects private, loopback, link-local, CGNAT, and unspecified IPv4', () => {
        expect(isPublicIp('10.0.0.1')).toBe(false);
        expect(isPublicIp('172.16.0.1')).toBe(false);
        expect(isPublicIp('192.168.1.50')).toBe(false);
        expect(isPublicIp('127.0.0.1')).toBe(false);
        expect(isPublicIp('169.254.169.254')).toBe(false); // cloud metadata
        expect(isPublicIp('100.64.0.1')).toBe(false);
        expect(isPublicIp('0.0.0.0')).toBe(false);
    });

    it('rejects multicast and reserved/broadcast IPv4', () => {
        expect(isPublicIp('224.0.0.1')).toBe(false);
        expect(isPublicIp('255.255.255.255')).toBe(false);
    });

    it('rejects IETF protocol assignments 192.0.0.0/24 at both edges, allows the adjacent block', () => {
        expect(isPublicIp('192.0.0.0')).toBe(false);
        expect(isPublicIp('192.0.0.255')).toBe(false);
        expect(isPublicIp('192.0.1.1')).toBe(true); // 192.0.1.0/24 is not reserved
    });

    it('rejects TEST-NET-1 192.0.2.0/24 at both edges, allows the adjacent block', () => {
        expect(isPublicIp('192.0.2.0')).toBe(false);
        expect(isPublicIp('192.0.2.255')).toBe(false);
        expect(isPublicIp('192.0.3.0')).toBe(true);
    });

    it('rejects 6to4 relay anycast 192.88.99.0/24 at both edges, allows the neighbors', () => {
        expect(isPublicIp('192.88.99.0')).toBe(false);
        expect(isPublicIp('192.88.99.255')).toBe(false);
        expect(isPublicIp('192.88.98.255')).toBe(true);
        expect(isPublicIp('192.88.100.0')).toBe(true);
    });

    it('rejects the benchmarking range 198.18.0.0/15 across both /24s, allows the neighbors', () => {
        expect(isPublicIp('198.18.0.0')).toBe(false);
        expect(isPublicIp('198.19.255.255')).toBe(false);
        expect(isPublicIp('198.17.255.255')).toBe(true);
        expect(isPublicIp('198.20.0.0')).toBe(true);
    });

    it('rejects TEST-NET-2 198.51.100.0/24 at both edges, allows the neighbors', () => {
        expect(isPublicIp('198.51.100.0')).toBe(false);
        expect(isPublicIp('198.51.100.255')).toBe(false);
        expect(isPublicIp('198.51.99.255')).toBe(true);
        expect(isPublicIp('198.51.101.0')).toBe(true);
    });

    it('rejects TEST-NET-3 203.0.113.0/24 at both edges, allows the neighbors', () => {
        expect(isPublicIp('203.0.113.0')).toBe(false);
        expect(isPublicIp('203.0.113.255')).toBe(false);
        expect(isPublicIp('203.0.112.255')).toBe(true);
        expect(isPublicIp('203.0.114.0')).toBe(true);
    });

    it('fails closed on IPv6 forms embedding a newly blocked special-use IPv4', () => {
        expect(isPublicIp('::ffff:198.18.0.1')).toBe(false); // v4-mapped benchmarking IP
        expect(isPublicIp('::ffff:203.0.113.10')).toBe(false); // v4-mapped TEST-NET-3
    });

    it('rejects loopback, link-local, unique-local, and multicast IPv6', () => {
        expect(isPublicIp('::1')).toBe(false);
        expect(isPublicIp('0:0:0:0:0:0:0:1')).toBe(false); // expanded loopback still matches
        expect(isPublicIp('fe80::1')).toBe(false);
        expect(isPublicIp('fc00::1')).toBe(false);
        expect(isPublicIp('fd12:3456::1')).toBe(false);
        expect(isPublicIp('ff02::1')).toBe(false);
    });

    it('classifies IPv4-mapped IPv6 by its embedded IPv4', () => {
        expect(isPublicIp('::ffff:192.168.0.1')).toBe(false);
        expect(isPublicIp('::ffff:8.8.8.8')).toBe(true);
        expect(isPublicIp('::FFFF:8.8.8.8')).toBe(true); // mixed case prefix still normalizes
        expect(isPublicIp('::ffff:127.0.0.1')).toBe(false); // loopback embedded
    });

    it('rejects IPv4-compatible IPv6 (::/96) embedding private or public IPv4', () => {
        expect(isPublicIp('::127.0.0.1')).toBe(false);
        expect(isPublicIp('::192.168.0.1')).toBe(false);
        expect(isPublicIp('0:0:0:0:0:0:7f00:1')).toBe(false); // expanded ::127.0.0.1
        expect(isPublicIp('::8.8.8.8')).toBe(false); // deprecated special-use range, fails closed
    });

    it('rejects NAT64 (64:ff9b::/96) embedding private or public IPv4', () => {
        expect(isPublicIp('64:ff9b::7f00:1')).toBe(false); // embeds 127.0.0.1
        expect(isPublicIp('64:FF9B::7F00:1')).toBe(false); // mixed case
        expect(isPublicIp('0064:ff9b:0000:0000:0000:0000:7f00:0001')).toBe(false); // expanded
        expect(isPublicIp('64:ff9b::c0a8:1')).toBe(false); // embeds 192.168.0.1
        expect(isPublicIp('64:ff9b::808:808')).toBe(false); // embeds 8.8.8.8, still special-use
    });

    it('rejects 6to4 (2002::/16) embedding private or public IPv4', () => {
        expect(isPublicIp('2002:7f00:0001::1')).toBe(false); // embeds 127.0.0.1
        expect(isPublicIp('2002:7F00:1::1')).toBe(false); // mixed case, compressed group
        expect(isPublicIp('2002:7f00:0001:0000:0000:0000:0000:0001')).toBe(false); // expanded
        expect(isPublicIp('2002:c0a8:0001::1')).toBe(false); // embeds 192.168.0.1
        expect(isPublicIp('2002:0808:0808::1')).toBe(false); // embeds 8.8.8.8, still special-use
    });

    it('rejects Teredo (2001::/32) embedding private or public IPv4', () => {
        expect(isPublicIp('2001::80ff:fffe')).toBe(false); // XOR-decodes to 127.0.0.1
        expect(isPublicIp('2001::80FF:FFFE')).toBe(false); // mixed case
        expect(isPublicIp('2001:0000:0000:0000:0000:0000:80ff:fffe')).toBe(false); // expanded
        expect(isPublicIp('2001::f7f7:f7f7')).toBe(false); // XOR-decodes to 8.8.8.8, still special-use
    });

    it('rejects the discard-only and documentation IPv6 ranges', () => {
        expect(isPublicIp('100::1')).toBe(false); // discard-only
        expect(isPublicIp('2001:db8::1')).toBe(false); // documentation (not misread as Teredo)
    });

    it('accepts genuine public IPv6 that does not embed IPv4', () => {
        expect(isPublicIp('2620:0:2830::1')).toBe(true);
        expect(isPublicIp('2606:4700:4700::1111')).toBe(true);
    });

    it('fails closed on hostnames and unparseable values', () => {
        expect(isPublicIp('example.com')).toBe(false);
        expect(isPublicIp('')).toBe(false);
        expect(isPublicIp('not-an-ip')).toBe(false);
    });
});
