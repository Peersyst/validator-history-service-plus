import { describe, expect, it } from '@jest/globals';
import { isPublicIp, toIPv4Address } from '../../src/crawl/ip.ts';

describe('toIPv4Address', () => {
    it('strips the IPv6-mapped IPv4 prefix', () => {
        expect(toIPv4Address('::ffff:192.168.0.1')).toBe('192.168.0.1');
    });

    it('passes through a plain IPv4 address', () => {
        expect(toIPv4Address('10.0.0.5')).toBe('10.0.0.5');
    });

    it('passes through a non-mapped value unchanged', () => {
        expect(toIPv4Address('example.com')).toBe('example.com');
    });
});

describe('isPublicIp', () => {
    it('accepts globally-routable IPv4 and IPv6 addresses', () => {
        expect(isPublicIp('8.8.8.8')).toBe(true);
        expect(isPublicIp('203.0.113.10')).toBe(true); // TEST-NET-3, not in any non-public range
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
