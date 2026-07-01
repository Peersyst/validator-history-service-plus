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
    });

    it('fails closed on hostnames and unparseable values', () => {
        expect(isPublicIp('example.com')).toBe(false);
        expect(isPublicIp('')).toBe(false);
        expect(isPublicIp('not-an-ip')).toBe(false);
    });
});
