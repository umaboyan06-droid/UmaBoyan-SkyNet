import { describe, it, expect } from 'vitest';
import {
  createTrustedProxyMatcher,
  isTrustedProxyPeer,
  resolveTrustedClientIpFromHeaders,
} from '@/lib/trusted-client-ip';

function headers(map: Record<string, string | undefined>) {
  return {
    get(name: string) {
      return map[name.toLowerCase()];
    },
  };
}

describe('trusted-client-ip resolver', () => {
  it('uses socket IP when no trusted proxy config exists', () => {
    const res = resolveTrustedClientIpFromHeaders({
      headers: headers({ 'x-real-ip': '203.0.113.10' }),
      peerIp: '198.51.100.55',
      trustedProxyCidrs: undefined,
      trustedProxyHops: undefined,
    });
    expect(res).toEqual({ ip: '198.51.100.55', source: 'socket', forwardedHeadersTrusted: false });
  });

  it('ignores spoofed X-Real-IP from direct/untrusted client', () => {
    const res = resolveTrustedClientIpFromHeaders({
      headers: headers({ 'x-real-ip': '203.0.113.10' }),
      peerIp: '198.51.100.55',
      trustedProxyCidrs: '127.0.0.1/32',
      trustedProxyHops: '1',
    });
    expect(res.ip).toBe('198.51.100.55');
    expect(res.source).toBe('socket');
  });

  it('ignores spoofed X-Forwarded-For from direct/untrusted client', () => {
    const res = resolveTrustedClientIpFromHeaders({
      headers: headers({ 'x-forwarded-for': '203.0.113.10, 10.0.0.1' }),
      peerIp: '198.51.100.55',
      trustedProxyCidrs: '127.0.0.1/32',
      trustedProxyHops: '1',
    });
    expect(res.ip).toBe('198.51.100.55');
    expect(res.source).toBe('socket');
  });

  it('requires hops even when peer is trusted CIDR', () => {
    const res = resolveTrustedClientIpFromHeaders({
      headers: headers({ 'x-real-ip': '203.0.113.10' }),
      peerIp: '127.0.0.1',
      trustedProxyCidrs: '127.0.0.1/32',
      trustedProxyHops: undefined,
    });
    expect(res).toEqual({ ip: '127.0.0.1', source: 'socket', forwardedHeadersTrusted: false });
  });

  it('requires trusted CIDR even when hops are configured', () => {
    const res = resolveTrustedClientIpFromHeaders({
      headers: headers({ 'x-real-ip': '203.0.113.10' }),
      peerIp: '127.0.0.1',
      trustedProxyCidrs: undefined,
      trustedProxyHops: '1',
    });
    expect(res).toEqual({ ip: '127.0.0.1', source: 'socket', forwardedHeadersTrusted: false });
  });

  it('trusts X-Real-IP when peer is trusted and hops configured', () => {
    const res = resolveTrustedClientIpFromHeaders({
      headers: headers({ 'x-real-ip': '203.0.113.10', 'x-forwarded-for': 'evil, 203.0.113.10' }),
      peerIp: '127.0.0.1',
      trustedProxyCidrs: '127.0.0.1/32,::1/128',
      trustedProxyHops: '1',
    });
    expect(res).toEqual({ ip: '203.0.113.10', source: 'x-real-ip', forwardedHeadersTrusted: true });
  });

  it('falls back to XFF at hop count when X-Real-IP missing', () => {
    const res = resolveTrustedClientIpFromHeaders({
      headers: headers({ 'x-forwarded-for': 'evil, 203.0.113.10, 10.0.0.5' }),
      peerIp: '127.0.0.1',
      trustedProxyCidrs: '127.0.0.1/32',
      trustedProxyHops: '2',
    });
    expect(res).toEqual({ ip: '203.0.113.10', source: 'x-forwarded-for', forwardedHeadersTrusted: true });
  });

  it('returns unknown for insufficient XFF chain when trusted', () => {
    const res = resolveTrustedClientIpFromHeaders({
      headers: headers({ 'x-forwarded-for': '203.0.113.10' }),
      peerIp: '127.0.0.1',
      trustedProxyCidrs: '127.0.0.1/32',
      trustedProxyHops: '2',
    });
    expect(res).toEqual({ ip: 'unknown', source: 'unknown', forwardedHeadersTrusted: true });
  });

  it('handles malformed/whitespace-only forwarded headers safely', () => {
    const malformed = resolveTrustedClientIpFromHeaders({
      headers: headers({ 'x-real-ip': '   ', 'x-forwarded-for': ' , , ' }),
      peerIp: '127.0.0.1',
      trustedProxyCidrs: '127.0.0.1/32',
      trustedProxyHops: '1',
    });
    expect(malformed).toEqual({ ip: 'unknown', source: 'unknown', forwardedHeadersTrusted: true });
  });

  it('rejects invalid X-Real-IP and uses valid XFF fallback', () => {
    const res = resolveTrustedClientIpFromHeaders({
      headers: headers({ 'x-real-ip': 'not-an-ip', 'x-forwarded-for': '203.0.113.10' }),
      peerIp: '127.0.0.1',
      trustedProxyCidrs: '127.0.0.1/32',
      trustedProxyHops: '1',
    });
    expect(res).toEqual({ ip: '203.0.113.10', source: 'x-forwarded-for', forwardedHeadersTrusted: true });
  });

  it('normalizes IPv4-mapped IPv6 peer and addresses', () => {
    const res = resolveTrustedClientIpFromHeaders({
      headers: headers({ 'x-real-ip': '::ffff:203.0.113.10' }),
      peerIp: '::ffff:127.0.0.1',
      trustedProxyCidrs: '127.0.0.1/32',
      trustedProxyHops: '1',
    });
    expect(res).toEqual({ ip: '203.0.113.10', source: 'x-real-ip', forwardedHeadersTrusted: true });
  });

  it('supports IPv6 CIDR matching', () => {
    const matcher = createTrustedProxyMatcher('fd00::/8');
    expect(isTrustedProxyPeer('fd00::1234', matcher)).toBe(true);
    expect(isTrustedProxyPeer('2001:db8::1', matcher)).toBe(false);
  });

  it('rejects blanket CIDRs and invalid entries (no blanket trust)', () => {
    const matcher = createTrustedProxyMatcher('0.0.0.0/0,::/0,nope');
    expect(matcher).toBeNull();
    expect(isTrustedProxyPeer('198.51.100.1', matcher)).toBe(false);
    expect(isTrustedProxyPeer('127.0.0.1', createTrustedProxyMatcher('::/0'))).toBe(false);
  });

  it('returns unknown when socket peer is missing and not trusted', () => {
    const res = resolveTrustedClientIpFromHeaders({
      headers: headers({}),
      peerIp: undefined,
      trustedProxyCidrs: undefined,
      trustedProxyHops: undefined,
    });
    expect(res).toEqual({ ip: 'unknown', source: 'unknown', forwardedHeadersTrusted: false });
  });
});
