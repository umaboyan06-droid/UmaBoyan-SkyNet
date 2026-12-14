import { describe, it, expect, beforeEach, afterEach } from 'vitest';
import type { IncomingMessage } from 'http';
import { remoteIpFromRequest } from '@/lib/remote-ip';

function req(headers: Record<string, string | string[] | undefined>, remoteAddress = '10.9.9.9'): IncomingMessage {
  return { headers, socket: { remoteAddress } } as unknown as IncomingMessage;
}

const ENV_KEYS = ['TRUSTED_PROXY_CIDRS', 'RATE_LIMIT_TRUST_PROXY_HOPS'] as const;
const ORIGINAL: Record<string, string | undefined> = {};

beforeEach(() => {
  for (const k of ENV_KEYS) {
    ORIGINAL[k] = process.env[k];
    delete process.env[k];
  }
});

afterEach(() => {
  for (const k of ENV_KEYS) {
    const v = ORIGINAL[k];
    if (v === undefined) delete process.env[k];
    else process.env[k] = v;
  }
});

describe('remoteIpFromRequest (trusted proxy aware)', () => {
  it('uses socket IP when no trusted proxy config exists (ignores spoofed headers)', () => {
    expect(remoteIpFromRequest(req({
      'x-real-ip': '203.0.113.10',
      'x-forwarded-for': '203.0.113.10, 1.2.3.4',
    }))).toBe('10.9.9.9');
  });

  it('uses socket IP when peer is not a trusted proxy', () => {
    process.env.TRUSTED_PROXY_CIDRS = '127.0.0.1/32';
    process.env.RATE_LIMIT_TRUST_PROXY_HOPS = '1';
    expect(remoteIpFromRequest(req({ 'x-real-ip': '203.0.113.10' }, '198.51.100.55'))).toBe('198.51.100.55');
  });

  it('uses socket IP when CIDRs are configured but hops missing', () => {
    process.env.TRUSTED_PROXY_CIDRS = '127.0.0.1/32';
    expect(remoteIpFromRequest(req({ 'x-real-ip': '203.0.113.10' }, '127.0.0.1'))).toBe('127.0.0.1');
  });

  it('uses socket IP when hops configured but CIDRs missing', () => {
    process.env.RATE_LIMIT_TRUST_PROXY_HOPS = '1';
    expect(remoteIpFromRequest(req({ 'x-real-ip': '203.0.113.10' }, '127.0.0.1'))).toBe('127.0.0.1');
  });

  it('trusts X-Real-IP only for trusted peer with valid hops', () => {
    process.env.TRUSTED_PROXY_CIDRS = '127.0.0.1/32';
    process.env.RATE_LIMIT_TRUST_PROXY_HOPS = '1';
    expect(remoteIpFromRequest(req({ 'x-real-ip': '203.0.113.10', 'x-forwarded-for': 'evil' }, '127.0.0.1'))).toBe('203.0.113.10');
  });

  it('uses XFF hop count when trusted and X-Real-IP missing', () => {
    process.env.TRUSTED_PROXY_CIDRS = '127.0.0.1/32';
    process.env.RATE_LIMIT_TRUST_PROXY_HOPS = '1';
    expect(remoteIpFromRequest(req({ 'x-forwarded-for': 'evil, 203.0.113.10' }, '127.0.0.1'))).toBe('203.0.113.10');
  });

  it('returns unknown for malformed forwarded chain from trusted peer', () => {
    process.env.TRUSTED_PROXY_CIDRS = '127.0.0.1/32';
    process.env.RATE_LIMIT_TRUST_PROXY_HOPS = '2';
    expect(remoteIpFromRequest(req({ 'x-forwarded-for': '203.0.113.10' }, '127.0.0.1'))).toBe('unknown');
  });

  it('falls back to unknown when socket address is unavailable', () => {
    const bare = { headers: {}, socket: {} } as unknown as IncomingMessage;
    expect(remoteIpFromRequest(bare)).toBe('unknown');
  });

  it('normalizes IPv4-mapped IPv6 socket address', () => {
    expect(remoteIpFromRequest(req({}, '::ffff:10.9.9.9'))).toBe('10.9.9.9');
  });
});
