import { describe, it, expect } from 'vitest';
import {
  parseAllowedOrigins,
  resolveWsAllowedOriginsConfig,
  resolveWsOriginAllowed,
} from '@/lib/ws-origin-policy';

describe('parseAllowedOrigins', () => {
  it('returns empty array when unset', () => {
    expect(parseAllowedOrigins(undefined)).toEqual([]);
    expect(parseAllowedOrigins('')).toEqual([]);
  });

  it('splits, trims, and drops empty entries', () => {
    expect(parseAllowedOrigins(' https://a.example.com, ,https://b.example.com ,, ')).toEqual([
      'https://a.example.com',
      'https://b.example.com',
    ]);
  });
});

describe('resolveWsAllowedOriginsConfig', () => {
  it('returns undefined when both vars are undefined', () => {
    expect(resolveWsAllowedOriginsConfig({})).toBeUndefined();
  });

  it('falls back to CORS_ALLOWED_ORIGINS when WS_ALLOWED_ORIGINS is undefined', () => {
    expect(resolveWsAllowedOriginsConfig({ CORS_ALLOWED_ORIGINS: 'https://cors.example.com' }))
      .toBe('https://cors.example.com');
  });

  it('treats empty WS_ALLOWED_ORIGINS as unset and falls back', () => {
    expect(resolveWsAllowedOriginsConfig({
      WS_ALLOWED_ORIGINS: '',
      CORS_ALLOWED_ORIGINS: 'https://cors.example.com',
    })).toBe('https://cors.example.com');
  });

  it('treats whitespace-only WS_ALLOWED_ORIGINS as unset and falls back', () => {
    expect(resolveWsAllowedOriginsConfig({
      WS_ALLOWED_ORIGINS: '   ',
      CORS_ALLOWED_ORIGINS: 'https://cors.example.com',
    })).toBe('https://cors.example.com');
  });

  it('uses WS_ALLOWED_ORIGINS when populated (takes precedence)', () => {
    expect(resolveWsAllowedOriginsConfig({
      WS_ALLOWED_ORIGINS: 'https://ws.example.com',
      CORS_ALLOWED_ORIGINS: 'https://cors.example.com',
    })).toBe('https://ws.example.com');
  });

  it('trims populated WS_ALLOWED_ORIGINS', () => {
    expect(resolveWsAllowedOriginsConfig({
      WS_ALLOWED_ORIGINS: '  https://ws.example.com  ',
      CORS_ALLOWED_ORIGINS: 'https://cors.example.com',
    })).toBe('https://ws.example.com');
  });

  it('returns undefined when both are blank/whitespace', () => {
    expect(resolveWsAllowedOriginsConfig({
      WS_ALLOWED_ORIGINS: ' ',
      CORS_ALLOWED_ORIGINS: '',
    })).toBeUndefined();
  });

  it('treats blank CORS_ALLOWED_ORIGINS as unset when WS is unset', () => {
    expect(resolveWsAllowedOriginsConfig({
      WS_ALLOWED_ORIGINS: undefined,
      CORS_ALLOWED_ORIGINS: '   ',
    })).toBeUndefined();
  });
});

describe('resolveWsOriginAllowed', () => {
  it('allows missing Origin for non-browser clients', () => {
    expect(resolveWsOriginAllowed({ originHeader: undefined, hostHeader: 'stats.xdcindia.com' }))
      .toEqual({ allowed: true, reason: 'missing_origin' });
    expect(resolveWsOriginAllowed({ originHeader: null, hostHeader: 'stats.xdcindia.com' }))
      .toEqual({ allowed: true, reason: 'missing_origin' });
    expect(resolveWsOriginAllowed({ originHeader: '', hostHeader: 'stats.xdcindia.com' }))
      .toEqual({ allowed: true, reason: 'missing_origin' });
  });

  it('treats literal "null" Origin as present and rejects unless allowlisted', () => {
    expect(resolveWsOriginAllowed({ originHeader: 'null', hostHeader: 'stats.xdcindia.com' }))
      .toEqual({ allowed: false, reason: 'invalid_origin' });
  });

  it('rejects invalid Origin values', () => {
    expect(resolveWsOriginAllowed({ originHeader: 'not-a-url', hostHeader: 'stats.xdcindia.com' }))
      .toEqual({ allowed: false, reason: 'invalid_origin' });
  });

  it('enforces same-host when no allowlist is configured', () => {
    expect(resolveWsOriginAllowed({
      originHeader: 'https://stats.xdcindia.com',
      hostHeader: 'stats.xdcindia.com',
    })).toEqual({ allowed: true, reason: 'same_host' });
  });

  it('allows same-host behind TLS-terminating proxy (scheme may differ from local ws server)', () => {
    expect(resolveWsOriginAllowed({
      originHeader: 'https://stats.xdcindia.com',
      hostHeader: 'stats.xdcindia.com',
    })).toEqual({ allowed: true, reason: 'same_host' });
  });

  it('rejects cross-origin when no allowlist is configured', () => {
    expect(resolveWsOriginAllowed({
      originHeader: 'https://evil.example.com',
      hostHeader: 'stats.xdcindia.com',
    })).toEqual({ allowed: false, reason: 'origin_not_allowed' });
  });

  it('rejects when no allowlist and Host header is missing', () => {
    expect(resolveWsOriginAllowed({
      originHeader: 'https://stats.xdcindia.com',
      hostHeader: undefined,
    })).toEqual({ allowed: false, reason: 'origin_not_allowed' });
  });

  it('allows exact allowlist match (WS_ALLOWED_ORIGINS/CORS_ALLOWED_ORIGINS value)', () => {
    expect(resolveWsOriginAllowed({
      originHeader: 'https://skynet.xdcindia.com',
      hostHeader: 'internal:3006',
      configuredOrigins: 'https://a.example.com, https://skynet.xdcindia.com',
    })).toEqual({ allowed: true, reason: 'allowlist_match' });
  });

  it('rejects Origin not in allowlist (no first-origin fallback)', () => {
    expect(resolveWsOriginAllowed({
      originHeader: 'https://evil.example.com',
      hostHeader: 'stats.xdcindia.com',
      configuredOrigins: 'https://a.example.com,https://b.example.com',
    })).toEqual({ allowed: false, reason: 'origin_not_allowed' });
  });

  it('matches allowlist case-insensitively for origin', () => {
    expect(resolveWsOriginAllowed({
      originHeader: 'https://Stats.XDCIndia.com',
      hostHeader: 'other.local',
      configuredOrigins: 'https://stats.xdcindia.com',
    })).toEqual({ allowed: true, reason: 'allowlist_match' });
  });

  it('handles localhost dev origins when explicitly allowlisted', () => {
    expect(resolveWsOriginAllowed({
      originHeader: 'http://localhost:3005',
      hostHeader: 'localhost:3006',
      configuredOrigins: 'http://localhost:3005,http://127.0.0.1:3005',
    })).toEqual({ allowed: true, reason: 'allowlist_match' });
  });

  it('allows explicit wildcard only when configured', () => {
    expect(resolveWsOriginAllowed({
      originHeader: 'https://evil.example.com',
      hostHeader: 'stats.xdcindia.com',
      configuredOrigins: '*',
    })).toEqual({ allowed: true, reason: 'allowlist_match' });
  });

  it('does not allow wildcard by default', () => {
    expect(resolveWsOriginAllowed({
      originHeader: 'https://evil.example.com',
      hostHeader: 'stats.xdcindia.com',
      configuredOrigins: '',
    })).toEqual({ allowed: false, reason: 'origin_not_allowed' });
  });

  it('keeps port-sensitive host matching', () => {
    expect(resolveWsOriginAllowed({
      originHeader: 'http://localhost:3005',
      hostHeader: 'localhost:3006',
    })).toEqual({ allowed: false, reason: 'origin_not_allowed' });
  });
});
