import { BlockList, isIP } from 'node:net';
import type { IncomingMessage } from 'node:http';

export type TrustedClientIpSource =
  | 'socket'
  | 'x-real-ip'
  | 'x-forwarded-for'
  | 'unknown';

export interface TrustedClientIpResult {
  ip: string;
  source: TrustedClientIpSource;
  /** True when forwarded headers were eligible (trusted peer + valid hops). */
  forwardedHeadersTrusted: boolean;
}

export interface TrustedProxyConfig {
  /** Comma-separated CIDRs or IPs of trusted immediate proxy peers. */
  trustedProxyCidrs?: string;
  /** Expected proxy hop count (must be >= 1 to trust forwarded headers). */
  trustedProxyHops?: string | number;
}

interface HeaderReader {
  get(name: string): string | undefined;
}

function normalizeIp(raw: string | undefined | null): string | null {
  if (typeof raw !== 'string') return null;
  let ip = raw.trim();
  if (!ip) return null;
  // Strip bracketed IPv6 form "[::1]:3000" or "[::1]".
  if (ip.startsWith('[')) {
    const end = ip.indexOf(']');
    if (end === -1) return null;
    ip = ip.slice(1, end);
  } else if (/^\d+\.\d+\.\d+\.\d+:\d+$/.test(ip)) {
    // IPv4 with port
    ip = ip.slice(0, ip.lastIndexOf(':'));
  }
  // IPv4-mapped IPv6 dotted form ::ffff:127.0.0.1
  const mapped = ip.match(/^::ffff:(\d+\.\d+\.\d+\.\d+)$/i);
  if (mapped?.[1]) ip = mapped[1];

  const kind = isIP(ip);
  if (kind === 4) return ip;
  if (kind === 6) return ip.toLowerCase();
  return null;
}

function parseTrustedProxyHops(value: string | number | undefined): number {
  if (typeof value === 'number') {
    return Number.isFinite(value) && value > 0 ? Math.floor(value) : 0;
  }
  if (typeof value !== 'string' || !value.trim()) return 0;
  const hops = parseInt(value, 10);
  return Number.isFinite(hops) && hops > 0 ? hops : 0;
}

function parseCidrEntry(entry: string): { ip: string; prefix: number; type: 'ipv4' | 'ipv6' } | null {
  const trimmed = entry.trim();
  if (!trimmed) return null;
  const [ipPart, prefixPart] = trimmed.includes('/') ? trimmed.split('/', 2) : [trimmed, undefined];
  const ip = normalizeIp(ipPart);
  if (!ip) return null;
  const kind = isIP(ip);
  const type = kind === 4 ? 'ipv4' : kind === 6 ? 'ipv6' : null;
  if (!type) return null;
  const maxPrefix = type === 'ipv4' ? 32 : 128;
  if (prefixPart === undefined) return { ip, prefix: maxPrefix, type };
  if (!/^\d+$/.test(prefixPart)) return null;
  const prefix = parseInt(prefixPart, 10);
  if (!Number.isFinite(prefix) || prefix < 0 || prefix > maxPrefix) return null;
  // Reject blanket trust ranges; trusted proxies must be explicitly scoped.
  if (prefix === 0) return null;
  return { ip, prefix, type };
}

export function createTrustedProxyMatcher(configuredCidrs?: string): BlockList | null {
  if (typeof configuredCidrs !== 'string' || !configuredCidrs.trim()) return null;
  const entries = configuredCidrs.split(',').map((s) => s.trim()).filter(Boolean);
  if (entries.length === 0) return null;

  const blockList = new BlockList();
  let added = 0;
  for (const entry of entries) {
    const parsed = parseCidrEntry(entry);
    if (!parsed) continue;
    blockList.addSubnet(parsed.ip, parsed.prefix, parsed.type);
    added++;
  }
  return added > 0 ? blockList : null;
}

export function isTrustedProxyPeer(peerIp: string | undefined | null, matcher: BlockList | null): boolean {
  if (!matcher) return false;
  const normalized = normalizeIp(peerIp);
  if (!normalized) return false;
  const kind = isIP(normalized);
  if (kind === 4) return matcher.check(normalized, 'ipv4');
  if (kind === 6) return matcher.check(normalized, 'ipv6');
  return false;
}

function firstHeader(value: string | string[] | undefined): string | undefined {
  if (typeof value === 'string') return value;
  if (Array.isArray(value)) return value[0];
  return undefined;
}

export function headerReaderFromNodeHeaders(headers: IncomingMessage['headers']): HeaderReader {
  return {
    get(name: string): string | undefined {
      const raw = headers[name.toLowerCase()];
      return firstHeader(raw);
    },
  };
}

export function headerReaderFromFetchHeaders(headers: Headers): HeaderReader {
  return {
    get(name: string): string | undefined {
      return headers.get(name) ?? undefined;
    },
  };
}

function parseForwardedIpChain(xForwardedFor: string | undefined): string[] {
  if (!xForwardedFor || !xForwardedFor.trim()) return [];
  return xForwardedFor
    .split(',')
    .map((part) => normalizeIp(part))
    .filter((part): part is string => Boolean(part));
}

function resolveForwardedClientIp(
  headers: HeaderReader,
  hops: number
): TrustedClientIpResult | null {
  // Prefer X-Real-IP when present and valid (common proxy contract: overwritten by proxy).
  const realIp = normalizeIp(headers.get('x-real-ip'));
  if (realIp) {
    return { ip: realIp, source: 'x-real-ip', forwardedHeadersTrusted: true };
  }

  const rawXff = headers.get('x-forwarded-for');
  if (!rawXff || !rawXff.trim()) return null;
  const parts = rawXff.split(',').map((p) => p.trim()).filter(Boolean);
  if (parts.length < hops) return null;
  const candidate = normalizeIp(parts[parts.length - hops]);
  if (!candidate) return null;
  return { ip: candidate, source: 'x-forwarded-for', forwardedHeadersTrusted: true };
}

export function resolveTrustedClientIpFromHeaders(opts: {
  headers: HeaderReader;
  peerIp?: string | null;
  trustedProxyCidrs?: string;
  trustedProxyHops?: string | number;
}): TrustedClientIpResult {
  const hops = parseTrustedProxyHops(opts.trustedProxyHops);
  const matcher = createTrustedProxyMatcher(opts.trustedProxyCidrs);
  const normalizedPeer = normalizeIp(opts.peerIp);

  const peerTrusted = isTrustedProxyPeer(normalizedPeer, matcher);
  const forwardedHeadersTrusted = peerTrusted && hops >= 1;

  if (forwardedHeadersTrusted) {
    const forwarded = resolveForwardedClientIp(opts.headers, hops);
    if (forwarded) return forwarded;
    return { ip: 'unknown', source: 'unknown', forwardedHeadersTrusted: true };
  }

  if (normalizedPeer) {
    return { ip: normalizedPeer, source: 'socket', forwardedHeadersTrusted: false };
  }
  return { ip: 'unknown', source: 'unknown', forwardedHeadersTrusted: false };
}

export function resolveTrustedClientIpFromRequest(
  req: IncomingMessage,
  config: TrustedProxyConfig = {}
): TrustedClientIpResult {
  return resolveTrustedClientIpFromHeaders({
    headers: headerReaderFromNodeHeaders(req.headers),
    peerIp: req.socket?.remoteAddress,
    trustedProxyCidrs: config.trustedProxyCidrs ?? process.env.TRUSTED_PROXY_CIDRS,
    trustedProxyHops: config.trustedProxyHops ?? process.env.RATE_LIMIT_TRUST_PROXY_HOPS,
  });
}
