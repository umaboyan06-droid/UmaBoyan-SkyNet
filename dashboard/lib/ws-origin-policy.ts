/**
 * WS Origin validation policy (dashboard ws-server only).
 *
 * Pure, unit-tested decision logic: ws-server.ts self-executes main() so the
 * handshake policy lives here (same pattern as lib/ws-auth-policy.ts).
 *
 * Policy:
 * - Missing Origin: allowed (non-browser clients may omit Origin; CSWSH is a
 *   browser-context risk and browsers always send Origin).
 * - Present Origin: must match an explicit allowlist when configured.
 * - No allowlist configured: same-host validation (Origin host must match the
 *   request Host header). Scheme is not compared because TLS may terminate at a
 *   trusted reverse proxy before ws-server sees the request.
 * - '*' is rejected unless explicitly configured as an allowlist entry.
 * - Forwarded headers are not trusted by this helper.
 */

export interface WsOriginPolicyInput {
  /** Origin header value (undefined/null when absent). */
  originHeader?: string | null;
  /** Host header value from the WS upgrade request. */
  hostHeader?: string | null;
  /**
   * Comma-separated allowlist (WS_ALLOWED_ORIGINS / CORS_ALLOWED_ORIGINS).
   * Empty/undefined means "no allowlist configured".
   */
  configuredOrigins?: string;
}

export type WsOriginRejectReason = 'origin_not_allowed' | 'invalid_origin';

export type WsOriginDecision =
  | { allowed: true; reason: 'missing_origin' | 'allowlist_match' | 'same_host' }
  | { allowed: false; reason: WsOriginRejectReason };

function normalizeOrigin(value: string): string | null {
  try {
    const url = new URL(value);
    if (url.protocol !== 'http:' && url.protocol !== 'https:') return null;
    return url.origin.toLowerCase();
  } catch {
    return null;
  }
}

function normalizeHost(value: string): string | null {
  const trimmed = value.trim().toLowerCase();
  if (!trimmed) return null;
  // Host header may be host or host:port. Reject obvious garbage.
  if (trimmed.includes('/') || trimmed.includes(' ')) return null;
  return trimmed;
}

export function parseAllowedOrigins(configuredOrigins?: string): string[] {
  if (!configuredOrigins) return [];
  return configuredOrigins
    .split(',')
    .map((o) => o.trim())
    .filter(Boolean);
}

export interface WsAllowedOriginsEnv {
  WS_ALLOWED_ORIGINS?: string;
  CORS_ALLOWED_ORIGINS?: string;
}

/**
 * Resolve the WS origin allowlist config. Blank/whitespace values are treated
 * as unset so WS_ALLOWED_ORIGINS="" does not block fallback to CORS_ALLOWED_ORIGINS.
 */
export function resolveWsAllowedOriginsConfig(env: WsAllowedOriginsEnv): string | undefined {
  const pick = (value?: string): string | undefined => {
    const trimmed = value?.trim();
    return trimmed ? trimmed : undefined;
  };
  return pick(env.WS_ALLOWED_ORIGINS) ?? pick(env.CORS_ALLOWED_ORIGINS);
}

/**
 * Decide whether a WS upgrade Origin is allowed.
 */
export function resolveWsOriginAllowed(input: WsOriginPolicyInput): WsOriginDecision {
  const originRaw = input.originHeader?.trim();
  if (!originRaw) {
    return { allowed: true, reason: 'missing_origin' };
  }

  // The literal string "null" is sent by some sandboxed browser contexts.
  // Treat it as a present Origin (never as missing).
  const normalizedOrigin = normalizeOrigin(originRaw);
  if (!normalizedOrigin) {
    return { allowed: false, reason: 'invalid_origin' };
  }

  const allowlist = parseAllowedOrigins(input.configuredOrigins);
  if (allowlist.length > 0) {
    // Explicit wildcard is only honored when intentionally configured.
    if (allowlist.includes('*')) {
      return { allowed: true, reason: 'allowlist_match' };
    }

    const normalizedAllowlist = new Set<string>();
    for (const entry of allowlist) {
      const normalized = normalizeOrigin(entry);
      if (normalized) normalizedAllowlist.add(normalized);
    }
    if (normalizedAllowlist.has(normalizedOrigin)) {
      return { allowed: true, reason: 'allowlist_match' };
    }
    return { allowed: false, reason: 'origin_not_allowed' };
  }

  // No allowlist: same-host default. Compare Origin host against Host header.
  const host = normalizeHost(input.hostHeader ?? '');
  if (!host) {
    return { allowed: false, reason: 'origin_not_allowed' };
  }

  let originHost: string;
  try {
    originHost = new URL(originRaw).host.toLowerCase();
  } catch {
    return { allowed: false, reason: 'invalid_origin' };
  }

  if (originHost === host) {
    return { allowed: true, reason: 'same_host' };
  }
  return { allowed: false, reason: 'origin_not_allowed' };
}
