import type { IncomingMessage } from 'http';
import { resolveTrustedClientIpFromRequest } from './trusted-client-ip';

/**
 * Client IP for the standalone WS servers (ethstats-server, ws-server).
 *
 * Forwarded headers are trusted ONLY when BOTH are true:
 * - the immediate TCP peer is in TRUSTED_PROXY_CIDRS, and
 * - RATE_LIMIT_TRUST_PROXY_HOPS is configured (>= 1).
 *
 * Otherwise forwarded headers are ignored and the socket remote address is used.
 * This prevents direct/untrusted clients from spoofing X-Real-IP/XFF.
 */
export function remoteIpFromRequest(req: IncomingMessage): string {
  return resolveTrustedClientIpFromRequest(req).ip;
}
