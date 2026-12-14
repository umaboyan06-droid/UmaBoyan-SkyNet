import { describe, it, expect } from 'vitest';
import fs from 'fs';
import path from 'path';

// Regression guard for #444: the WebSocket server historically
//   1. assigned default subscriptions to private ops channels BEFORE auth and
//      broadcastToChannel never checked ws.isAuthenticated, so anonymous
//      sockets received fleet metrics/incidents/peers/health;
//   2. derived its JWT secret from API_KEYS[0] or fell back to the public
//      hardcoded string 'dev-secret-change-in-production';
//   3. compared API keys with Array.includes (not timing-safe).
// All three were remediated (#486 channel visibility, #503 per-key ACL,
// #536 JWT removal + timing-safe compare). ws-server.ts self-executes main()
// and cannot be imported, so — like ecosystem-config.test.ts (#190) — this
// suite scans the source to make sure the vulnerable patterns never return,
// and re-pins the anonymous-principal policy in lib/ws-acl.

import {
  WS_PUBLIC_CHANNELS,
  WS_PRIVATE_CHANNELS,
  resolveAllowedChannels,
  partitionSubscribe,
} from '@/lib/ws-acl';

const wsServerPath = path.resolve(__dirname, '..', 'ws-server.ts');
const wsServerSource = fs.readFileSync(wsServerPath, 'utf-8');
const envSchemaPath = path.resolve(__dirname, '..', 'lib', 'env.ts');
const envSchemaSource = fs.readFileSync(envSchemaPath, 'utf-8');

describe('ws-server.ts — #444 vulnerable patterns must never return', () => {
  it('has no hardcoded JWT secret fallback', () => {
    expect(wsServerSource).not.toContain('dev-secret-change-in-production');
    expect(wsServerSource).not.toMatch(/JWT_SECRET\s*=\s*process\.env/);
  });

  it('does not verify JWTs at all (no JWT issuer exists in this codebase)', () => {
    expect(wsServerSource).not.toMatch(/require\(['"]jsonwebtoken['"]\)/);
    expect(wsServerSource).not.toMatch(/from ['"]jsonwebtoken['"]/);
    expect(wsServerSource).not.toMatch(/jwt\.verify/);
  });

  it('never derives a signing secret from an API key', () => {
    expect(wsServerSource).not.toMatch(/API_KEYS\?\.split\(.*\)\[0\]/);
  });

  it('compares master API keys with crypto.timingSafeEqual', () => {
    expect(wsServerSource).toContain('crypto.timingSafeEqual');
    expect(wsServerSource).not.toMatch(/apiKeys\.includes\(/);
  });

  it('gates private-channel broadcasts on authentication', () => {
    expect(wsServerSource).toMatch(/PRIVATE_CHANNELS\.has\(channel\) && !ws\.isAuthenticated/);
  });

  it('confines anonymous default subscriptions to the public channels', () => {
    // #352 reshaped this into a conditional: with auth required (the default
    // and the only production-legal mode) anonymous sockets still get exactly
    // PUBLIC_CHANNELS; the WS_ALL_CHANNELS branch is reachable only via the
    // explicit WS_AUTH_REQUIRED=false dev opt-out.
    expect(wsServerSource).toMatch(
      /clientSubscriptions\.set\(\s*ws,\s*new Set\(WS_AUTH_REQUIRED \? PUBLIC_CHANNELS : WS_ALL_CHANNELS\)\s*\)/
    );
  });

  it('env schema no longer recognizes a JWT_SECRET variable', () => {
    expect(envSchemaSource).not.toMatch(/JWT_SECRET\s*:/);
  });
});

describe('ws-server.ts — #352 WS_AUTH_REQUIRED=false dev opt-out', () => {
  // #352: local development broke when the server demanded a credential the
  // dev frontend did not have. The fix keeps auth ON by default but makes the
  // pre-existing WS_AUTH_REQUIRED=false opt-out actually disable it: trusted
  // sockets, full channel set, no 1008 on a bogus dev api_key param.
  //
  // #162: the decision itself moved into lib/ws-auth-policy.ts
  // (resolveWsAuthRequired), hard-gated on NODE_ENV so the opt-out can never
  // take effect in production. See __tests__/lib/ws-auth-policy.test.ts for
  // the behavioral coverage of that decision; these source-scan assertions
  // just confirm ws-server.ts actually wires the resolver in.
  it('derives WS_AUTH_REQUIRED from the fail-secure resolveWsAuthRequired helper', () => {
    expect(wsServerSource).toMatch(/from ['"]\.\/lib\/ws-auth-policy['"]/);
    expect(wsServerSource).toContain('resolveWsAuthRequired(process.env)');
    // The old direct env read must not remain — it bypassed the
    // production hard-gate.
    expect(wsServerSource).not.toContain(
      "process.env.WS_AUTH_REQUIRED !== 'false'"
    );
  });

  it('trusts sockets only when auth is explicitly disabled', () => {
    expect(wsServerSource).toContain('ws.isAuthenticated = !WS_AUTH_REQUIRED');
    expect(wsServerSource).toMatch(
      /ws\.allowedChannels = WS_AUTH_REQUIRED\s*\?\s*new Set<string>\(PUBLIC_CHANNELS\)\s*:\s*new Set<string>\(WS_ALL_CHANNELS\)/
    );
  });

  it('skips handshake api_key rejection when auth is disabled', () => {
    expect(wsServerSource).toContain('if (apiKeyParam && WS_AUTH_REQUIRED)');
  });

  it('logs a loud startup warning when auth is disabled', () => {
    expect(wsServerSource).toContain('ws_auth_disabled_dev_only');
  });

  it('logs a distinct warning when the opt-out is ignored in production', () => {
    expect(wsServerSource).toContain('ws_auth_disable_ignored_in_production');
    expect(wsServerSource).toContain('wsAuthResolution.ignoredInProduction');
  });
});

describe('ws-server.ts — #975 DB API keys verified against key_hash, not plaintext', () => {
  // ws-server.ts self-executes and cannot be imported (see file banner), so
  // this is a source scan like the #444 suite above: it pins the SQL shape
  // of authenticateWsKey's DB lookup rather than exercising it at runtime.
  it('hashes the presented token before querying the DB', () => {
    expect(wsServerSource).toContain("import { hashApiKey } from './lib/api-keys'");
    expect(wsServerSource).toMatch(/const tokenHash = hashApiKey\(token\)/);
  });

  it('matches on key_hash (with a time-boxed NULL-key_hash plaintext fallback), never plaintext key alone', () => {
    expect(wsServerSource).toMatch(
      /WHERE is_active = true AND \(key_hash = \$1 OR \(key_hash IS NULL AND key = \$2\)\)/
    );
    // The pre-#975 vulnerable query (plaintext-only, no key_hash arm) must
    // never return.
    expect(wsServerSource).not.toMatch(/WHERE\s+key\s*=\s*\$1\s+AND\s+is_active\s*=\s*true/);
  });
});

describe('ws-acl — #444 anonymous sockets can never reach private ops channels', () => {
  it('every channel named in #444 is private, none is public', () => {
    for (const ch of ['metrics', 'incidents', 'peers', 'health']) {
      expect(WS_PRIVATE_CHANNELS).toContain(ch);
      expect(WS_PUBLIC_CHANNELS).not.toContain(ch);
    }
  });

  it('anonymous allowed set contains no private channel', () => {
    const anon = resolveAllowedChannels({ kind: 'anonymous' });
    for (const ch of WS_PRIVATE_CHANNELS) {
      expect(anon.has(ch)).toBe(false);
    }
  });

  it("anonymous subscribe is denied for every private channel, even via 'all'", () => {
    const anon = resolveAllowedChannels({ kind: 'anonymous' });
    const explicit = partitionSubscribe(anon, [...WS_PRIVATE_CHANNELS]);
    expect(explicit.granted).toEqual([]);
    expect(explicit.denied.sort()).toEqual([...WS_PRIVATE_CHANNELS].sort());
    const wildcard = partitionSubscribe(anon, ['all']);
    for (const ch of WS_PRIVATE_CHANNELS) {
      expect(wildcard.granted).not.toContain(ch);
    }
  });
});

// #1090: ws defaults maxPayload to 100 MiB, buffered before auth/rate checks.
describe('ws-server maxPayload (#1090)', () => {
  it('caps inbound frames via WS_MAX_MSG_BYTES (default 64 KiB)', () => {
    const src = fs.readFileSync(wsServerPath, 'utf8');
    const ctor = src.match(/new WebSocketServer\(\{[\s\S]*?\}\);/);
    expect(ctor?.[0]).toMatch(/maxPayload:\s*parseInt\(process\.env\.WS_MAX_MSG_BYTES \|\| '65536', 10\)/);
  });
});

describe('ws-server — Origin validation wiring', () => {
  it('imports and uses the WS origin policy helper', () => {
    expect(wsServerSource).toContain("from './lib/ws-origin-policy'");
    expect(wsServerSource).toContain('resolveWsOriginAllowed');
    expect(wsServerSource).toContain('resolveWsAllowedOriginsConfig');
  });

  it('resolves WS_ALLOWED_ORIGINS with blank-safe fallback to CORS_ALLOWED_ORIGINS', () => {
    expect(wsServerSource).toContain('resolveWsAllowedOriginsConfig({');
    expect(wsServerSource).toContain('WS_ALLOWED_ORIGINS: process.env.WS_ALLOWED_ORIGINS');
    expect(wsServerSource).toContain('CORS_ALLOWED_ORIGINS: process.env.CORS_ALLOWED_ORIGINS');
    expect(wsServerSource).not.toMatch(/process\.env\.WS_ALLOWED_ORIGINS\s*\?\?\s*process\.env\.CORS_ALLOWED_ORIGINS/);
  });

  it('wires verifyClient as async callback before connection handling', () => {
    expect(wsServerSource).toMatch(/new WebSocketServer\(\{[\s\S]*?verifyClient\s*:\s*\(/);
    expect(wsServerSource).toMatch(/verifyClient[\s\S]*?callback:\s*\(res:\s*boolean,\s*code\?:\s*number,\s*message\?:\s*string\)\s*=>\s*void/);
  });

  it('rejects invalid origins with HTTP 403 and generic message', () => {
    expect(wsServerSource).toContain("finish(false, 403, 'Forbidden')");
  });

  it('logs rejected origins without exposing auth tokens', () => {
    expect(wsServerSource).toContain('ws_origin_rejected');
    expect(wsServerSource).toMatch(/origin:\s*safeForLog\(origin\)/);
    expect(wsServerSource).not.toMatch(/token:\s*safeForLog/);
  });
});

describe('ws-server — safe send wiring (Step 3.1)', () => {
  it('uses safe send helper instead of raw ws.send', () => {
    expect(wsServerSource).toContain("from './lib/ws-safe-send'");
    expect(wsServerSource).toContain('function wsSend(');
    expect(wsServerSource).not.toMatch(/\bws\.send\(/);
  });

  it('broadcast and snapshot use isolated wsSend calls', () => {
    expect(wsServerSource).toMatch(/wsSend\(ws, frameForSocket\(channel, entry, ws, filteredFrameMemo\), `broadcast:\$\{channel\}`/);
    expect(wsServerSource).toMatch(/wsSend\(ws, frameForSocket\(channel, entry, ws, filteredFrameMemo\), `snapshot:\$\{channel\}`/);
  });
});

describe('ws-server — socket cleanup wiring (Step 3.2)', () => {
  it('uses shared idempotent cleanup for close and error', () => {
    expect(wsServerSource).toContain("from './lib/ws-socket-cleanup'");
    expect(wsServerSource).toContain('cleanupWsSocket(ws, cleanupState, wss.clients.size)');
    expect(wsServerSource).not.toMatch(/ws\.on\('error'[\s\S]*?connectionTracker\.release/);
  });
});

describe('ws-server — shutdown/lifecycle wiring (Step 3.3)', () => {
  it('uses lifecycle helper and shutdown guard', () => {
    expect(wsServerSource).toContain("from './lib/ws-lifecycle'");
    expect(wsServerSource).toContain('const lifecycle = new WsLifecycle()');
    expect(wsServerSource).toContain('if (shutdownPromise) return shutdownPromise;');
    expect(wsServerSource).toContain('if (!lifecycle.beginShutdown()) return shutdownPromise ?? Promise.resolve();');
  });

  it('tracks periodic intervals and clears timers on shutdown', () => {
    expect(wsServerSource).toContain("lifecycle.trackInterval(setInterval(");
    expect(wsServerSource).toContain("lifecycle.trackTimeout(setTimeout(");
    expect(wsServerSource).toContain('lifecycle.clearAllTimers();');
    expect(wsServerSource).toContain('statsNotifyTimer = null;');
    expect(wsServerSource).toContain('nodesNotifyTimer = null;');
  });

  it('guards periodic work and listener restart on shuttingDown', () => {
    expect(wsServerSource).toContain("if (lifecycle.shuttingDown || broadcastTickInFlight) return;");
    expect(wsServerSource).toContain("if (lifecycle.shuttingDown) return;");
    expect(wsServerSource).toContain("if (lifecycle.shuttingDown || statsNotifyTimer) return;");
    expect(wsServerSource).toContain("if (lifecycle.shuttingDown || snapshotRefresh) return;");
  });

  it('closes listener and prevents reconnect during shutdown', () => {
    expect(wsServerSource).toContain('const clientToClose = listenClient;');
    expect(wsServerSource).toContain('listenClient = null;');
    expect(wsServerSource).toContain('clientToClose.removeAllListeners()');
    expect(wsServerSource).toContain('await clientToClose.end()');
  });

  it('uses bounded shutdown and exits once via guarded timeout', () => {
    expect(wsServerSource).toContain('WS_SHUTDOWN_TIMEOUT_MS');
    expect(wsServerSource).toContain('runWithTimeout(shutdownPromise');
    expect(wsServerSource).toContain("process.exit(result.status === 'timeout' ? 1 : 0);");
  });

  it('signal handlers route through shared shutdown', () => {
    expect(wsServerSource).toContain("process.on('SIGTERM', () => { void shutdown('SIGTERM'); });");
    expect(wsServerSource).toContain("process.on('SIGINT',  () => { void shutdown('SIGINT'); });");
  });
});
