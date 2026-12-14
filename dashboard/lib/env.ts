/**
 * XDC SkyNet - Environment Validation
 * Validates all required environment variables on startup using zod.
 *
 * Two usage patterns:
 *   import { env } from '@/lib/env'          // direct parsed object (fail-fast)
 *   import { getEnv } from '@/lib/env'       // lazy-init getter (legacy compat)
 *
 * feat(#164): strict env typing — all process.env accesses go through this module.
 */

import { z } from 'zod';

// =============================================================================
// Environment Schema
// =============================================================================

const urlList = z.string().refine(
  (v) => {
    const parts = v.split(',').map((x) => x.trim()).filter(Boolean);
    return parts.length > 0 && parts.every((x) => z.string().url().safeParse(x).success);
  },
  { message: 'Invalid url (or comma-separated url list)' }
);

const envSchema = z.object({
  // Required
  DATABASE_URL: z.string().min(1, 'DATABASE_URL is required'),
  API_KEYS: z.string().min(1, 'API_KEYS is required'),

  // Optional with defaults
  NODE_ENV: z.enum(['development', 'production', 'test']).default('development'),
  PORT: z.coerce.number().default(3005),
  WS_PORT: z.coerce.number().default(3006),
  DB_SCHEMA: z.string().default('skynet'),

  // RPC endpoints
  //
  // #827: these previously defaulted to 'https://new.xdcrpc.com' and
  // 'https://apothem.xdcrpc.com', both of which return HTTP 502 on every
  // real JSON-RPC call (confirmed 2026-07-28 with POST eth_chainId, not just
  // a GET — the hosts serve a misleading 200 on bare GET, so a naive
  // liveness check misses the outage entirely). Because these are zod
  // `.default()` values they do not merely cover an unset var — they
  // actively win whenever the var is absent, so a fresh clone, CI run, or
  // container without an explicit override silently talked to a dead
  // upstream and 502'd at request time instead of failing at startup.
  //
  // We keep defaults (rather than making the vars required) to stay
  // consistent with this codebase's existing degrade-gracefully posture
  // (DB circuit breaker, multi-endpoint RPC failover in nodes/status and
  // fleet/status, etc.) and to avoid a startup crash in any fresh clone, CI
  // run, or preview deploy that never set these vars — the defaults now
  // point at hosts confirmed working with a real POST eth_chainId call.
  // #1142: each may be a comma-separated list of URLs (failover); a single URL is unchanged.
  XDC_RPC_URL: urlList.default('https://rpc.xdc.network'),
  XDC_APOTHEM_RPC_URL: urlList.default('https://rpc.apothem.network'),
  // #1192: net2030 has no public default; unset = no live RPC for chain 2030.
  XDC_NET2030_RPC_URL: urlList.optional(),
  RPC_URL: z.string().optional(),
  ERIGON_RPC_URL: z.string().optional(),
  GETH_RPC_URL: z.string().optional(),
  NETHERMIND_RPC_URL: z.string().optional(),
  RETH_RPC_URL: z.string().optional(),

  // Optional Redis
  REDIS_URL: z.string().optional(),

  // Optional rate limiting
  RATE_LIMIT_WINDOW_MS: z.coerce.number().optional().default(60000),
  RATE_LIMIT_MAX_REQUESTS: z.coerce.number().optional().default(120),
  RATE_LIMIT_PUBLIC: z.coerce.number().optional().default(600),
  RATE_LIMIT_AUTHENTICATED: z.coerce.number().optional().default(1200),
  RATE_LIMIT_HEARTBEAT: z.coerce.number().optional().default(600),
  // #1046: trusted reverse-proxy hop count for X-Real-IP/X-Forwarded-For.
  // 0 (default) = untrusted; production behind our nginx front sets 1.
  // Read directly via process.env in lib/rate-limiter.ts (not via this
  // parsed object), matching the other RATE_LIMIT_* entries above.
  RATE_LIMIT_TRUST_PROXY_HOPS: z.coerce.number().optional().default(0),
  // Trusted proxy source CIDRs/IPs (comma-separated). Forwarded headers are
  // trusted only when the immediate peer matches this list AND hops >= 1.
  TRUSTED_PROXY_CIDRS: z.string().optional(),

  // Optional database pool — keep the dashboard process conservative so the
  // deployed stack (Next.js + WebSocket + ethstats + workers) stays
  // well under Postgres max_connections (100). See lib/db/pool.ts.
  //
  // #818: this is a per-process cap, and getPool() is a per-process singleton
  // — the web process (Next.js) and worker.ts each hold their own instance.
  // Budget @ max_connections=100 (checked via `SHOW max_connections`):
  //   web process pool ............ 20  (this setting)
  //   worker.ts pool ............... 20  (this setting, separate process)
  //   ws-server.ts .................. 5  (own pool, ecosystem.config.js)
  //   ethstats-server.ts ............ 5  (own pool)
  //   geo-enrich-worker.ts .......... 3  (own pool)
  //   p2p-crawler-worker.ts ......... 3  (own pool)
  //   psql / manual admin sessions ..~10  (reserve)
  //   ------------------------------------
  //   total ceiling ................ 66  (34 free for bursts/retries)
  // Was 10 (pg's implicit default) prior to #818, which was sized for a
  // single-consumer world before the 17 ad-hoc `new Pool()` route files
  // (default max 10 each, up to ~170 possible connections) were found
  // bypassing this singleton entirely.
  DB_POOL_MAX: z.coerce.number().optional().default(20),
  DB_POOL_MIN: z.coerce.number().optional().default(5),
  DB_CONNECTION_TIMEOUT: z.coerce.number().optional().default(10000),
  DB_IDLE_TIMEOUT: z.coerce.number().optional().default(30000),
  DB_ACQUIRE_TIMEOUT: z.coerce.number().optional().default(10000),
  DB_STATEMENT_TIMEOUT: z.coerce.number().optional().default(30000),

  // Optional notifications
  SMTP_HOST: z.string().optional(),
  SMTP_PORT: z.coerce.number().optional(),
  SMTP_USER: z.string().optional(),
  SMTP_PASS: z.string().optional(),
  SMTP_FROM: z.string().optional(),
  TELEGRAM_BOT_TOKEN: z.string().optional(),
  TELEGRAM_CHAT_ID: z.string().optional(),
  SLACK_WEBHOOK_URL: z.string().optional(),
  ALERT_WEBHOOK_URL: z.string().optional(),
  ALERT_EMAIL: z.string().optional(),
  WEBHOOK_URL: z.string().optional(),
  WEBHOOK_SECRET: z.string().optional(),

  // Optional alert thresholds
  ALERT_OFFLINE_MINUTES: z.coerce.number().optional().default(5),
  ALERT_SYNC_STALL_MINUTES: z.coerce.number().optional().default(10),
  ALERT_PEER_DROP_THRESHOLD: z.coerce.number().optional().default(2),
  ALERT_COOLDOWN_MINUTES: z.coerce.number().optional().default(30),

  // Optional features
  ENABLE_WEBSOCKET: z.coerce.boolean().optional().default(true),
  ENABLE_METRICS_COLLECTION: z.coerce.boolean().optional().default(true),
  ENABLE_RATE_LIMIT: z.enum(['true', 'false']).optional().default('true'),
  REQUIRE_WS_AUTH: z.enum(['true', 'false']).optional().default('true'),
  WS_MAX_CLIENTS: z.coerce.number().optional().default(1000),

  // Optional CORS
  CORS_ALLOWED_ORIGINS: z.string().optional(),
  ALLOWED_ORIGINS: z.string().optional(),
  // WS origin allowlist (browser Origin header). Falls back to CORS_ALLOWED_ORIGINS.
  WS_ALLOWED_ORIGINS: z.string().optional(),

  // Optional logging
  LOG_LEVEL: z.enum(['debug', 'info', 'warn', 'error']).optional().default('info'),
  APP_VERSION: z.string().optional(),

  // Optional shutdown
  SHUTDOWN_TIMEOUT: z.coerce.number().optional().default(30000),

  // Optional paths / discovery
  KNOWN_ADDRESSES_PATH: z.string().optional(),
  MIGRATIONS_DIR: z.string().optional(),
  PLAYBOOK_PATH: z.string().optional(),
  NAME_RESOLVER_TTL_MS: z.coerce.number().optional().default(3600000),

  // Optional auth
  ADMIN_API_KEY: z.string().optional(),
  ADMIN_SECRET: z.string().optional(),
  DASHBOARD_API_KEY: z.string().optional(),
  CLEANUP_SECRET: z.string().optional(),

  // Optional URLs
  NEXTAUTH_URL: z.string().optional(),
  NEXT_PUBLIC_APP_URL: z.string().optional(),
  NEXT_PUBLIC_WS_URL: z.string().optional(),
  NEXT_PUBLIC_BUILD_SHA: z.string().optional(),
  DASHBOARD_URL: z.string().optional(),
  AGENT_INSTALL_URL: z.string().optional(),
  PROMETHEUS_URL: z.string().optional(),

  // Optional collection intervals
  COLLECTOR_INTERVAL: z.coerce.number().optional().default(30000),
  HEALTH_INTERVAL: z.coerce.number().optional().default(60000),

  // Optional node identity (for agent deployments)
  NODE_NAME: z.string().optional(),
  CORS_ORIGINS: z.string().optional(),

  // Optional GitHub developer-activity ingestion (#757)
  GITHUB_ORG: z.string().optional().default('XDCIndia'),
  GITHUB_TOKEN: z.string().optional(),

  // Optional DefiLlama peer-chain comparables ingestion (#678)
  // Comma-separated DefiLlama chain names; defaults in lib/defillama.ts.
  PEER_CHAINS: z.string().optional(),

  // Optional network economics (#674)
  // Share of transaction fees treated as burned (0..1); burn behavior is
  // network/version specific so operators pin it explicitly. Default 0.
  XDC_FEE_BURN_FRACTION: z.coerce.number().min(0).max(1).optional().default(0),

  // Optional /stats stale-node threshold (#878)
  // Nodes whose `last_seen` is older than this are hidden from the /stats
  // node list AND excluded from the recomputed network-summary tiles (see
  // lib/stats-payload.ts) — deletion isn't durable (lib/ethstats-ingest.ts
  // upserts on (name, chain_id), so a reconnecting peer recreates its own
  // stale row), so this is a read-time filter, not a cleanup job. One value
  // consumed by both the /stats SSR snapshot and the WS broadcast so they
  // can't apply different thresholds. `.int().positive()` because it is
  // interpolated straight into an `INTERVAL 'N minutes'` SQL literal (see
  // STATS_NODES_SQL) — never a raw process.env passthrough.
  STATS_STALE_NODE_MINUTES: z.coerce.number().int().positive().optional().default(15),

  // Optional custom chain registry file (#1136), merged over built-ins at
  // server start by lib/chains-custom.ts. See docs/ADD-A-CHAIN.md.
  CUSTOM_CHAINS_FILE: z.string().min(1).optional(),
});

export type ValidatedEnv = z.infer<typeof envSchema>;

// =============================================================================
// Fail-fast parse — used at module load time for server-side code
// Import this in lib/ and app/api/ files that run server-side only.
// =============================================================================

function parseEnv(): ValidatedEnv {
  const result = envSchema.safeParse(process.env);

  if (!result.success) {
    const issues = result.error.issues;

    // Use console.error directly — logger may not be initialised yet
    console.error('\nEnvironment Validation Failed\n');
    console.error('The following environment variables have issues:\n');

    for (const issue of issues) {
      const path = issue.path.join('.');
      console.error(`  ${path}: ${issue.message}`);
    }

    console.error('\nRequired environment variables:');
    console.error('  DATABASE_URL - PostgreSQL connection string');
    console.error('  API_KEYS     - Comma-separated list of API keys\n');

    // #461 — fail closed: use the normalized predicate so a typo'd or
    // whitespace-padded NODE_ENV (e.g. 'production ') can never slide past an
    // exact === 'production' check and boot with placeholder secrets.
    if (!allowsInsecureDevFallback(process.env['NODE_ENV'])) {
      throw new Error('Environment validation failed — refusing to start with missing env vars (NODE_ENV is not development/test)');
    }

    // In development/test, warn and fall back to safe defaults so the dev
    // server still starts without a full .env file.
    console.warn('Running with partial configuration in development/test mode\n');

    return {
      // #828/#827: this dev-mode fallback caused a production outage on
      // 2026-07-28 — Postgres here listens on 5433, not the pg default 5432,
      // and a stripped DATABASE_URL (see ecosystem.config.js history) fell
      // all the way through to this literal. Matching the real local port
      // means an accidental fallback in dev/test still points somewhere
      // connectable instead of guaranteeing ECONNREFUSED.
      DATABASE_URL: 'postgresql://localhost:5433/skynet',
      API_KEYS: 'dev_key_not_for_production',
      NODE_ENV: 'development',
      PORT: 3005,
      WS_PORT: 3006,
      DB_SCHEMA: 'skynet',
      XDC_RPC_URL: 'https://rpc.xdc.network',
      XDC_APOTHEM_RPC_URL: 'https://rpc.apothem.network',
      RATE_LIMIT_WINDOW_MS: 60000,
      RATE_LIMIT_MAX_REQUESTS: 120,
      RATE_LIMIT_PUBLIC: 600,
      RATE_LIMIT_AUTHENTICATED: 1200,
      RATE_LIMIT_HEARTBEAT: 600,
      RATE_LIMIT_TRUST_PROXY_HOPS: 0,
      DB_POOL_MAX: 20,
      DB_POOL_MIN: 5,
      DB_CONNECTION_TIMEOUT: 10000,
      DB_IDLE_TIMEOUT: 30000,
      DB_ACQUIRE_TIMEOUT: 10000,
      DB_STATEMENT_TIMEOUT: 30000,
      ENABLE_RATE_LIMIT: 'true' as const,
      REQUIRE_WS_AUTH: 'true' as const,
      ENABLE_WEBSOCKET: true,
      ENABLE_METRICS_COLLECTION: true,
      WS_MAX_CLIENTS: 1000,
      LOG_LEVEL: 'info' as const,
      SHUTDOWN_TIMEOUT: 30000,
      ALERT_OFFLINE_MINUTES: 5,
      ALERT_SYNC_STALL_MINUTES: 10,
      ALERT_PEER_DROP_THRESHOLD: 2,
      ALERT_COOLDOWN_MINUTES: 30,
      NAME_RESOLVER_TTL_MS: 3600000,
      COLLECTOR_INTERVAL: 30000,
      HEALTH_INTERVAL: 60000,
      GITHUB_ORG: 'XDCIndia',
      XDC_FEE_BURN_FRACTION: 0,
      STATS_STALE_NODE_MINUTES: 15,
    };
  }

  // #135 — deprecation warning for the legacy RPC_URL name.
  // RPC_URL is canonical; XDC_RPC_URL is kept for backward compatibility and
  // will be removed after v0.4.0. Operators still using the old name see this
  // warning once at startup.
  if (process.env.XDC_RPC_URL && !process.env.RPC_URL) {
    console.warn('XDC_RPC_URL is deprecated; rename to RPC_URL');
  }

  return result.data;
}

/**
 * Parsed and validated environment.
 * Fails fast on startup in production if required vars are missing.
 * Falls back to dev defaults in development/test.
 */
export const env: ValidatedEnv = parseEnv();

// =============================================================================
// Legacy lazy-init getter (kept for backward compatibility)
// =============================================================================

export function validateEnvironment(): ValidatedEnv {
  return env;
}

export function getEnv(): ValidatedEnv {
  return env;
}

// =============================================================================
// Convenience predicates
// =============================================================================

export function isDevelopment(): boolean {
  return env.NODE_ENV === 'development';
}

export function isProduction(): boolean {
  return env.NODE_ENV === 'production';
}

export function isTest(): boolean {
  return env.NODE_ENV === 'test';
}

/**
 * Returns true when the environment clearly indicates development/test mode,
 * allowing insecure dev defaults to be used. Returns false for anything that
 * looks like production (including typo'd or whitespace-padded values).
 */
export function allowsInsecureDevFallback(nodeEnv?: string): boolean {
  const normalized = nodeEnv?.trim().toLowerCase() ?? '';
  return normalized === '' || normalized === 'development' || normalized === 'test';
}
