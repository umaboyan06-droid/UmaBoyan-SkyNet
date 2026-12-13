/**
 * XDC SkyNet - Shared database pool singleton
 *
 * Both lib/db/client.ts and lib/db/resilient-client.ts import this module so
 * the dashboard process owns exactly one pg.Pool. Previously each module lazily
 * created its own pool, which could sum to 40 connections per process. With
 * Postgres max_connections at 100 and several long-running sidecars, the
 * per-process limit is kept conservative (default max 20, see lib/env.ts for
 * the full connection budget) to avoid exhausting the DB.
 *
 * #818: this singleton is per *process*, not per app — worker.ts imports the
 * same module but runs in a separate Node process, so it gets its own pool
 * instance with its own `max`. Sizing must account for both, plus ws-server.ts,
 * ethstats-server.ts, geo-enrich-worker.ts, and p2p-crawler-worker.ts, each of
 * which instantiate their own small dedicated pool (see ecosystem.config.js).
 *
 * Prior to #818, 17 API route files under app/api/ bypassed this singleton
 * entirely with their own module-scoped `new Pool()` (pg default max 10, no
 * error handler), which could sum to ~170 connections against this same
 * server and caused repeated "sorry, too many clients already" failures in
 * production. They have been migrated to use this singleton via the
 * `query`/`queryOne`/`queryAll`/`withTransaction` helpers in lib/db — see the
 * #818 PR for the one exception (health-score/route.ts, tracked under #820).
 */

import { Pool } from 'pg';
import { env } from '../env';
import { assertValidDbSchema } from './schema-name';

const DATABASE_URL = env.DATABASE_URL;
const DB_SCHEMA = assertValidDbSchema(env.DB_SCHEMA);

export const POOL_CONFIG = {
  max: env.DB_POOL_MAX,
  min: env.DB_POOL_MIN,
  idleTimeoutMillis: env.DB_IDLE_TIMEOUT,
  connectionTimeoutMillis: env.DB_CONNECTION_TIMEOUT,
  acquireTimeoutMillis: env.DB_ACQUIRE_TIMEOUT,
};

export const DEFAULT_STATEMENT_TIMEOUT = env.DB_STATEMENT_TIMEOUT;

let pool: Pool | null = null;

export function getPool(): Pool {
  if (!pool) {
    pool = new Pool({
      connectionString: DATABASE_URL,
      ...POOL_CONFIG,
      // #449: apply statement_timeout as a startup parameter on every pooled
      // connection so both the plain client and the resilient client are
      // covered — not just the queries that SET it explicitly.
      statement_timeout: DEFAULT_STATEMENT_TIMEOUT,
      // #449: set search_path as a startup parameter instead of firing
      // `SET search_path` from pool.on('connect') — the pool does not await
      // that query before handing the client to a waiting caller (racy), and
      // a fire-and-forget query with no .catch is an unhandled rejection.
      options: `-c search_path=${DB_SCHEMA},public`,
    });

    // Handle pool errors
    pool.on('error', (err: Error) => {
      console.error('Unexpected error on idle PostgreSQL client', err);
    });
  }
  return pool;
}

export function isPoolInitialized(): boolean {
  return pool !== null;
}

export async function closePool(): Promise<void> {
  if (pool) {
    await pool.end();
    pool = null;
  }
}
