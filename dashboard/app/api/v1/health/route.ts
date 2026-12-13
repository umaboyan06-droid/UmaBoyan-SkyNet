/**
 * GET /api/v1/health
 *
 * Comprehensive health endpoint — no auth required.
 * Load balancers, UptimeRobot, Prometheus blackbox, CI smoke-tests, and the
 * external dead-man's switch (scripts/dead-mans-switch.mjs, #690) all hit
 * this unauthenticated.
 *
 * Response shape:
 *   { "status": "ok"|"degraded"|"down",
 *     "checks": { "db":{...}, "db_write":{...}, "ws":{...}, "jobs":{...}, "ingestion":{...} },
 *     "chain": {                       // #690 ingest pipeline freshness
 *       "last_block_ingested": 89234567,
 *       "last_ingest_at": "2026-07-26T16:00:00.000Z",
 *       "lag_seconds": 12 },
 *     "components": {                  // #690 per-component up/down
 *       "database":  "up"|"degraded"|"down"|"unknown",
 *       "db_write":  "...",            // #809/D-02, see below
 *       "websocket": "...",
 *       "collector": "...",
 *       "ingestor":  "...",
 *       "worker":    "..." },
 *     "version": "<git-sha>",
 *     "uptime": <seconds> }
 *
 * #809/D-02: `checks.db` / `components.database` only prove the DB is
 * *readable*. `checks.db_write` / `components.db_write` additionally prove
 * the DB is *writable* — a real, committed upsert against the dedicated
 * single-row `skynet.health_probe` table (migration 220). Reads can keep
 * succeeding while writes fail (full WAL disk, read-only tablespace,
 * revoked INSERT/UPDATE grants, forced read-only mode, a promoted
 * read-replica, ...), so the two are reported separately: a broken write
 * path alone reports `degraded`/503 ("up but unhealthy"), never `ok`/200.
 *
 * HTTP codes:
 *   200 → ok
 *   503 → degraded (includes ingest pipeline lagging/stalled, or the DB
 *         write probe failing while reads still succeed)
 *   500 → down (DB unreachable for reads)
 */
import { NextResponse } from 'next/server';
import { buildHealthPayload } from '@/lib/health';
import { logger } from '@/lib/logger';

export const dynamic = 'force-dynamic'; // never cache; always live
export const runtime = 'nodejs';       // needs net.Socket for WS check

const STATUS_TO_HTTP: Record<string, number> = {
  ok: 200,
  degraded: 503,
  down: 500,
};

export async function GET() {
  try {
    const payload = await buildHealthPayload();
    const httpStatus = STATUS_TO_HTTP[payload.status] ?? 200;

    if (payload.status !== 'ok') {
      logger.warn('Health degraded', { status: payload.status, checks: payload.checks });
    }

    return NextResponse.json(payload, { status: httpStatus });
  } catch (err) {
    logger.error('Health endpoint unhandled error', err as Error);
    return NextResponse.json(
      {
        status: 'down',
        checks: {
          db: { status: 'fail', detail: 'health check failed' },
          db_write: { status: 'fail', detail: 'health check failed' },
          ws: { status: 'fail' },
          jobs: { status: 'fail' },
          ingestion: { status: 'fail' },
        },
        chain: { last_block_ingested: null, last_ingest_at: null, lag_seconds: null },
        components: { database: 'down', db_write: 'down', websocket: 'unknown', collector: 'unknown', ingestor: 'unknown', worker: 'unknown' },
        version: process.env.NEXT_PUBLIC_BUILD_SHA ?? 'unknown',
        uptime: Math.floor(process.uptime()),
      },
      { status: 500 }
    );
  }
}
