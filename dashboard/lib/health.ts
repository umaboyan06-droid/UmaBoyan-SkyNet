/**
 * Health-check primitives for /api/v1/health.
 *
 * Keeps the route handler thin and each check independently testable.
 * No auth is required on the health endpoint — load balancers and
 * monitoring systems (e.g. UptimeRobot, Prometheus blackbox) hit it
 * unauthenticated.
 */

import { query } from './db';
import { logger } from './logger';
// #690: self-monitoring — ingestor lag + component liveness for the beacon.
import {
  computeIngestorLag,
  getSelfMetricRows,
  getWorkerHealth,
  freshnessStatus,
  SELF_METRIC,
  INGESTOR_LAG_WARN_SECONDS,
  INGESTOR_LAG_CRIT_SECONDS,
  COLLECTOR_STALE_WARN_SECONDS,
  COLLECTOR_STALE_CRIT_SECONDS,
  WORKER_STALE_WARN_SECONDS,
  WORKER_STALE_CRIT_SECONDS,
  type ComponentStatus,
} from './self-monitor';
import * as net from 'net';
import { maxCollectedAt } from '@/lib/db/queries/node-metrics-internal';

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

export type CheckStatus = 'ok' | 'degraded' | 'fail';

export interface CheckResult {
  status: CheckStatus;
  latency_ms?: number;
  detail?: string | number | Record<string, unknown>;
}

export interface HealthPayload {
  status: 'ok' | 'degraded' | 'down';
  checks: {
    db: CheckResult;
    /** #809/D-02: write-path probe — see checkDatabaseWrite(). */
    db_write: CheckResult;
    ws: CheckResult;
    /** Background worker/scheduler liveness (actual worker heartbeat). */
    jobs: CheckResult;
    /** Metrics ingestion freshness (recent node_metrics writes). */
    ingestion: CheckResult;
  };
  /** #690: ingest pipeline freshness — what external probes key on. */
  chain: {
    last_block_ingested: number | null;
    last_ingest_at: string | null;
    lag_seconds: number | null;
  };
  /** #690: per-component up/down for the "who watches the watcher" view. */
  components: {
    database: ComponentStatus;
    /** #809/D-02: reported separately from `database` — a read-only
     *  failure mode (broken writes, healthy reads) must be tellable apart
     *  from a fully-down database. */
    db_write: ComponentStatus;
    websocket: ComponentStatus;
    collector: ComponentStatus;
    ingestor: ComponentStatus;
    worker: ComponentStatus;
  };
  version: string;
  uptime: number;
}

// ---------------------------------------------------------------------------
// Individual checks
// ---------------------------------------------------------------------------

/** Verifies DB reachability with a hard 1 s timeout. */
export async function checkDatabase(): Promise<CheckResult> {
  const start = Date.now();
  try {
    // AbortController-style timeout: race the query against a 1 s timer
    const result = await Promise.race<CheckResult>([
      (async () => {
        const rows = await query<{ node_count: string }>(
          'SELECT COUNT(*) AS node_count FROM skynet.nodes'
        );
        return {
          status: 'ok' as const,
          latency_ms: Date.now() - start,
          detail: { node_count: parseInt(rows.rows[0]?.node_count ?? '0', 10) },
        };
      })(),
      new Promise<CheckResult>((_, reject) =>
        setTimeout(() => reject(new Error('DB timeout')), 1000)
      ),
    ]);
    return result;
  } catch (err) {
    logger.warn('Health: DB check failed', { error: String(err) });
    return {
      status: 'fail',
      latency_ms: Date.now() - start,
      detail: 'database check failed',
    };
  }
}

/**
 * Verifies the DB *write* path with a hard 1 s timeout — issue #809 (D-02).
 *
 * `checkDatabase()` above only proves reads work, which is nearly worthless
 * as a liveness signal: a full WAL disk, a read-only tablespace, a revoked
 * INSERT/UPDATE grant, `default_transaction_read_only` flipped, forced
 * read-only mode ahead of xid wraparound, or an accidentally-promoted
 * read-replica all leave `SELECT` succeeding while every real mutation
 * (heartbeat upserts, alert firing, node registration) starts failing.
 *
 * This probe does a real, committed UPDATE-in-place (upsert) against
 * `skynet.health_probe`, a dedicated single-row table (migration 220) — not
 * a business table, so nothing here can pollute real data, and there is
 * nothing to roll back or clean up. A `BEGIN; INSERT; ROLLBACK` against a
 * business table would exercise similar WAL/constraint machinery but (a)
 * still needs INSERT privilege specifically rather than the full
 * read/write grant set exercised here via the `ON CONFLICT DO UPDATE` arm,
 * and (b) leaves an easier footgun if a future edit forgets the rollback.
 * The single-row table is cheap (one indexed row, never grows) and matches
 * the fix suggested directly in the issue.
 */
export async function checkDatabaseWrite(): Promise<CheckResult> {
  const start = Date.now();
  try {
    const result = await Promise.race<CheckResult>([
      (async () => {
        const rows = await query<{ checked_at: string }>(
          `INSERT INTO skynet.health_probe (id, checked_at, probe_count)
           VALUES (1, NOW(), 1)
           ON CONFLICT (id) DO UPDATE SET
             checked_at = NOW(),
             probe_count = skynet.health_probe.probe_count + 1
           RETURNING checked_at`
        );
        if (rows.rowCount === 0) {
          // The upsert ran without error but touched no row — shouldn't
          // happen (id=1 is either inserted or matched), but don't claim
          // a write we can't confirm.
          return {
            status: 'degraded' as const,
            latency_ms: Date.now() - start,
            detail: 'health_probe upsert returned no row',
          };
        }
        return {
          status: 'ok' as const,
          latency_ms: Date.now() - start,
          detail: { checked_at: rows.rows[0]?.checked_at },
        };
      })(),
      new Promise<CheckResult>((_, reject) =>
        setTimeout(() => reject(new Error('DB write timeout')), 1000)
      ),
    ]);
    return result;
  } catch (err) {
    if (isMissingHealthProbeTable(err)) {
      // Migration 220 hasn't landed on this DB yet (e.g. mid-rollout window
      // before the migration step runs). Reads still work, so this isn't a
      // "the DB is down" situation — but we also can't vouch for the write
      // path, so report degraded rather than a false "ok".
      logger.warn('Health: DB write probe skipped — skynet.health_probe missing (migration 220 not applied)');
      return {
        status: 'degraded',
        latency_ms: Date.now() - start,
        detail: 'skynet.health_probe missing — migration 220 not applied',
      };
    }
    logger.warn('Health: DB write check failed', { error: String(err) });
    return {
      status: 'fail',
      latency_ms: Date.now() - start,
      detail: 'database write check failed',
    };
  }
}

function isMissingHealthProbeTable(err: unknown): boolean {
  return String(err).includes('does not exist') || String(err).includes('undefined_table');
}

/** Checks whether the WebSocket server port (default 3006) is listening. */
export async function checkWebSocket(): Promise<CheckResult> {
  const port = parseInt(process.env.WS_PORT ?? '3006', 10);
  const start = Date.now();

  return new Promise<CheckResult>((resolve) => {
    const socket = new net.Socket();
    const timeout = setTimeout(() => {
      socket.destroy();
      resolve({
        status: 'degraded',
        latency_ms: Date.now() - start,
        detail: `port ${port} timeout`,
      });
    }, 500);

    socket.connect(port, '127.0.0.1', () => {
      clearTimeout(timeout);
      socket.destroy();
      resolve({ status: 'ok', latency_ms: Date.now() - start });
    });

    socket.on('error', () => {
      clearTimeout(timeout);
      socket.destroy();
      resolve({
        status: 'degraded',
        latency_ms: Date.now() - start,
        detail: `port ${port} unreachable`,
      });
    });
  });
}

/**
 * Metrics ingestion freshness, sourced from `skynet.node_metrics` (agent
 * heartbeats, ethstats, collector, OTLP/remote-write all insert rows).
 * "No metrics collected yet" means no ingestion has arrived, not that the
 * background worker is unhealthy.
 */
export async function checkMetricsIngestion(): Promise<CheckResult> {
  const start = Date.now();
  try {
    const result = await maxCollectedAt((s) => query<{ last_heartbeat: string | null }>(s));
    const ts = result.rows[0]?.last_heartbeat;
    if (!ts) {
      return { status: 'degraded', detail: 'no metrics collected yet' };
    }
    const ageMs = Date.now() - new Date(ts).getTime();
    const status: CheckStatus = ageMs < 5 * 60 * 1000 ? 'ok' : 'degraded';
    return {
      status,
      latency_ms: Date.now() - start,
      detail: { last_heartbeat: ts, age_seconds: Math.round(ageMs / 1000) },
    };
  } catch (err) {
    logger.warn('Health: ingestion freshness check failed', { error: String(err) });
    return {
      status: 'degraded',
      latency_ms: Date.now() - start,
      detail: 'failed to read ingestion freshness',
    };
  }
}

/**
 * Background worker/scheduler liveness. Uses the worker heartbeat recorded in
 * skynet.self_metrics by the background-jobs scheduler. This reflects actual
 * worker activity, not incoming node metrics.
 */
export async function checkBackgroundJobs(workerHealth?: Awaited<ReturnType<typeof getWorkerHealth>>): Promise<CheckResult> {
  const start = Date.now();
  try {
    const worker = workerHealth ?? await getWorkerHealth();
    if (worker.readError) {
      return {
        status: 'degraded',
        latency_ms: Date.now() - start,
        detail: 'failed to read worker heartbeat status',
      };
    }
    if (!worker.lastHeartbeatAt) {
      return {
        status: 'degraded',
        latency_ms: Date.now() - start,
        detail: 'no worker heartbeat yet',
      };
    }
    const status: CheckStatus =
      worker.status === 'up' ? 'ok'
      : worker.status === 'down' ? 'fail'
      : 'degraded';
    return {
      status,
      latency_ms: Date.now() - start,
      detail: {
        last_heartbeat: worker.lastHeartbeatAt,
        age_seconds: worker.ageSeconds,
        running_jobs: worker.runningJobs,
        state: worker.state,
      },
    };
  } catch (err) {
    logger.warn('Health: worker check failed', { error: String(err) });
    return {
      status: 'degraded',
      latency_ms: Date.now() - start,
      detail: 'failed to evaluate worker heartbeat status',
    };
  }
}

// ---------------------------------------------------------------------------
// Aggregator
// ---------------------------------------------------------------------------

/** Rolls up individual checks into the canonical HealthPayload. */
export async function buildHealthPayload(): Promise<HealthPayload> {
  const [db, dbWrite, ws, workerHealth, ingestion, lag, selfMetrics] = await Promise.all([
    checkDatabase(),
    // #809/D-02: the write probe runs alongside (not instead of) the read
    // check so a broken write path can never hide behind a healthy read.
    checkDatabaseWrite(),
    checkWebSocket(),
    getWorkerHealth(),
    checkMetricsIngestion(),
    // #690: ingestor lag (last block ingested, lag seconds) and collector
    // self-samples. Both degrade to nulls when the DB is down or migration
    // 140 is missing — they never fail the beacon by themselves.
    computeIngestorLag(),
    getSelfMetricRows(),
  ]);
  const jobs = await checkBackgroundJobs(workerHealth);

  // #690: component up/down roll-up.
  const components: HealthPayload['components'] = {
    database: db.status === 'fail' ? 'down' : 'up',
    // #809/D-02: 'fail' (a real write error) → down; the transient
    // "migration not applied yet" case is reported 'degraded' by
    // checkDatabaseWrite() itself, not folded into 'ok' here.
    db_write: dbWrite.status === 'fail' ? 'down' : dbWrite.status === 'degraded' ? 'degraded' : 'up',
    websocket: ws.status === 'ok' ? 'up' : 'degraded',
    ingestor: freshnessStatus(lag.lagSeconds, INGESTOR_LAG_WARN_SECONDS, INGESTOR_LAG_CRIT_SECONDS),
    collector: (() => {
      const lastCycle = selfMetrics.rows.find((r) => r.metric === SELF_METRIC.COLLECTOR_LAST_CYCLE);
      const age = lastCycle
        ? Math.max(0, Math.round((Date.now() - new Date(lastCycle.updated_at).getTime()) / 1000))
        : null;
      return freshnessStatus(age, COLLECTOR_STALE_WARN_SECONDS, COLLECTOR_STALE_CRIT_SECONDS);
    })(),
    worker: workerHealth.status,
  };

  // Overall status: DB read failure => down (500). Other component/check
  // failures => degraded (503) so public semantics stay stable.
  // A 'down' ingestor means SkyNet is serving stale data — report degraded
  // (the process is alive, the pipeline is not) rather than down.
  //
  // #809/D-02: a failed *write* probe with reads still healthy is exactly
  // "up but unhealthy" — the textbook case for 503, not 500 — so it maps to
  // 'degraded', never 'ok'. Only a failed *read* (db.status === 'fail')
  // escalates to 'down'/500, matching the pre-existing contract.
  let status: HealthPayload['status'] = 'ok';
  if (db.status === 'fail') {
    status = 'down';
  } else if (
    db.status === 'degraded' ||
    dbWrite.status === 'fail' ||
    dbWrite.status === 'degraded' ||
    ws.status === 'degraded' ||
    jobs.status === 'degraded' ||
    jobs.status === 'fail' ||
    ingestion.status === 'degraded' ||
    ingestion.status === 'fail' ||
    components.ingestor === 'down' ||
    components.collector === 'down' ||
    components.worker === 'down'
  ) {
    status = 'degraded';
  }

  return {
    status,
    checks: { db, db_write: dbWrite, ws, jobs, ingestion },
    chain: {
      last_block_ingested: lag.lastBlockIngested,
      last_ingest_at: lag.lastIngestAt,
      lag_seconds: lag.lagSeconds,
    },
    components,
    version:
      process.env.NEXT_PUBLIC_BUILD_SHA ??
      process.env.APP_VERSION ??
      'unknown',
    uptime: Math.floor(process.uptime()),
  };
}
