/**
 * Tests for issue #690 — public /api/v1/health beacon.
 *
 * Verifies the extended payload: chain.last_block_ingested / lag_seconds and
 * per-component up/down, on top of the pre-existing checks. No auth is
 * required on this endpoint (load balancers + the dead man's switch hit it
 * anonymously), so these tests call GET without credentials.
 */

import { describe, it, expect, beforeEach, vi } from 'vitest';
import { GET } from '@/app/api/v1/health/route';
import { mockQuery } from '@/lib/test-utils';
import { SELF_METRIC } from '@/lib/self-monitor';

/** Route the shared mock by SQL shape, like the DB would. */
function mockHealthyDb() {
  const now = new Date().toISOString();
  mockQuery.mockImplementation(async (sql: string) => {
    // #809/D-02: the write probe's committed upsert against the dedicated
    // single-row health_probe table (migration 220).
    if (sql.includes('INSERT INTO skynet.health_probe')) {
      return { rows: [{ checked_at: now }], rowCount: 1 };
    }
    if (sql.includes('FROM skynet.nodes')) {
      return { rows: [{ node_count: '3' }] };
    }
    if (sql.includes('MAX(collected_at) AS last_heartbeat')) {
      return { rows: [{ last_heartbeat: now }] };
    }
    if (sql.includes('skynet.self_metrics')) {
      return {
        rows: [
          { metric: SELF_METRIC.COLLECTOR_LAST_CYCLE, value: 1000, detail: {}, updated_at: now },
        ],
      };
    }
    // #health-perf: computeIngestorLag now issues TWO queries — an
    // index-driven ORDER BY/LIMIT 1 for last_ingest (so a stale
    // ingestor still reports a real lag rather than null) and a
    // 15-minute bounded MAX for last_block. The old single unbounded
    // aggregate scanned 12.28M rows at 903ms.
    if (sql.includes('ORDER BY collected_at DESC')) {
      return { rows: [{ last_ingest: now }] };
    }
    if (sql.includes('MAX(block_height)')) {
      return { rows: [{ last_block: '89234567' }] };
    }
    return { rows: [] };
  });
}

/** Same as mockHealthyDb() but the write probe fails — reads all succeed. */
function mockHealthyReadsBrokenWrite(writeError: Error) {
  const now = new Date().toISOString();
  mockQuery.mockImplementation(async (sql: string) => {
    if (sql.includes('INSERT INTO skynet.health_probe')) {
      throw writeError;
    }
    if (sql.includes('FROM skynet.nodes')) {
      return { rows: [{ node_count: '3' }] };
    }
    if (sql.includes('MAX(collected_at) AS last_heartbeat')) {
      return { rows: [{ last_heartbeat: now }] };
    }
    if (sql.includes('skynet.self_metrics')) {
      return {
        rows: [
          { metric: SELF_METRIC.COLLECTOR_LAST_CYCLE, value: 1000, detail: {}, updated_at: now },
        ],
      };
    }
    // #health-perf: computeIngestorLag now issues TWO queries — an
    // index-driven ORDER BY/LIMIT 1 for last_ingest (so a stale
    // ingestor still reports a real lag rather than null) and a
    // 15-minute bounded MAX for last_block. The old single unbounded
    // aggregate scanned 12.28M rows at 903ms.
    if (sql.includes('ORDER BY collected_at DESC')) {
      return { rows: [{ last_ingest: now }] };
    }
    if (sql.includes('MAX(block_height)')) {
      return { rows: [{ last_block: '89234567' }] };
    }
    return { rows: [] };
  });
}

describe('GET /api/v1/health beacon (#690)', () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it('returns chain freshness and component up/down without auth', async () => {
    mockHealthyDb();

    const res = await GET();
    const data = await res.json();

    // The WS port check (default 3006) has no listener in tests → the
    // beacon reports degraded overall; chain/components are what #690 adds.
    expect([200, 503]).toContain(res.status);
    expect(data.chain.last_block_ingested).toBe(89234567);
    expect(typeof data.chain.lag_seconds).toBe('number');
    expect(data.chain.lag_seconds).toBeLessThan(60);
    expect(data.chain.last_ingest_at).toBeDefined();
    expect(data.components.database).toBe('up');
    expect(data.components.db_write).toBe('up');
    expect(data.checks.db_write.status).toBe('ok');
    expect(data.components.ingestor).toBe('up');
    expect(data.components.collector).toBe('up');
    expect(['up', 'degraded']).toContain(data.components.websocket);
    expect(data.version).toBeDefined();
    expect(typeof data.uptime).toBe('number');
  });

  it('#809/D-02: flips to non-200 when the write path is broken but reads still work', async () => {
    mockHealthyReadsBrokenWrite(new Error('permission denied for table health_probe'));

    const res = await GET();
    const data = await res.json();

    // The whole point of D-02: reads succeeding must never be reported as
    // "ok" when writes are broken.
    expect(res.status).not.toBe(200);
    expect(data.status).not.toBe('ok');
    // 503 (degraded / "up but unhealthy"), not 500 — the read path itself
    // is fine, only the write path is broken.
    expect(res.status).toBe(503);
    expect(data.status).toBe('degraded');
    expect(data.checks.db.status).toBe('ok');
    expect(data.checks.db_write.status).toBe('fail');
    expect(data.checks.db_write.detail).toBe('database write check failed');
    expect(String(data.checks.db_write.detail)).not.toContain('permission denied');
    expect(data.components.database).toBe('up');
    expect(data.components.db_write).toBe('down');
  });

  it('reports down with null chain data when the DB is unreachable', async () => {
    mockQuery.mockRejectedValue(new Error('connection refused'));

    const res = await GET();
    const data = await res.json();

    expect(res.status).toBe(500);
    expect(data.status).toBe('down');
    expect(data.components.database).toBe('down');
    // Ingestor/collector degrade to unknown — the beacon itself must keep
    // answering so external probes can tell "dark" apart from "down".
    expect(data.chain).toEqual({
      last_block_ingested: null,
      last_ingest_at: null,
      lag_seconds: null,
    });
    expect(data.components.ingestor).toBe('unknown');
    expect(data.components.collector).toBe('unknown');
  });

  it('flags a stalled ingest pipeline as degraded', async () => {
    const stale = new Date(Date.now() - 600_000).toISOString();
    mockQuery.mockImplementation(async (sql: string) => {
      if (sql.includes('FROM skynet.nodes')) return { rows: [{ node_count: '3' }] };
      if (sql.includes('MAX(collected_at) AS last_heartbeat')) return { rows: [{ last_heartbeat: stale }] };
      if (sql.includes('skynet.self_metrics')) return { rows: [] };
      // #health-perf: two queries now — index-driven last_ingest, bounded MAX for last_block.
      if (sql.includes('ORDER BY collected_at DESC')) return { rows: [{ last_ingest: stale }] };
      if (sql.includes('MAX(block_height)')) return { rows: [{ last_block: '100' }] };
      return { rows: [] };
    });

    const res = await GET();
    const data = await res.json();

    expect(res.status).toBe(503);
    expect(data.status).toBe('degraded');
    expect(data.components.ingestor).toBe('down');
    expect(data.chain.lag_seconds).toBeGreaterThanOrEqual(590);
  });
});
