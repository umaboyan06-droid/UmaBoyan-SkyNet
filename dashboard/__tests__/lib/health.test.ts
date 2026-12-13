/**
 * Tests for health checks — distinguishes worker liveness from metrics ingestion.
 */

import { beforeEach, describe, expect, it, vi } from 'vitest';

const { mockQuery, mockGetWorkerHealth, mockComputeIngestorLag, mockGetSelfMetricRows, socketHandlers, mockSocket } = vi.hoisted(() => {
  const socketHandlers: Record<string, Function> = {};
  const mockSocket = {
    connect: vi.fn((_port: number, _host: string, cb: Function) => cb()),
    destroy: vi.fn(),
    on: vi.fn((event: string, cb: Function) => { socketHandlers[event] = cb; }),
  };
  return {
    mockQuery: vi.fn(),
    mockGetWorkerHealth: vi.fn(),
    mockComputeIngestorLag: vi.fn(),
    mockGetSelfMetricRows: vi.fn(),
    socketHandlers,
    mockSocket,
  };
});

vi.mock('net', () => ({
  default: { Socket: vi.fn(() => mockSocket) },
  Socket: vi.fn(() => mockSocket),
}));
vi.mock('@/lib/db', () => ({ query: mockQuery }));
vi.mock('@/lib/logger', () => ({ logger: { warn: vi.fn(), info: vi.fn(), error: vi.fn() } }));
vi.mock('@/lib/self-monitor', async () => {
  const actual = await vi.importActual<typeof import('@/lib/self-monitor')>('@/lib/self-monitor');
  return {
    ...actual,
    getWorkerHealth: mockGetWorkerHealth,
    computeIngestorLag: mockComputeIngestorLag,
    getSelfMetricRows: mockGetSelfMetricRows,
  };
});

import { checkBackgroundJobs, checkMetricsIngestion, buildHealthPayload } from '@/lib/health';

describe('health checks', () => {
  beforeEach(() => {
    vi.clearAllMocks();
    mockGetWorkerHealth.mockReset();
    mockComputeIngestorLag.mockReset();
    mockGetSelfMetricRows.mockReset();
    mockQuery.mockReset();
    socketHandlers.error = () => {};
  });

  it('reports metrics ingestion degraded when no node_metrics have been collected', async () => {
    mockQuery.mockResolvedValueOnce({ rows: [{ last_heartbeat: null }] });
    const res = await checkMetricsIngestion();
    expect(res.status).toBe('degraded');
    expect(res.detail).toBe('no metrics collected yet');
  });

  it('reports metrics ingestion ok when recent metrics exist', async () => {
    mockQuery.mockResolvedValueOnce({ rows: [{ last_heartbeat: new Date().toISOString() }] });
    const res = await checkMetricsIngestion();
    expect(res.status).toBe('ok');
    expect((res.detail as any).age_seconds).toBeLessThan(10);
  });

  it('reports metrics ingestion degraded when metrics are stale', async () => {
    const old = new Date(Date.now() - 10 * 60 * 1000).toISOString();
    mockQuery.mockResolvedValueOnce({ rows: [{ last_heartbeat: old }] });
    const res = await checkMetricsIngestion();
    expect(res.status).toBe('degraded');
    expect((res.detail as any).age_seconds).toBeGreaterThan(300);
  });

  it('reports worker degraded when no worker heartbeat exists', async () => {
    mockGetWorkerHealth.mockResolvedValueOnce({
      lastHeartbeatAt: null, ageSeconds: null, runningJobs: null, status: 'unknown', state: null, readError: false,
    });
    const res = await checkBackgroundJobs();
    expect(res.status).toBe('degraded');
    expect(res.detail).toBe('no worker heartbeat yet');
  });

  it('reports worker degraded with read-failure detail when heartbeat read fails', async () => {
    mockGetWorkerHealth.mockResolvedValueOnce({
      lastHeartbeatAt: null, ageSeconds: null, runningJobs: null, status: 'unknown', state: null, readError: true,
    });
    const res = await checkBackgroundJobs();
    expect(res.status).toBe('degraded');
    expect(res.detail).toBe('failed to read worker heartbeat status');
  });

  it('reports worker ok when heartbeat is fresh', async () => {
    mockGetWorkerHealth.mockResolvedValueOnce({
      lastHeartbeatAt: new Date().toISOString(), ageSeconds: 5, runningJobs: 4, status: 'up', state: 'running',
    });
    const res = await checkBackgroundJobs();
    expect(res.status).toBe('ok');
    expect((res.detail as any).running_jobs).toBe(4);
    expect((res.detail as any).state).toBe('running');
  });

  it('reports worker degraded when heartbeat is warning-stale', async () => {
    mockGetWorkerHealth.mockResolvedValueOnce({
      lastHeartbeatAt: new Date(Date.now() - 150 * 1000).toISOString(), ageSeconds: 150, runningJobs: 4, status: 'degraded', state: 'running',
    });
    const res = await checkBackgroundJobs();
    expect(res.status).toBe('degraded');
    expect((res.detail as any).age_seconds).toBe(150);
  });

  it('reports worker fail when heartbeat is critically stale', async () => {
    mockGetWorkerHealth.mockResolvedValueOnce({
      lastHeartbeatAt: new Date(Date.now() - 10 * 60 * 1000).toISOString(), ageSeconds: 600, runningJobs: 4, status: 'down', state: 'running',
    });
    const res = await checkBackgroundJobs();
    expect(res.status).toBe('fail');
    expect((res.detail as any).age_seconds).toBe(600);
  });

  it('reports worker degraded when worker is explicitly stopped', async () => {
    mockGetWorkerHealth.mockResolvedValueOnce({
      lastHeartbeatAt: new Date().toISOString(), ageSeconds: 1, runningJobs: 0, status: 'degraded', state: 'stopped',
    });
    const res = await checkBackgroundJobs();
    expect(res.status).toBe('degraded');
    expect((res.detail as any).state).toBe('stopped');
  });
});

describe('buildHealthPayload', () => {
  beforeEach(() => {
    vi.clearAllMocks();
    mockGetWorkerHealth.mockReset();
    mockComputeIngestorLag.mockReset();
    mockGetSelfMetricRows.mockReset();
    mockQuery.mockReset();
  });

  it('includes separate jobs(worker) and ingestion checks', async () => {
    mockQuery.mockResolvedValueOnce({ rows: [{ node_count: '2' }] }); // db
    mockQuery.mockResolvedValueOnce({ rows: [{ checked_at: new Date().toISOString() }], rowCount: 1 }); // db_write
    mockGetWorkerHealth.mockResolvedValue({ lastHeartbeatAt: new Date().toISOString(), ageSeconds: 5, runningJobs: 3, status: 'up', state: 'running' });
    mockQuery.mockResolvedValueOnce({ rows: [{ last_heartbeat: new Date().toISOString() }] }); // ingestion
    mockComputeIngestorLag.mockResolvedValueOnce({ lastBlockIngested: 100, lastIngestAt: new Date().toISOString(), lagSeconds: 10 });
    mockGetSelfMetricRows.mockResolvedValueOnce({ rows: [], storageReady: true });

    const payload = await buildHealthPayload();
    expect(payload.checks.jobs.status).toBe('ok');
    expect(payload.checks.ingestion.status).toBe('ok');
    expect(payload.components.worker).toBe('up');
    expect((payload.checks.jobs.detail as any).running_jobs).toBe(3);
    expect((payload.checks.ingestion.detail as any).last_heartbeat).toBeTruthy();
  });

  it('keeps ingestion degraded without marking worker as unhealthy', async () => {
    mockQuery.mockResolvedValueOnce({ rows: [{ node_count: '2' }] }); // db
    mockQuery.mockResolvedValueOnce({ rows: [{ checked_at: new Date().toISOString() }], rowCount: 1 }); // db_write
    mockGetWorkerHealth.mockResolvedValue({ lastHeartbeatAt: new Date().toISOString(), ageSeconds: 2, runningJobs: 2, status: 'up', state: 'running' });
    mockQuery.mockResolvedValueOnce({ rows: [{ last_heartbeat: null }] }); // ingestion
    mockComputeIngestorLag.mockResolvedValueOnce({ lastBlockIngested: null, lastIngestAt: null, lagSeconds: null });
    mockGetSelfMetricRows.mockResolvedValueOnce({ rows: [], storageReady: true });

    const payload = await buildHealthPayload();
    expect(payload.checks.jobs.status).toBe('ok');
    expect(payload.checks.ingestion.status).toBe('degraded');
    expect(payload.components.worker).toBe('up');
  });

  it('marks worker degraded without marking ingestion as worker failure', async () => {
    mockQuery.mockResolvedValueOnce({ rows: [{ node_count: '2' }] }); // db
    mockQuery.mockResolvedValueOnce({ rows: [{ checked_at: new Date().toISOString() }], rowCount: 1 }); // db_write
    mockGetWorkerHealth.mockResolvedValue({ lastHeartbeatAt: null, ageSeconds: null, runningJobs: null, status: 'unknown', state: null });
    mockQuery.mockResolvedValueOnce({ rows: [{ last_heartbeat: new Date().toISOString() }] }); // ingestion fresh
    mockComputeIngestorLag.mockResolvedValueOnce({ lastBlockIngested: 100, lastIngestAt: new Date().toISOString(), lagSeconds: 10 });
    mockGetSelfMetricRows.mockResolvedValueOnce({ rows: [], storageReady: true });

    const payload = await buildHealthPayload();
    expect(payload.checks.jobs.status).toBe('degraded');
    expect(payload.checks.ingestion.status).toBe('ok');
    expect(payload.components.worker).toBe('unknown');
    expect(payload.status).toBe('degraded');
  });

  it('degrades overall status when worker heartbeat is critically stale while DB and ingestion are healthy', async () => {
    mockQuery.mockResolvedValueOnce({ rows: [{ node_count: '2' }] }); // db
    mockQuery.mockResolvedValueOnce({ rows: [{ checked_at: new Date().toISOString() }], rowCount: 1 }); // db_write
    mockGetWorkerHealth.mockResolvedValue({ lastHeartbeatAt: new Date(Date.now() - 10 * 60 * 1000).toISOString(), ageSeconds: 600, runningJobs: 2, status: 'down', state: 'running' });
    mockQuery.mockResolvedValueOnce({ rows: [{ last_heartbeat: new Date().toISOString() }] }); // ingestion fresh
    mockComputeIngestorLag.mockResolvedValueOnce({ lastBlockIngested: 100, lastIngestAt: new Date().toISOString(), lagSeconds: 10 });
    mockGetSelfMetricRows.mockResolvedValueOnce({ rows: [], storageReady: true });

    const payload = await buildHealthPayload();
    expect(payload.checks.jobs.status).toBe('fail');
    expect(payload.components.worker).toBe('down');
    expect(payload.checks.ingestion.status).toBe('ok');
    expect(payload.status).toBe('degraded'); // 503 degraded, not 500 down (DB is healthy)
  });

  it('degrades overall status when worker heartbeat retrieval fails', async () => {
    mockQuery.mockResolvedValueOnce({ rows: [{ node_count: '2' }] }); // db
    mockQuery.mockResolvedValueOnce({ rows: [{ checked_at: new Date().toISOString() }], rowCount: 1 }); // db_write
    mockGetWorkerHealth.mockResolvedValue({ lastHeartbeatAt: null, ageSeconds: null, runningJobs: null, status: 'unknown', state: null, readError: true });
    mockQuery.mockResolvedValueOnce({ rows: [{ last_heartbeat: new Date().toISOString() }] }); // ingestion fresh
    mockComputeIngestorLag.mockResolvedValueOnce({ lastBlockIngested: 100, lastIngestAt: new Date().toISOString(), lagSeconds: 10 });
    mockGetSelfMetricRows.mockResolvedValueOnce({ rows: [], storageReady: true });

    const payload = await buildHealthPayload();
    expect(payload.checks.jobs.status).toBe('degraded');
    expect(payload.checks.jobs.detail).toBe('failed to read worker heartbeat status');
    expect(payload.checks.ingestion.status).toBe('ok');
    expect(payload.components.worker).toBe('unknown');
    expect(payload.status).toBe('degraded');
  });
});

describe('checkMetricsIngestion failure handling', () => {
  beforeEach(() => {
    vi.clearAllMocks();
    mockQuery.mockReset();
  });

  it('returns degraded when metrics query fails without exposing raw DB error', async () => {
    mockQuery.mockRejectedValueOnce(new Error('db down'));
    const res = await checkMetricsIngestion();
    expect(res.status).toBe('degraded');
    expect(res.detail).toBe('failed to read ingestion freshness');
  });
});
