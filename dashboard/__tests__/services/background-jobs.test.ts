import { describe, it, expect, beforeEach, afterEach, vi } from 'vitest';
import {
  getJobStatus,
  startBackgroundJobs,
  stopBackgroundJobs,
} from '@/services/background-jobs';
import { resetJobMonitor } from '@/lib/job-monitor';
import { mockQuery } from '@/lib/test-utils';

// #375 — getJobStatus() must report actual execution state, not configuration,
// and stopBackgroundJobs() must clear the timers it started.

describe('background-jobs lifecycle (#375)', () => {
  beforeEach(() => {
    vi.useFakeTimers();
    resetJobMonitor();
    mockQuery.mockReset();
    mockQuery.mockResolvedValue({ rows: [] });
  });

  afterEach(async () => {
    await stopBackgroundJobs();
    resetJobMonitor();
    vi.useRealTimers();
  });

  // Jobs with a JOB_<NAME>_ENABLED flag default OFF (#1096, #1140, #1143, …);
  // asserting a fixed list of core jobs instead of a name pattern means new
  // default-off jobs do not have to edit this test.
  const CORE_DEFAULT_ON = ['BlockHashDivergenceDetector', 'MetricRetentionLifecycle'];

  it('reports running=false before start even for enabled jobs', () => {
    const status = getJobStatus();
    expect(status.length).toBeGreaterThan(0);
    for (const name of CORE_DEFAULT_ON) {
      expect(status.find((j) => j.name === name)?.enabled).toBe(true);
    }
    for (const job of status) {
      expect(job.running).toBe(false); // …but none are actually running yet
      expect(job.lastRunAt).toBeNull();
      expect(job.consecutiveFailures).toBe(0);
    }
  });

  it('reports running=true after startBackgroundJobs() for every enabled job', () => {
    startBackgroundJobs();
    const status = getJobStatus();
    for (const job of status) {
      expect(job.running).toBe(job.enabled);
    }
  });

  it('records execution state for jobs that run immediately', async () => {
    startBackgroundJobs();
    // BlockHashDivergenceDetector runs immediately on start.
    await vi.advanceTimersByTimeAsync(0);

    const detector = getJobStatus().find((j) => j.name === 'BlockHashDivergenceDetector');
    expect(detector?.lastRunAt).not.toBeNull();
    expect(detector?.lastSuccessAt).not.toBeNull();
  });

  it('stopBackgroundJobs() marks every job stopped and clears the timers', async () => {
    startBackgroundJobs();
    // Let the immediate first runs settle (in-flight promises cannot be
    // cancelled — only future timer ticks can be stopped).
    await vi.advanceTimersByTimeAsync(0);
    await stopBackgroundJobs();

    for (const job of getJobStatus()) {
      expect(job.running).toBe(false);
    }

    // After stopping, advancing time must not trigger further runs: the
    // monitor must not record any new executions.
    const before = getJobStatus()
      .map((j) => j.lastRunAt)
      .filter(Boolean).length;
    await vi.advanceTimersByTimeAsync(10 * 60_000);
    const after = getJobStatus()
      .map((j) => j.lastRunAt)
      .filter(Boolean).length;
    expect(after).toBe(before);
  });

  it('persists a stopped worker heartbeat during shutdown', async () => {
    const selfMonitor = await import('@/lib/self-monitor');
    const spy = vi.spyOn(selfMonitor, 'recordSelfMetric').mockResolvedValue(undefined);
    startBackgroundJobs();
    await vi.advanceTimersByTimeAsync(0);
    spy.mockClear();

    await stopBackgroundJobs();

    expect(spy).toHaveBeenCalledWith(
      expect.any(String),
      expect.any(Number),
      expect.objectContaining({ state: 'stopped' }),
    );
    spy.mockRestore();
  });

  it('does not throw when final stopped heartbeat persistence fails', async () => {
    startBackgroundJobs();
    await vi.advanceTimersByTimeAsync(0);
    mockQuery.mockImplementation(async (sql: string) => {
      if (String(sql).includes('skynet.self_metrics')) {
        throw new Error('db unavailable');
      }
      return { rows: [] };
    });

    await expect(stopBackgroundJobs()).resolves.toBeUndefined();
    expect(getJobStatus().every((j) => j.running === false)).toBe(true);
  });
});
