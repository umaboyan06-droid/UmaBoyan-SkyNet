import { describe, expect, it, vi } from 'vitest';
import { createWorkerShutdown } from '../worker';

function deferred<T = void>() {
  let resolve!: (value: T | PromiseLike<T>) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolve = res;
    reject = rej;
  });
  return { promise, resolve, reject };
}

describe('worker shutdown', () => {
  it('handles SIGTERM by stopping jobs, then closing pool, then exiting 0', async () => {
    const events: string[] = [];
    const stop = vi.fn(async () => { events.push('stop'); });
    const closePool = vi.fn(async () => { events.push('close'); });
    const exit = vi.fn((code: number) => { events.push(`exit:${code}`); });
    const log = vi.fn();
    const shutdown = createWorkerShutdown({ stopBackgroundJobs: stop, closePool, log, exit, timeoutMs: 1000 });

    await shutdown('SIGTERM');

    expect(events).toEqual(['stop', 'close', 'exit:0']);
    expect(log).toHaveBeenCalledWith('info', 'worker_shutdown', { signal: 'SIGTERM' });
  });

  it('handles SIGINT shutdown', async () => {
    const events: string[] = [];
    const shutdown = createWorkerShutdown({
      stopBackgroundJobs: vi.fn(async () => { events.push('stop'); }),
      closePool: vi.fn(async () => { events.push('close'); }),
      exit: vi.fn((code: number) => { events.push(`exit:${code}`); }),
      log: vi.fn(),
      timeoutMs: 1000,
    });

    await shutdown('SIGINT');

    expect(events).toEqual(['stop', 'close', 'exit:0']);
  });

  it('is idempotent for repeated shutdown signals', async () => {
    const stop = vi.fn(async () => {});
    const closePool = vi.fn(async () => {});
    const exit = vi.fn();
    const log = vi.fn();
    const shutdown = createWorkerShutdown({ stopBackgroundJobs: stop, closePool, log, exit, timeoutMs: 1000 });

    const p1 = shutdown('SIGTERM');
    const p2 = shutdown('SIGINT');
    await Promise.all([p1, p2]);

    expect(stop).toHaveBeenCalledTimes(1);
    expect(closePool).toHaveBeenCalledTimes(1);
    expect(exit).toHaveBeenCalledTimes(1);
    expect(log).toHaveBeenCalledWith('warn', 'worker_shutdown_already_in_progress', { signal: 'SIGINT' });
  });

  it('awaits final heartbeat persistence (stopBackgroundJobs) before closing DB', async () => {
    const events: string[] = [];
    const stopGate = deferred();
    const stop = vi.fn(async () => {
      events.push('stop:start');
      await stopGate.promise;
      events.push('stop:done');
    });
    const closePool = vi.fn(async () => { events.push('close'); });
    const exit = vi.fn((code: number) => { events.push(`exit:${code}`); });
    const shutdown = createWorkerShutdown({ stopBackgroundJobs: stop, closePool, exit, log: vi.fn(), timeoutMs: 1000 });

    const p = shutdown('SIGTERM');
    await Promise.resolve();
    expect(events).toEqual(['stop:start']);
    expect(closePool).not.toHaveBeenCalled();

    stopGate.resolve();
    await p;

    expect(events).toEqual(['stop:start', 'stop:done', 'close', 'exit:0']);
  });

  it('closes DB and exits even when stopBackgroundJobs fails (heartbeat/write failure path)', async () => {
    const events: string[] = [];
    const stop = vi.fn(async () => { throw new Error('heartbeat write failed'); });
    const closePool = vi.fn(async () => { events.push('close'); });
    const exit = vi.fn((code: number) => { events.push(`exit:${code}`); });
    const log = vi.fn();
    const shutdown = createWorkerShutdown({ stopBackgroundJobs: stop, closePool, exit, log, timeoutMs: 1000 });

    await shutdown('SIGTERM');

    expect(closePool).toHaveBeenCalledTimes(1);
    expect(exit).toHaveBeenCalledWith(0);
    expect(log).toHaveBeenCalledWith('error', 'worker_shutdown_error', { error: 'heartbeat write failed' });
    expect(events).toEqual(['close', 'exit:0']);
  });

  it('forces exit on timeout and clears timer on normal completion', async () => {
    vi.useFakeTimers();
    try {
      const stopGate = deferred();
      const stop = vi.fn(() => stopGate.promise);
      const closePool = vi.fn(async () => {});
      const exit = vi.fn();
      const log = vi.fn();
      const shutdown = createWorkerShutdown({ stopBackgroundJobs: stop, closePool, exit, log, timeoutMs: 50 });

      void shutdown('SIGTERM');
      await vi.advanceTimersByTimeAsync(60);

      expect(exit).toHaveBeenCalledWith(1);
      expect(log).toHaveBeenCalledWith('error', 'worker_shutdown_timeout', { timeoutMs: 50 });
      expect(closePool).not.toHaveBeenCalled();
    } finally {
      vi.useRealTimers();
    }
  });

  it('clears the force-exit timer after successful shutdown', async () => {
    const clearTimer = vi.fn();
    const fakeTimer = { unref: vi.fn() } as unknown as ReturnType<typeof setTimeout>;
    const setTimer = vi.fn(() => fakeTimer);
    const shutdown = createWorkerShutdown({
      stopBackgroundJobs: vi.fn(async () => {}),
      closePool: vi.fn(async () => {}),
      exit: vi.fn(),
      log: vi.fn(),
      timeoutMs: 1000,
      setTimer,
      clearTimer,
    });

    await shutdown('SIGTERM');

    expect(setTimer).toHaveBeenCalledTimes(1);
    expect(clearTimer).toHaveBeenCalledWith(fakeTimer);
  });
});
