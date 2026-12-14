import { describe, it, expect, vi, afterEach } from 'vitest';
import { WsLifecycle, runWithTimeout } from '@/lib/ws-lifecycle';

afterEach(() => {
  vi.useRealTimers();
});

describe('WsLifecycle', () => {
  it('beginShutdown is idempotent', () => {
    const lc = new WsLifecycle();
    expect(lc.shuttingDown).toBe(false);
    expect(lc.beginShutdown()).toBe(true);
    expect(lc.shuttingDown).toBe(true);
    expect(lc.beginShutdown()).toBe(false);
    expect(lc.beginShutdown()).toBe(false);
  });

  it('tracks and clears intervals/timeouts', () => {
    const lc = new WsLifecycle();
    const i1 = setInterval(() => {}, 1000);
    const i2 = setInterval(() => {}, 1000);
    const t1 = setTimeout(() => {}, 1000);
    const t2 = setTimeout(() => {}, 1000);
    lc.trackInterval(i1);
    lc.trackInterval(i2);
    lc.trackTimeout(t1);
    lc.trackTimeout(t2);

    const clearedIntervals: any[] = [];
    const clearedTimeouts: any[] = [];
    lc.clearAllTimers((h) => clearedIntervals.push(h), (h) => clearedTimeouts.push(h));

    expect(clearedIntervals).toEqual(expect.arrayContaining([i1, i2]));
    expect(clearedTimeouts).toEqual(expect.arrayContaining([t1, t2]));
    expect(clearedIntervals).toHaveLength(2);
    expect(clearedTimeouts).toHaveLength(2);
  });

  it('clearTrackedTimeout clears and untracks a handle', () => {
    const lc = new WsLifecycle();
    const t1 = setTimeout(() => {}, 1000);
    lc.trackTimeout(t1);
    const cleared: any[] = [];
    const out = lc.clearTrackedTimeout(t1, (h) => cleared.push(h));
    expect(out).toBeNull();
    expect(cleared).toEqual([t1]);

    // second clearAll should not clear it again
    const cleared2: any[] = [];
    lc.clearAllTimers(undefined, (h) => cleared2.push(h));
    expect(cleared2).toEqual([]);
  });

  it('periodic callback guard pattern: callback no-ops after shutdown', () => {
    const lc = new WsLifecycle();
    let runs = 0;
    const tick = () => {
      if (lc.shuttingDown) return;
      runs++;
    };
    tick();
    expect(runs).toBe(1);
    lc.beginShutdown();
    tick();
    tick();
    expect(runs).toBe(1);
  });

  it('listener restart guard pattern: no restart after shutdown', () => {
    const lc = new WsLifecycle();
    let restarts = 0;
    const scheduleRestart = () => {
      if (lc.shuttingDown) return;
      restarts++;
    };
    scheduleRestart();
    lc.beginShutdown();
    scheduleRestart();
    expect(restarts).toBe(1);
  });
});

describe('runWithTimeout', () => {
  it('returns ok when promise resolves before timeout', async () => {
    const res = await runWithTimeout(Promise.resolve(42), 100, () => {});
    expect(res).toEqual({ status: 'ok', value: 42 });
  });

  it('returns timeout when work hangs', async () => {
    vi.useFakeTimers();
    const onTimeout = vi.fn();
    const hanging = new Promise<void>(() => {});
    const p = runWithTimeout(hanging, 50, onTimeout);
    await vi.advanceTimersByTimeAsync(60);
    const res = await p;
    expect(res).toEqual({ status: 'timeout' });
    expect(onTimeout).toHaveBeenCalledTimes(1);
  });
});

describe('gracefulShutdown', () => {
  it('runs steps in order and only once', async () => {
    const { gracefulShutdown } = await import('@/lib/ws-lifecycle');
    const lc = new WsLifecycle();
    const calls: string[] = [];
    const mk = (name: string) => async () => { calls.push(name); };
    const res = await gracefulShutdown({
      lifecycle: lc,
      timeoutMs: 1000,
      stopTimers: mk('timers'),
      stopListener: mk('listener'),
      stopAcceptingConnections: mk('accept'),
      closeClients: mk('clients'),
      closeServer: mk('server'),
      closePool: mk('pool'),
    });
    expect(res).toBe('completed');
    expect(calls).toEqual(['timers', 'listener', 'accept', 'clients', 'server', 'pool']);

    const res2 = await gracefulShutdown({
      lifecycle: lc,
      timeoutMs: 1000,
      stopTimers: mk('timers2'),
      stopListener: mk('listener2'),
      stopAcceptingConnections: mk('accept2'),
      closeClients: mk('clients2'),
      closeServer: mk('server2'),
      closePool: mk('pool2'),
    });
    expect(res2).toBe('already_shutting_down');
    expect(calls).toEqual(['timers', 'listener', 'accept', 'clients', 'server', 'pool']);
  });

  it('continues when a step throws', async () => {
    const { gracefulShutdown } = await import('@/lib/ws-lifecycle');
    const lc = new WsLifecycle();
    const calls: string[] = [];
    const errors: string[] = [];
    const res = await gracefulShutdown({
      lifecycle: lc,
      timeoutMs: 1000,
      stopTimers: async () => { calls.push('timers'); },
      stopListener: async () => { calls.push('listener'); throw new Error('listener fail'); },
      stopAcceptingConnections: async () => { calls.push('accept'); },
      closeClients: async () => { calls.push('clients'); throw new Error('clients fail'); },
      closeServer: async () => { calls.push('server'); },
      closePool: async () => { calls.push('pool'); },
      onError: (step) => { errors.push(step); },
    });
    expect(res).toBe('completed');
    expect(calls).toEqual(['timers', 'listener', 'accept', 'clients', 'server', 'pool']);
    expect(errors).toEqual(['stop_listener', 'close_clients']);
  });

  it('returns timeout when shutdown hangs', async () => {
    vi.useFakeTimers();
    const { gracefulShutdown } = await import('@/lib/ws-lifecycle');
    const lc = new WsLifecycle();
    const onTimeout = vi.fn();
    const p = gracefulShutdown({
      lifecycle: lc,
      timeoutMs: 50,
      stopTimers: () => {},
      stopListener: () => {},
      stopAcceptingConnections: () => {},
      closeClients: () => {},
      closeServer: () => new Promise<void>(() => {}),
      closePool: () => {},
      onTimeout,
    });
    await vi.advanceTimersByTimeAsync(60);
    const res = await p;
    expect(res).toBe('timeout');
    expect(onTimeout).toHaveBeenCalledTimes(1);
  });

  it('marks lifecycle shutting down so callbacks can no-op', async () => {
    const { gracefulShutdown } = await import('@/lib/ws-lifecycle');
    const lc = new WsLifecycle();
    let ticks = 0;
    const tick = () => { if (!lc.shuttingDown) ticks++; };
    tick();
    await gracefulShutdown({
      lifecycle: lc,
      timeoutMs: 1000,
      stopTimers: () => {},
      stopListener: () => {},
      stopAcceptingConnections: () => {},
      closeClients: () => {},
      closeServer: () => {},
      closePool: () => {},
    });
    tick();
    expect(ticks).toBe(1);
    expect(lc.shuttingDown).toBe(true);
  });
});

