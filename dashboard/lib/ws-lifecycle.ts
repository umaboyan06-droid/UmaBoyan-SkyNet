export type TimerHandle = ReturnType<typeof setTimeout>;

export interface WsLifecycleLogger {
  warn(message: string, context?: Record<string, unknown>): void;
  error(message: string, context?: Record<string, unknown>): void;
  info(message: string, context?: Record<string, unknown>): void;
}

/**
 * Tracks WS server timers and shutdown state.
 * Small/testable helper so ws-server can be shut down idempotently.
 */
export class WsLifecycle {
  private _shuttingDown = false;
  private readonly intervals = new Set<TimerHandle>();
  private readonly timeouts = new Set<TimerHandle>();

  get shuttingDown(): boolean {
    return this._shuttingDown;
  }

  /** Returns true only for the first shutdown call. */
  beginShutdown(): boolean {
    if (this._shuttingDown) return false;
    this._shuttingDown = true;
    return true;
  }

  trackInterval(handle: TimerHandle): TimerHandle {
    this.intervals.add(handle);
    return handle;
  }

  trackTimeout(handle: TimerHandle): TimerHandle {
    this.timeouts.add(handle);
    return handle;
  }

  untrackTimeout(handle: TimerHandle | null | undefined): void {
    if (handle) this.timeouts.delete(handle);
  }

  untrackInterval(handle: TimerHandle | null | undefined): void {
    if (handle) this.intervals.delete(handle);
  }

  clearTrackedTimeout(
    handle: TimerHandle | null | undefined,
    clearFn: (h: TimerHandle) => void = clearTimeout,
  ): null {
    if (handle) {
      clearFn(handle);
      this.timeouts.delete(handle);
    }
    return null;
  }

  clearTrackedInterval(
    handle: TimerHandle | null | undefined,
    clearFn: (h: TimerHandle) => void = clearInterval,
  ): null {
    if (handle) {
      clearFn(handle);
      this.intervals.delete(handle);
    }
    return null;
  }

  clearAllTimers(
    clearIntervalFn: (h: TimerHandle) => void = clearInterval,
    clearTimeoutFn: (h: TimerHandle) => void = clearTimeout,
  ): void {
    for (const h of this.intervals) clearIntervalFn(h);
    for (const h of this.timeouts) clearTimeoutFn(h);
    this.intervals.clear();
    this.timeouts.clear();
  }
}

export async function runWithTimeout<T>(
  promise: Promise<T>,
  timeoutMs: number,
  onTimeout: () => void,
): Promise<{ status: 'ok'; value: T } | { status: 'timeout' }> {
  let timer: TimerHandle | undefined;
  try {
    const timeout = new Promise<{ status: 'timeout' }>((resolve) => {
      timer = setTimeout(() => {
        onTimeout();
        resolve({ status: 'timeout' });
      }, timeoutMs);
    });
    const result = promise.then((value) => ({ status: 'ok' as const, value }));
    return await Promise.race([result, timeout]);
  } finally {
    if (timer) clearTimeout(timer);
  }
}

export interface GracefulShutdownArgs {
  lifecycle: WsLifecycle;
  timeoutMs: number;
  stopTimers: () => void;
  stopListener: () => Promise<void> | void;
  stopAcceptingConnections: () => Promise<void> | void;
  closeClients: () => Promise<void> | void;
  closeServer: () => Promise<void> | void;
  closePool: () => Promise<void> | void;
  onError?: (step: string, err: unknown) => void;
  onTimeout?: () => void;
}

export type GracefulShutdownResult = 'completed' | 'timeout' | 'already_shutting_down';

/**
 * Bounded/idempotent shutdown sequence. Continues on per-step errors.
 * Does not call process.exit.
 */
export async function gracefulShutdown(args: GracefulShutdownArgs): Promise<GracefulShutdownResult> {
  if (!args.lifecycle.beginShutdown()) return 'already_shutting_down';

  const work = (async () => {
    const steps: Array<[string, () => Promise<void> | void]> = [
      ['stop_timers', args.stopTimers],
      ['stop_listener', args.stopListener],
      ['stop_accepting_connections', args.stopAcceptingConnections],
      ['close_clients', args.closeClients],
      ['close_server', args.closeServer],
      ['close_pool', args.closePool],
    ];
    for (const [name, step] of steps) {
      try {
        await step();
      } catch (err) {
        args.onError?.(name, err);
      }
    }
  })();

  const result = await runWithTimeout(work, args.timeoutMs, () => args.onTimeout?.());
  return result.status === 'timeout' ? 'timeout' : 'completed';
}

