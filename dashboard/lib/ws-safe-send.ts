/**
 * Safe WebSocket send helper for ws-server.
 *
 * Isolates per-socket send failures so one bad client cannot interrupt
 * broadcasts/snapshot delivery. Never throws to callers.
 */

export type SafeSendLogLevel = 'warn' | 'error';

export interface SafeSendLogger {
  (level: SafeSendLogLevel, message: string, context?: Record<string, unknown>): void;
}

export interface SafeSendSocket {
  readyState: number;
  readonly OPEN: number;
  send(data: string, cb?: (err?: Error) => void): void;
  terminate(): void;
}

export interface SafeSendOptions {
  /** Short operation label for logs (e.g. "broadcast", "snapshot"). */
  label: string;
  /** Remote IP for structured logs (already safe/sanitized by caller). */
  remoteIp?: string;
  /** Terminate the socket when a send fails or socket is not open. */
  terminateOnFailure?: boolean;
  /** Structured logger; defaults to no-op. */
  log?: SafeSendLogger;
  /** Minimum ms between repeated failure logs per socket+label. */
  logThrottleMs?: number;
}

interface FailureState {
  lastLogAt: number;
  suppressed: number;
}

const failureState = new WeakMap<object, Map<string, FailureState>>();

function shouldLogFailure(socket: object, key: string, now: number, throttleMs: number): { log: boolean; suppressed: number } {
  let byKey = failureState.get(socket);
  if (!byKey) {
    byKey = new Map<string, FailureState>();
    failureState.set(socket, byKey);
  }
  const state = byKey.get(key);
  if (!state || now - state.lastLogAt >= throttleMs) {
    const suppressed = state?.suppressed ?? 0;
    byKey.set(key, { lastLogAt: now, suppressed: 0 });
    return { log: true, suppressed };
  }
  state.suppressed += 1;
  return { log: false, suppressed: state.suppressed };
}

function logFailure(
  socket: object,
  options: SafeSendOptions,
  reason: string,
  error?: unknown
): void {
  const log = options.log;
  if (!log) return;
  const now = Date.now();
  const throttleMs = options.logThrottleMs ?? 5000;
  const decision = shouldLogFailure(socket, `${options.label}:${reason}`, now, throttleMs);
  if (!decision.log) return;

  const context: Record<string, unknown> = {
    label: options.label,
    reason,
  };
  if (options.remoteIp !== undefined) context.remoteIp = options.remoteIp;
  if (decision.suppressed > 0) context.suppressed = decision.suppressed;
  if (error !== undefined) {
    context.error = error instanceof Error ? error.message : String(error);
  }
  log('warn', 'ws_send_failed', context);
}

/**
 * Safely send a text payload. Returns true when the send was initiated.
 * Returns false when the socket was not ready or send failed.
 */
export function safeSend(
  socket: SafeSendSocket,
  data: string,
  options: SafeSendOptions
): boolean {
  try {
    if (socket.readyState !== socket.OPEN) {
      logFailure(socket, options, 'not_open');
      return false;
    }

    socket.send(data, (err?: Error) => {
      if (!err) return;
      logFailure(socket, options, 'async_error', err);
      if (options.terminateOnFailure) {
        try { socket.terminate(); } catch { /* ignore */ }
      }
    });
    return true;
  } catch (err) {
    logFailure(socket, options, 'sync_error', err);
    if (options.terminateOnFailure) {
      try { socket.terminate(); } catch { /* ignore */ }
    }
    return false;
  }
}
