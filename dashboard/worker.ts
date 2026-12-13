// Standalone background-jobs worker for XDC SkyNet (issue #167).
// Run with: npm run worker   (or: npx tsx worker.ts)
//
// Moves all scheduled background work out of the Next.js web process so a
// crash/OOM in either process no longer takes down the other:
//   kill the dashboard → cron jobs, alert engine, escalation keep running
//   kill the worker    → dashboard stays up, just no fresh background updates
//
// What runs here (services/background-jobs.ts):
//   alert engine, alert escalation, block-hash divergence detector/resolver,
//   node discovery, container health checker, invalid-ancestor detector,
//   stall predictor, sealing backfill, RPC probe runner, contract watches.
// The Telegram bot (services/chatops-bot.ts) is webhook-driven and stays in
// the web process; alert delivery is triggered by the alert engine and runs
// wherever the engine runs — i.e. here.
//
// Communication: the worker reads from and writes to the same Postgres as
// the web process; there is no direct web→worker RPC. Web-triggered work
// continues to flow through the database exactly as before.
//
// The web process runs NO jobs unless RUN_BACKGROUND_JOBS=true (#1095, see
// lib/server-init.ts). This entry point calls startBackgroundJobs() directly
// and does not read that flag, so a missing env can never stop worker jobs.
//
// Metrics: the same prom-client registry as the web process, exposed on
// WORKER_METRICS_PORT (default 9108) via lib/metrics-http.ts. Series carry
// the registry default label process="worker" (METRICS_PROCESS_LABEL) so
// Prometheus can distinguish web vs worker.

// Must run before lib/metrics builds its registry — the dynamic imports in
// main() are evaluated after this line, static imports would not be.
process.env.METRICS_PROCESS_LABEL = process.env.METRICS_PROCESS_LABEL || 'worker';

// =============================================================================
// Structured logging (JSON-lines, same shape as ws-server.ts)
// =============================================================================

type LogLevel = 'debug' | 'info' | 'warn' | 'error' | 'fatal';

function jsonLog(level: LogLevel, message: string, context?: Record<string, unknown>): void {
  const entry: Record<string, unknown> = {
    timestamp: new Date().toISOString(),
    level,
    service: 'skynet-worker',
    message,
    ...context,
  };
  process.stdout.write(JSON.stringify(entry) + '\n');
}

// =============================================================================
// Configuration
// =============================================================================

const DATABASE_URL = process.env.DATABASE_URL;
const WORKER_METRICS_PORT = parseInt(process.env.WORKER_METRICS_PORT || '9108', 10);
const WORKER_SHUTDOWN_TIMEOUT_MS = parseInt(process.env.WORKER_SHUTDOWN_TIMEOUT_MS || '10000', 10);

export interface WorkerShutdownDeps {
  stopBackgroundJobs: () => Promise<void>;
  closePool: () => Promise<void>;
  log: (level: LogLevel, message: string, context?: Record<string, unknown>) => void;
  timeoutMs?: number;
  exit?: (code: number) => void;
  setTimer?: (fn: () => void, ms: number) => ReturnType<typeof setTimeout>;
  clearTimer?: (timer: ReturnType<typeof setTimeout>) => void;
}

export function createWorkerShutdown(deps: WorkerShutdownDeps): (signal: string) => Promise<void> {
  let shutdownPromise: Promise<void> | null = null;
  const timeoutMs = deps.timeoutMs ?? WORKER_SHUTDOWN_TIMEOUT_MS;
  const exit = deps.exit ?? ((code: number) => process.exit(code));
  const setTimer = deps.setTimer ?? ((fn: () => void, ms: number) => setTimeout(fn, ms));
  const clearTimer = deps.clearTimer ?? ((timer: ReturnType<typeof setTimeout>) => clearTimeout(timer));

  return (signal: string): Promise<void> => {
    if (shutdownPromise) {
      deps.log('warn', 'worker_shutdown_already_in_progress', { signal });
      return shutdownPromise;
    }

    shutdownPromise = (async () => {
      deps.log('info', 'worker_shutdown', { signal });
      let timedOut = false;
      const forceExitTimer = setTimer(() => {
        timedOut = true;
        deps.log('error', 'worker_shutdown_timeout', { timeoutMs });
        exit(1);
      }, timeoutMs);
      (forceExitTimer as { unref?: () => void }).unref?.();

      try {
        await deps.stopBackgroundJobs();
      } catch (err) {
        deps.log('error', 'worker_shutdown_error', {
          error: err instanceof Error ? err.message : String(err),
        });
      }

      // Close DB resources only after the final heartbeat/write path completes.
      try {
        await deps.closePool();
      } catch (err) {
        deps.log('error', 'worker_pool_close_error', {
          error: err instanceof Error ? err.message : String(err),
        });
      }

      clearTimer(forceExitTimer);
      if (!timedOut) {
        exit(0);
      }
    })();

    return shutdownPromise;
  };
}

export async function main(): Promise<void> {
  if (!DATABASE_URL) {
    jsonLog('fatal', 'DATABASE_URL environment variable is required');
    process.exit(1);
  }

  // A rejected promise or thrown error inside a single job tick must never
  // take the worker down — and with this split it can no longer take the
  // dashboard down either. Log and keep the timers running.
  process.on('unhandledRejection', (reason) => {
    jsonLog('error', 'unhandled_rejection', {
      error: reason instanceof Error ? reason.message : String(reason),
    });
  });
  process.on('uncaughtException', (err) => {
    jsonLog('error', 'uncaught_exception', { error: err.message, stack: err.stack });
  });

  jsonLog('info', 'worker_starting', {
    metricsPort: WORKER_METRICS_PORT,
    db: (DATABASE_URL as string).replace(/:[^:@]+@/, ':***@'),
  });

  const { startBackgroundJobs, stopBackgroundJobs, getJobStatus } = await import('./services/background-jobs');
  const { startMetricsHttpServer } = await import('./lib/metrics-http');
  const { closePool } = await import('./lib/db/pool');

  startBackgroundJobs();
  startMetricsHttpServer({ port: WORKER_METRICS_PORT, service: 'skynet-worker', log: jsonLog });

  jsonLog('info', 'worker_started', {
    jobs: getJobStatus().filter((j) => j.running).map((j) => j.name),
  });

  const shutdown = createWorkerShutdown({
    stopBackgroundJobs,
    closePool,
    log: jsonLog,
    timeoutMs: WORKER_SHUTDOWN_TIMEOUT_MS,
  });

  process.on('SIGTERM', () => { void shutdown('SIGTERM'); });
  process.on('SIGINT', () => { void shutdown('SIGINT'); });
}

const isDirectRun = typeof process.argv[1] === 'string' && /worker\.(ts|js)$/.test(process.argv[1]);
if (isDirectRun) {
  main().catch((err) => {
    jsonLog('fatal', 'worker_start_failed', {
      error: err instanceof Error ? err.message : String(err),
    });
    process.exit(1);
  });
}
