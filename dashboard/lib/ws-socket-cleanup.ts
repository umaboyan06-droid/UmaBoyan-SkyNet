export interface CleanupSocketLike {
  remoteIp?: string;
  pingTimer?: NodeJS.Timeout;
  pongDeadline?: NodeJS.Timeout;
  cleanupDone?: boolean;
}

export interface WsSocketCleanupState<T extends object> {
  clearHeartbeat: (ws: T) => void;
  clientSubscriptions: Map<object, unknown>;
  clientChainFilters: Map<object, unknown>;
  authenticatedClients: WeakSet<object>;
  connectionTracker: { release(ip: string): void };
  setConnections?: (count: number) => void;
}

/**
 * Idempotent socket cleanup. Safe for partially initialized sockets and for
 * repeated close/error/terminate event ordering.
 */
export function cleanupWsSocket<T extends CleanupSocketLike & object>(
  ws: T,
  state: WsSocketCleanupState<T>,
  activeConnections?: number,
): boolean {
  if (ws.cleanupDone) return false;
  ws.cleanupDone = true;

  try { state.clearHeartbeat(ws); } catch { /* best effort */ }
  try { state.clientSubscriptions.delete(ws); } catch { /* best effort */ }
  try { state.clientChainFilters.delete(ws); } catch { /* best effort */ }
  try { state.authenticatedClients.delete(ws); } catch { /* best effort */ }

  if (typeof ws.remoteIp === 'string' && ws.remoteIp.length > 0) {
    try { state.connectionTracker.release(ws.remoteIp); } catch { /* best effort */ }
  }

  if (typeof activeConnections === 'number' && state.setConnections) {
    try { state.setConnections(activeConnections); } catch { /* best effort */ }
  }

  return true;
}
