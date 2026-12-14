import { describe, it, expect, vi } from 'vitest';
import { cleanupWsSocket } from '@/lib/ws-socket-cleanup';

function makeState() {
  const released: string[] = [];
  const setConnections = vi.fn();
  const clearHeartbeat = vi.fn();
  const clientSubscriptions = new Map<any, any>();
  const clientChainFilters = new Map<any, any>();
  const authenticatedClients = new WeakSet<object>();
  const connectionTracker = { release: (ip: string) => released.push(ip) };
  return {
    state: { clearHeartbeat, clientSubscriptions, clientChainFilters, authenticatedClients, connectionTracker, setConnections },
    released,
    setConnections,
    clearHeartbeat,
    clientSubscriptions,
    clientChainFilters,
    authenticatedClients,
  };
}

function makeSocket(overrides: Record<string, unknown> = {}) {
  return {
    remoteIp: '203.0.113.10',
    connectedAt: Date.now() - 5000,
    ...overrides,
  } as any;
}

describe('cleanupWsSocket', () => {
  it('clears state, releases tracker and updates metrics once', () => {
    const { state, released, setConnections, clearHeartbeat, clientSubscriptions, clientChainFilters, authenticatedClients } = makeState();
    const ws = makeSocket();
    clientSubscriptions.set(ws, new Set(['nodes']));
    clientChainFilters.set(ws, 50);
    authenticatedClients.add(ws);

    const first = cleanupWsSocket(ws, state, 7);

    expect(first).toBe(true);
    expect(clearHeartbeat).toHaveBeenCalledWith(ws);
    expect(clientSubscriptions.has(ws)).toBe(false);
    expect(clientChainFilters.has(ws)).toBe(false);
    expect(authenticatedClients.has(ws)).toBe(false);
    expect(released).toEqual(['203.0.113.10']);
    expect(setConnections).toHaveBeenCalledTimes(1);
    expect(setConnections).toHaveBeenCalledWith(7);
  });

  it('is idempotent for repeated close/error calls', () => {
    const { state, released, setConnections, clearHeartbeat } = makeState();
    const ws = makeSocket();

    expect(cleanupWsSocket(ws, state, 3)).toBe(true);
    expect(cleanupWsSocket(ws, state, 3)).toBe(false);
    expect(cleanupWsSocket(ws, state, 2)).toBe(false);

    expect(released).toEqual(['203.0.113.10']);
    expect(setConnections).toHaveBeenCalledTimes(1);
    expect(clearHeartbeat).toHaveBeenCalledTimes(1);
  });

  it('error then close releases tracker only once', () => {
    const { state, released, setConnections } = makeState();
    const ws = makeSocket();
    // error first
    expect(cleanupWsSocket(ws, state, 4)).toBe(true);
    // close after
    expect(cleanupWsSocket(ws, state, 4)).toBe(false);
    expect(released).toEqual(['203.0.113.10']);
    expect(setConnections).toHaveBeenCalledTimes(1);
  });

  it('handles partially initialized sockets safely', () => {
    const { state, released, setConnections } = makeState();
    const ws = makeSocket({ remoteIp: undefined, connectedAt: undefined });
    expect(() => cleanupWsSocket(ws, state, 0)).not.toThrow();
    expect(released).toEqual([]);
    expect(setConnections).toHaveBeenCalledTimes(1);
  });

  it('does not throw if tracker release fails', () => {
    const { state } = makeState();
    state.connectionTracker.release = () => { throw new Error('boom'); };
    const ws = makeSocket();
    expect(() => cleanupWsSocket(ws, state, 1)).not.toThrow();
  });

  it('send failure termination followed by close cleanup does not leak slot', async () => {
    const { safeSend } = await import('@/lib/ws-safe-send');
    const { state, released, setConnections } = makeState();
    const ws = makeSocket({
      OPEN: 1,
      readyState: 1,
      send() { throw new Error('broken pipe'); },
      terminate() { /* close would follow in real ws */ },
    });

    const ok = safeSend(ws, '{"x":1}', { label: 'broadcast', terminateOnFailure: true });
    expect(ok).toBe(false);

    // Simulate close handler after terminate
    cleanupWsSocket(ws, state, 0);
    cleanupWsSocket(ws, state, 0); // duplicate close/event

    expect(released).toEqual(['203.0.113.10']);
    expect(setConnections).toHaveBeenCalledTimes(1);
  });
});
