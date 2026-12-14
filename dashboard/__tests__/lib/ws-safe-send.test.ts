import { describe, it, expect, vi } from 'vitest';
import { safeSend, type SafeSendSocket, type SafeSendLogger } from '@/lib/ws-safe-send';

function makeSocket(overrides: Partial<SafeSendSocket & { readyState: number }> = {}) {
  const socket: SafeSendSocket & { readyState: number; terminated: boolean; sent: string[] } = {
    OPEN: 1,
    readyState: 1,
    sent: [],
    terminated: false,
    send(data: string, cb?: (err?: Error) => void) {
      this.sent.push(data);
      if (cb) cb();
    },
    terminate() {
      this.terminated = true;
    },
    ...overrides,
  };
  return socket;
}

describe('safeSend', () => {
  it('sends when socket is open', () => {
    const ws = makeSocket();
    const ok = safeSend(ws, '{"ok":true}', { label: 'test' });
    expect(ok).toBe(true);
    expect(ws.sent).toEqual(['{"ok":true}']);
  });

  it('skips closed/closing sockets without throwing', () => {
    const log = vi.fn();
    const ws = makeSocket({ readyState: 3 });
    const ok = safeSend(ws, '{"ok":true}', { label: 'broadcast', log: log as SafeSendLogger, remoteIp: '1.2.3.4' });
    expect(ok).toBe(false);
    expect(ws.sent).toEqual([]);
    expect(ws.terminated).toBe(false);
    expect(log).toHaveBeenCalledWith('warn', 'ws_send_failed', expect.objectContaining({ reason: 'not_open', label: 'broadcast' }));
  });

  it('handles synchronous send exception and isolates caller', () => {
    const log = vi.fn();
    const ws = makeSocket({
      send() {
        throw new Error('boom');
      },
    });
    const ok = safeSend(ws, '{"ok":true}', { label: 'snapshot', log: log as SafeSendLogger, terminateOnFailure: true });
    expect(ok).toBe(false);
    expect(ws.terminated).toBe(true);
    expect(log).toHaveBeenCalledWith('warn', 'ws_send_failed', expect.objectContaining({ reason: 'sync_error', error: 'boom' }));
  });

  it('handles asynchronous send callback error', () => {
    const log = vi.fn();
    const ws = makeSocket({
      send(_data: string, cb?: (err?: Error) => void) {
        cb?.(new Error('write failed'));
      },
    });
    const ok = safeSend(ws, '{"ok":true}', { label: 'broadcast', log: log as SafeSendLogger, terminateOnFailure: true });
    expect(ok).toBe(true); // send was initiated
    expect(ws.terminated).toBe(true);
    expect(log).toHaveBeenCalledWith('warn', 'ws_send_failed', expect.objectContaining({ reason: 'async_error', error: 'write failed' }));
  });

  it('throttles repeated failure logs for same socket/label', () => {
    const log = vi.fn();
    const ws = makeSocket({ readyState: 3 });
    for (let i = 0; i < 5; i++) {
      safeSend(ws, '{"ok":true}', { label: 'broadcast', log: log as SafeSendLogger, logThrottleMs: 60_000 });
    }
    expect(log).toHaveBeenCalledTimes(1);
  });

  it('does not log message contents', () => {
    const log = vi.fn();
    const ws = makeSocket({
      send() { throw new Error('boom'); },
    });
    safeSend(ws, '{"secret":"token"}', { label: 'x', log: log as SafeSendLogger });
    const serialized = JSON.stringify(log.mock.calls);
    expect(serialized).not.toContain('secret');
    expect(serialized).not.toContain('token');
  });
});

describe('safeSend broadcast isolation (behavioral)', () => {
  it('one failed socket does not prevent other sockets from receiving', () => {
    const bad = makeSocket({
      send() { throw new Error('broken pipe'); },
    });
    const good = makeSocket();
    const log = vi.fn();
    const sockets = [bad, good];
    const payload = '{"type":"nodes"}';

    for (const ws of sockets) {
      safeSend(ws, payload, { label: 'broadcast:nodes', log: log as SafeSendLogger, terminateOnFailure: true });
    }

    expect(bad.terminated).toBe(true);
    expect(good.sent).toEqual([payload]);
  });

  it('snapshot-style loop continues after a failed channel send', () => {
    const log = vi.fn();
    let calls = 0;
    const ws = makeSocket({
      send(_data: string, cb?: (err?: Error) => void) {
        calls++;
        if (calls === 1) throw new Error('first send failed');
        cb?.();
      },
    });
    const channels = ['nodes', 'blocks', 'consensus'];
    const delivered: string[] = [];

    for (const channel of channels) {
      const ok = safeSend(ws, `{"type":"${channel}"}`, { label: `snapshot:${channel}`, log: log as SafeSendLogger });
      if (ok) delivered.push(channel);
    }

    expect(delivered).toEqual(['blocks', 'consensus']);
    expect(calls).toBe(3);
  });
});
