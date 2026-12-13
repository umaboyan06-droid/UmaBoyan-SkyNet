import { describe, it, expect, beforeEach, vi } from 'vitest';
import { NextRequest } from 'next/server';
import { POST } from '@/app/api/v1/notifications/route';
import { createMockRequest, createAuthenticatedRequest, mockQuery, mockPgPool } from '@/lib/test-utils';

// POST /api/v1/notifications (#419)
// Alert ingestion endpoint called by the SkyOne agent (notify.sh).
// Auth: Bearer token — master key (env API_KEYS = 'test_master_key_12345')
// or a node-specific key from skynet.api_keys (mocked via mockPgPool).

const NODE_ID = '550e8400-e29b-41d4-a716-446655440000';
const OTHER_NODE_ID = '660e8400-e29b-41d4-a716-446655440000';

function validBody(overrides: Record<string, unknown> = {}) {
  return {
    level: 'critical',
    title: 'Node offline',
    message: 'Node stopped responding to heartbeats',
    type: 'node_down',
    ...overrides,
  };
}

// Prime the api_keys lookup (SELECT + last_used_at UPDATE) for a node key.
function mockNodeKeyAuth(nodeId: string, permissions: string[]) {
  mockPgPool.query
    .mockResolvedValueOnce({ rows: [{ node_id: nodeId, permissions }] })
    .mockResolvedValueOnce({ rows: [] });
}

describe('POST /api/v1/notifications', () => {
  beforeEach(() => {
    vi.clearAllMocks();
  });

  it.each(['critical', 'warning', 'info'] as const)(
    'ingests a %s notification and creates an incident',
    async (level) => {
      mockQuery.mockResolvedValue({ rows: [{ id: 'incident-1' }] });

      const req = createAuthenticatedRequest('POST', '/api/v1/notifications', {
        body: validBody({ level, nodeId: NODE_ID }),
      });

      const res = await POST(req);
      const data = await res.json();

      expect(res.status).toBe(201);
      expect(data.ok).toBe(true);
      expect(data.incidentId).toBe('incident-1');
      // INSERT params: (node_id, type, severity, title, description, status, auto_detected)
      const [sql, params] = mockQuery.mock.calls[0] as unknown as [string, unknown[]];
      expect(sql).toContain('INSERT INTO skynet.incidents');
      expect(params[0]).toBe(NODE_ID);
      expect(params[2]).toBe(level);
    }
  );

  it('rejects an invalid notification level', async () => {
    const req = createAuthenticatedRequest('POST', '/api/v1/notifications', {
      body: validBody({ level: 'error' }), // not in the enum
    });

    const res = await POST(req);
    const data = await res.json();

    expect(res.status).toBe(400);
    expect(data.code).toBe('BAD_REQUEST');
    expect(mockQuery).not.toHaveBeenCalled();
  });

  it('rejects a missing title', async () => {
    const req = createAuthenticatedRequest('POST', '/api/v1/notifications', {
      body: { level: 'warning' },
    });

    const res = await POST(req);
    expect(res.status).toBe(400);
    expect(mockQuery).not.toHaveBeenCalled();
  });

  it('returns 400 for malformed JSON body', async () => {
    const req = new NextRequest('http://localhost/api/v1/notifications', {
      method: 'POST',
      headers: new Headers({
        'content-type': 'application/json',
        authorization: 'Bearer test_master_key_12345',
      }),
      body: '{not valid json',
    });

    const res = await POST(req);
    const data = await res.json();

    expect(res.status).toBe(400);
    expect(data.code).toBe('BAD_REQUEST');
    expect(data.error).toBe('Invalid JSON body');
    expect(mockQuery).not.toHaveBeenCalled();
  });

  it('returns 400 for empty request body', async () => {
    const req = new NextRequest('http://localhost/api/v1/notifications', {
      method: 'POST',
      headers: new Headers({
        'content-type': 'application/json',
        authorization: 'Bearer test_master_key_12345',
      }),
      body: '',
    });

    const res = await POST(req);
    const data = await res.json();

    expect(res.status).toBe(400);
    expect(data.code).toBe('BAD_REQUEST');
    expect(data.error).toBe('Invalid JSON body');
    expect(mockQuery).not.toHaveBeenCalled();
  });

  it('returns 401 without an Authorization header', async () => {
    const req = createMockRequest('POST', '/api/v1/notifications', {
      body: validBody(),
    });

    const res = await POST(req);
    const data = await res.json();

    expect(res.status).toBe(401);
    expect(data.code).toBe('UNAUTHORIZED');
    expect(mockQuery).not.toHaveBeenCalled();
  });

  it('returns 401 for an unknown API key', async () => {
    // api_keys lookup finds nothing
    mockPgPool.query.mockResolvedValueOnce({ rows: [] });

    const req = createAuthenticatedRequest('POST', '/api/v1/notifications', {
      apiKey: 'xdc_unknownkey',
      body: validBody(),
    });

    const res = await POST(req);
    expect(res.status).toBe(401);
    expect(mockQuery).not.toHaveBeenCalled();
  });

  it('returns 403 when the node key lacks the notifications permission', async () => {
    mockNodeKeyAuth(NODE_ID, ['heartbeat']);

    const req = createAuthenticatedRequest('POST', '/api/v1/notifications', {
      apiKey: 'xdc_nodekey',
      body: validBody({ nodeId: NODE_ID }),
    });

    const res = await POST(req);
    const data = await res.json();

    expect(res.status).toBe(403);
    expect(data.code).toBe('FORBIDDEN');
    expect(mockQuery).not.toHaveBeenCalled();
  });

  it('returns 403 when a node key targets a different node', async () => {
    mockNodeKeyAuth(NODE_ID, ['notifications']);

    const req = createAuthenticatedRequest('POST', '/api/v1/notifications', {
      apiKey: 'xdc_nodekey',
      body: validBody({ nodeId: OTHER_NODE_ID }),
    });

    const res = await POST(req);
    const data = await res.json();

    expect(res.status).toBe(403);
    expect(data.code).toBe('FORBIDDEN');
    expect(mockQuery).not.toHaveBeenCalled();
  });

  it('falls back to the authenticated node id when body nodeId is omitted', async () => {
    mockNodeKeyAuth(NODE_ID, ['notifications']);
    mockQuery.mockResolvedValue({ rows: [{ id: 'incident-2' }] });

    const req = createAuthenticatedRequest('POST', '/api/v1/notifications', {
      apiKey: 'xdc_nodekey',
      body: validBody(), // no nodeId in body
    });

    const res = await POST(req);
    const data = await res.json();

    expect(res.status).toBe(201);
    expect(data.incidentId).toBe('incident-2');
    const [, params] = mockQuery.mock.calls[0] as unknown as [string, unknown[]];
    expect(params[0]).toBe(NODE_ID);
  });
});
