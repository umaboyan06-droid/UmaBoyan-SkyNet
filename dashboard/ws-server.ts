// Standalone WebSocket server for XDCNetOwn Dashboard
// Run with: npx tsx ws-server.ts

// #349: load .env.local / .env before any other import reads process.env.
import './lib/load-env';

import WebSocket, { WebSocketServer } from 'ws';
import { Pool, Client } from 'pg';
import crypto from 'crypto';
import { safeForLog } from './lib/logger';
import { remoteIpFromRequest } from './lib/remote-ip';
// R12: payload mapping + view SQL live in lib/stats-payload so the /stats
// SSR snapshot (app/stats/page.tsx) renders the identical frame — this file
// self-executes main() and can never be imported by the Next.js server.
// (R9/R10 anon masking — maskPublicIp/maskEmbeddedIps — is applied inside
// buildNodesMessageData's maskIps variant in that module.)
import {
  buildNodesMessageData,
  toIsoOrNull,
  toNumOrNull,
  STATS_NODES_SQL,
  STATS_NETWORK_SQL,
} from './lib/stats-payload';
// Refs #852/#837/#814 — peer-vs-agent-managed classification (see the
// getManagedNodeKeysCached() comment below for why this is cached).
import { fetchManagedNodeKeys } from './lib/node-source';
// #503: per-key channel ACL + per-IP abuse controls. All policy decisions
// live in lib/ws-acl (pure, unit-tested); this file only wires them in.
import {
  WS_PUBLIC_CHANNELS,
  WS_PRIVATE_CHANNELS,
  WS_ALL_CHANNELS,
  evaluateApiKeyRow,
  partitionSubscribe,
  WsConnectionTracker,
  checkWsMessageRate,
} from './lib/ws-acl';
// RT-SERVER-2: per-chain subscribe filtering (pure, unit-tested in
// __tests__/lib/ws-chain-filter.test.ts); this file only wires it in.
import {
  parseChainIdFilter,
  filterNodesPayloadForChain,
  filterBlocksPayloadForChain,
} from './lib/ws-chain-filter';
import type { StatsBlocksPayload, StatsNodesPayload } from './lib/hooks/useWebSocket';
// #501: Prometheus series for WS connections/broadcasts, scraped via the
// per-process metrics HTTP endpoint (this file's registry is separate from
// the Next.js one served at /api/v1/metrics).
import { recordWsBroadcast, setWsConnections, setWsQueueDepth } from './lib/metrics';
import { startMetricsHttpServer } from './lib/metrics-http';
// #162: WS_AUTH_REQUIRED=false is a local-dev-only opt-out; the decision of
// whether it takes effect is a pure function (unit-tested in
// __tests__/lib/ws-auth-policy.test.ts) so it can be verified without
// spinning up this self-executing server.
import { resolveWsAuthRequired } from './lib/ws-auth-policy';
import { resolveWsOriginAllowed, resolveWsAllowedOriginsConfig } from './lib/ws-origin-policy';
import { safeSend } from './lib/ws-safe-send';
import { cleanupWsSocket } from './lib/ws-socket-cleanup';
import { WsLifecycle, runWithTimeout } from './lib/ws-lifecycle';
// #975: single hashing implementation for skynet.api_keys.key_hash — shared
// with lib/auth.ts (REST) and lib/ethstats-auth.ts (ethstats hello).
import { hashApiKey } from './lib/api-keys';
import { latestRowPerNodeWide, consensusSnapshotRow } from './lib/db/queries/node-metrics-internal';

// =============================================================================
// Configuration
// =============================================================================

const WS_PORT = parseInt(process.env.WS_PORT || '3006');
const DATABASE_URL = process.env.DATABASE_URL;
// #352: `false` is an explicit LOCAL DEVELOPMENT opt-out — every socket is
// then trusted with the full channel set and no credential is needed (see
// the connection handler). Never set this in production; the pm2 config is
// guarded against it by __tests__/ecosystem-config.test.ts.
// #162: the opt-out is additionally hard-gated on NODE_ENV — a misconfigured
// WS_AUTH_REQUIRED=false in production is ignored (fail secure), the same way
// lib/auth.ts fails closed when API_KEYS is unset in production. See
// resolveWsAuthRequired for the pure decision and main() below for the
// startup warning fired when the opt-out is ignored.
const wsAuthResolution = resolveWsAuthRequired(process.env);
const WS_AUTH_REQUIRED = wsAuthResolution.required; // Default to true
// WS_ALLOWED_ORIGINS takes precedence; falls back to CORS_ALLOWED_ORIGINS.
// Blank/whitespace values are treated as unset. Empty/unset => same-host
// validation for browser Origin headers. Missing Origin is allowed for
// non-browser clients.
const WS_ALLOWED_ORIGINS = resolveWsAllowedOriginsConfig({
  WS_ALLOWED_ORIGINS: process.env.WS_ALLOWED_ORIGINS,
  CORS_ALLOWED_ORIGINS: process.env.CORS_ALLOWED_ORIGINS,
});

// Lifecycle/shutdown state (module scope so module-level helpers can guard).
const lifecycle = new WsLifecycle();
const WS_SHUTDOWN_TIMEOUT_MS = parseInt(process.env.WS_SHUTDOWN_TIMEOUT_MS || '10000', 10);

// Channel visibility (#486). Public stats channels are open to anonymous
// sockets (the /stats page needs them); ops channels require authentication.
// #503: the arrays are the single source of truth in lib/ws-acl.
const PUBLIC_CHANNELS  = new Set<string>(WS_PUBLIC_CHANNELS);
const PRIVATE_CHANNELS = new Set<string>(WS_PRIVATE_CHANNELS);

// Hardening knobs (all overridable via env)
const WS_MAX_CONNECTIONS = parseInt(process.env.WS_MAX_CONNECTIONS || '500');
// #503: per-IP concurrent connection cap — one abusive source must not be
// able to consume the whole WS_MAX_CONNECTIONS pool.
//
// Raised 20 -> 50. The 20 default was too tight for legitimate shared-egress
// callers: an operator team behind one NAT, or a browser holding several
// dashboard tabs, each of which opens its own socket. Hitting the cap closes
// with 1008, which reads to the user as "the dashboard is broken" rather than
// "you have too many tabs open".
//
// Still protective: 50 of WS_MAX_CONNECTIONS (500) is 10% of total capacity,
// so a single source cannot starve the pool — which is the property this cap
// exists for. Override per environment with WS_MAX_CONN_PER_IP.
const WS_MAX_CONN_PER_IP  = parseInt(process.env.WS_MAX_CONN_PER_IP  || '50');
const PING_INTERVAL_MS    = parseInt(process.env.WS_PING_INTERVAL_MS  || '30000'); // 30 s
const PONG_TIMEOUT_MS     = parseInt(process.env.WS_PONG_TIMEOUT_MS   || '10000'); // 10 s after ping
const IDLE_SWEEP_MS       = parseInt(process.env.WS_IDLE_SWEEP_MS     || '60000'); // 60 s sweep
const IDLE_TIMEOUT_MS     = parseInt(process.env.WS_IDLE_TIMEOUT_MS   || '300000'); // 5 min idle
const BACKPRESSURE_WARN   = parseInt(process.env.WS_BACKPRESSURE_WARN || String(1 * 1024 * 1024));  // 1 MB
const BACKPRESSURE_KILL   = parseInt(process.env.WS_BACKPRESSURE_KILL || String(4 * 1024 * 1024));  // 4 MB
// #501: Prometheus scrape endpoint for this process's registry.
const WS_METRICS_PORT     = parseInt(process.env.WS_METRICS_PORT || '9106');

if (!DATABASE_URL) {
  process.stderr.write(JSON.stringify({
    timestamp: new Date().toISOString(), level: 'fatal',
    service: 'skynet-ws', message: 'DATABASE_URL environment variable is required',
  }) + '\n');
  process.exit(1);
}

const DB_URL: string = DATABASE_URL;

// =============================================================================
// Structured logging (JSON-lines, matching dashboard Sprint 7 Day 4 format)
// =============================================================================

type LogLevel = 'debug' | 'info' | 'warn' | 'error' | 'fatal';

function jsonLog(level: LogLevel, message: string, context?: Record<string, unknown>): void {
  const entry: Record<string, unknown> = {
    timestamp: new Date().toISOString(),
    level,
    service: 'skynet-ws',
    message,
    ...context,
  };
  process.stdout.write(JSON.stringify(entry) + '\n');
}

function wsSend(ws: HardenedWebSocket, data: string, label: string, terminateOnFailure = false): boolean {
  return safeSend(ws, data, {
    label,
    remoteIp: safeForLog(ws.remoteIp),
    terminateOnFailure,
    log: (level, message, context) => jsonLog(level, message, context),
  });
}

// =============================================================================
// Extended socket type
// =============================================================================

interface HardenedWebSocket extends WebSocket {
  // Auth
  isAuthenticated: boolean;
  userId?: string;
  nodeId?: string;
  // #503: channels this socket may subscribe to / receive (anonymous →
  // public stats channels; authed key → its ACL; master env key → all).
  allowedChannels: Set<string>;
  // Heartbeat
  pingTimer?: NodeJS.Timeout;
  pongDeadline?: NodeJS.Timeout;
  // Idle tracking
  lastActivityAt: number;
  // Connection tracking
  connectedAt: number;
  remoteIp: string;
  cleanupDone?: boolean;
}

// =============================================================================
// Database pool
// =============================================================================

const pool = new Pool({
  connectionString: DB_URL,
  max: 5,
  idleTimeoutMillis: 30000,
});

// =============================================================================
// Per-client state
// =============================================================================

const clientSubscriptions = new Map<WebSocket, Set<string>>();
// RT-SERVER-2: optional per-socket chain filter set via
// { type: 'subscribe', channels: [...], chainId: 51 }. When present, the
// nodes/blocks frames sent to that socket carry only the selected chain
// (payload slimming); chainId:null / 'all' on a later subscribe clears it.
const clientChainFilters = new Map<WebSocket, number>();
const authenticatedClients = new WeakSet<WebSocket>();
// #503: per-IP concurrent connection gauge (acquire on connect, release on close).
const connectionTracker = new WsConnectionTracker(WS_MAX_CONN_PER_IP);

// =============================================================================
// Data query helpers
// =============================================================================

async function dbQuery(text: string, params?: unknown[]): Promise<{ rows: unknown[] }> {
  const client = await pool.connect();
  try {
    return await client.query(text, params);
  } finally {
    client.release();
  }
}

async function getLatestMetrics(): Promise<unknown[]> {
  try {
    // Per-node LATERAL lookup instead of a DISTINCT ON over the full
    // (~1M-row) node_metrics table: rides idx_metrics_node_time
    // (node_id, collected_at DESC) at ~1ms/node instead of a ~1s sort.
    const result = await latestRowPerNodeWide(dbQuery);
    return result.rows;
  } catch {
    return [];
  }
}

async function getActiveIncidents(): Promise<unknown[]> {
  try {
    const result = await dbQuery(`
      SELECT i.id, i.node_id, i.type, i.severity, i.title, i.description,
             i.suggested_fix, i.status, i.detected_at, i.resolved_at,
             i.auto_detected, i.last_seen, i.fingerprint, i.message, i.context,
             -- context_history grows unbounded (observed 8.6MB/incident); cap it so
             -- the serialized broadcast stays under the backpressure kill threshold.
             CASE WHEN octet_length(i.context_history::text) > 10000
                  THEN '[]'::jsonb ELSE i.context_history END AS context_history,
             i.occurrence_count, i.first_seen, i.heal_action, i.heal_success,
             i.heal_attempts, n.name as node_name
      FROM skynet.incidents i
      JOIN skynet.nodes n ON i.node_id = n.id
      WHERE i.status = 'active'
      ORDER BY i.detected_at DESC
      LIMIT 50
    `);
    return result.rows;
  } catch {
    return [];
  }
}

async function getPeersOverview(): Promise<{
  totalPeers: number;
  byCountry: Record<string, number>;
  byDirection: { inbound: number; outbound: number };
}> {
  try {
    const result = await dbQuery(`
      WITH latest_peers AS (
        SELECT DISTINCT ON (peer_enode)
          peer_enode, remote_ip, country, direction
        FROM skynet.peer_snapshots
        WHERE collected_at > NOW() - INTERVAL '10 minutes'
        ORDER BY peer_enode, collected_at DESC
      )
      SELECT
        COUNT(*) as total_peers,
        COUNT(*) FILTER (WHERE direction = 'inbound') as inbound,
        COUNT(*) FILTER (WHERE direction = 'outbound') as outbound
      FROM latest_peers
    `);
    const row = (result.rows[0] as Record<string, string>) || {};
    return {
      totalPeers: parseInt(row.total_peers || '0'),
      byCountry: {},
      byDirection: {
        inbound: parseInt(row.inbound || '0'),
        outbound: parseInt(row.outbound || '0'),
      },
    };
  } catch {
    return { totalPeers: 0, byCountry: {}, byDirection: { inbound: 0, outbound: 0 } };
  }
}

async function getLatestHealth(): Promise<unknown | null> {
  try {
    const result = await dbQuery(`
      SELECT * FROM skynet.network_health
      ORDER BY collected_at DESC
      LIMIT 1
    `);
    return result.rows[0] || null;
  } catch {
    return null;
  }
}

// =============================================================================
// XDCStats consolidation (issue #479): skynet.v_stats_* view queries
// =============================================================================

type StatsRow = Record<string, unknown>;

// The v_stats_* views may not exist until their migration is applied. Log the
// failure once per view, then keep returning empty data so the broadcast loop
// never crashes.
const statsQueryErrorLogged = new Set<string>();

function logStatsQueryErrorOnce(view: string, error: unknown): void {
  if (statsQueryErrorLogged.has(view)) return;
  statsQueryErrorLogged.add(view);
  jsonLog('warn', 'ws_stats_view_query_failed', {
    view,
    error: safeForLog(error instanceof Error ? error.message : String(error)),
  });
}

async function getStatsNodes(): Promise<StatsRow[]> {
  try {
    const result = await dbQuery(STATS_NODES_SQL);
    return result.rows as StatsRow[];
  } catch (error) {
    logStatsQueryErrorOnce('skynet.v_stats_nodes', error);
    return [];
  }
}

async function getStatsNetwork(): Promise<StatsRow[]> {
  try {
    const result = await dbQuery(STATS_NETWORK_SQL);
    return result.rows as StatsRow[];
  } catch (error) {
    logStatsQueryErrorOnce('skynet.v_stats_network', error);
    return [];
  }
}

// Refs #852/#837/#814 — (name, chain_id) keys of agent-managed nodes, so the
// 'nodes' broadcast can tell an ethstats-discovered peer apart from a node
// with a skynet.api_keys row (see lib/node-source.ts). api_keys is a handful
// of rows fleet-wide and this changes only on registration/deprovisioning,
// so it's cached briefly rather than re-queried on every broadcast tick
// (same TTL-cache shape as topMinersCache below).
const MANAGED_NODE_KEYS_CACHE_MS = 30_000;
let managedNodeKeysCache: { value: Set<string>; at: number } | null = null;

async function getManagedNodeKeysCached(): Promise<Set<string>> {
  const now = Date.now();
  if (managedNodeKeysCache !== null && now - managedNodeKeysCache.at <= MANAGED_NODE_KEYS_CACHE_MS) {
    return managedNodeKeysCache.value;
  }
  try {
    const value = await fetchManagedNodeKeys((text) => dbQuery(text));
    managedNodeKeysCache = { value, at: now };
    return value;
  } catch (error) {
    logStatsQueryErrorOnce('skynet.api_keys', error);
    // Fail closed to the previous value (if any) rather than momentarily
    // relabeling every managed node as a peer on a transient DB hiccup.
    return managedNodeKeysCache?.value ?? new Set<string>();
  }
}

// ── In-memory recent blocks for memory-only chains (persistBlocks=false) ─────
// Those chains write no skynet.stats_blocks rows (see lib/chains.ts +
// upsertEthstatsNode); their recent-blocks ticker and mini charts come from
// this ring instead, fed by pg_notify('stats_block_live', <json>) from the
// ethstats ingest. Rows are shaped like v_stats_charts output (oldest->newest
// per chain) so buildBlocksMessageData consumes them unchanged. Capped per
// chain → bounded memory; nothing persists across a ws-server restart (the
// ticker simply refills within ~40 blocks).
const LIVE_BLOCKS_WINDOW = 40; // matches v_stats_charts rn <= 40
const liveBlocksByChain = new Map<string, StatsRow[]>();

function recordLiveBlock(raw: string): void {
  let b: Record<string, unknown>;
  try { b = JSON.parse(raw) as Record<string, unknown>; } catch { return; }
  const chainId = Number(b.c);
  const number = Number(b.n);
  if (!Number.isFinite(chainId) || !Number.isFinite(number)) return;
  const key = String(chainId);
  const rows = liveBlocksByChain.get(key) ?? [];
  // Dedup replays from multiple nodes: one entry per block number (keep first).
  if (rows.some((r) => Number(r.number) === number)) return;
  const btSec = Number(b.bt);
  const prev = rows[rows.length - 1];
  const prevBt = prev ? Number(prev.block_ts_sec) : NaN;
  // block_time_ms like v_stats_charts: consecutive number, positive, <= 2 min.
  const blockTimeMs =
    prev && Number(prev.number) + 1 === number &&
    Number.isFinite(prevBt) && Number.isFinite(btSec) &&
    btSec > prevBt && btSec - prevBt <= 120
      ? (btSec - prevBt) * 1000
      : null;
  rows.push({
    chain_id: chainId,
    number,
    hash: typeof b.h === 'string' ? b.h : null,
    miner: typeof b.m === 'string' ? b.m : null,
    difficulty: b.diff == null ? null : String(b.diff),
    tx_count: Number.isFinite(Number(b.tx)) ? Number(b.tx) : null,
    gas_used: Number.isFinite(Number(b.gu)) ? Number(b.gu) : null,
    block_ts: Number.isFinite(btSec) ? new Date(btSec * 1000).toISOString() : null,
    block_ts_sec: btSec, // internal: next block's block_time_ms; ignored downstream
    first_seen_at: Number.isFinite(Number(b.fs)) ? new Date(Number(b.fs) * 1000).toISOString() : null,
    block_time_ms: blockTimeMs,
  });
  // Rare cross-node out-of-order arrival: keep oldest->newest by number.
  rows.sort((a, c) => Number(a.number) - Number(c.number));
  if (rows.length > LIVE_BLOCKS_WINDOW) rows.splice(0, rows.length - LIVE_BLOCKS_WINDOW);
  liveBlocksByChain.set(key, rows);
}

function liveBlocksRows(): StatsRow[] {
  const out: StatsRow[] = [];
  for (const rows of liveBlocksByChain.values()) out.push(...rows);
  return out;
}

async function getStatsCharts(): Promise<StatsRow[]> {
  try {
    const result = await dbQuery(`
      SELECT * FROM skynet.v_stats_charts
      ORDER BY chain_id, number ASC
    `);
    // Append in-memory rows for memory-only chains, which have no
    // v_stats_charts rows. Each chain is wholly in one source, so the per-chain
    // oldest->newest order buildBlocksMessageData needs is preserved.
    return [...(result.rows as StatsRow[]), ...liveBlocksRows()];
  } catch (error) {
    logStatsQueryErrorOnce('skynet.v_stats_charts', error);
    return liveBlocksRows();
  }
}

// Propagation histogram buckets (ms). bucketMs = bucket upper bound; the final
// sentinel stands for the open-ended "2500+ ms" bucket (kept numeric for JSON).
const PROPAGATION_BUCKET_EDGES_MS = [100, 250, 500, 1000, 2500];
const PROPAGATION_OVERFLOW_BUCKET_MS = 10000;

function buildBlocksMessageData(
  chartRows: StatsRow[],
  nodeRows: StatsRow[],
  networkRows: StatsRow[],
  // RT-SERVER-2(b): the frequent stats_block notify rebroadcast reuses the
  // last computed topMiners (< 30s old) instead of recomputing it per push —
  // miner rankings move slowly relative to the ~2s block cadence. Callers
  // outside that path omit this argument and always get a fresh computation.
  cachedTopMiners?: Record<string, Array<{ miner: string; blocks: number }>>,
) {
  // Group chart rows by chain (already ordered oldest -> newest by the query).
  const chartsByChain = new Map<string, StatsRow[]>();
  for (const row of chartRows) {
    const key = String(row.chain_id);
    const rows = chartsByChain.get(key);
    if (rows) rows.push(row);
    else chartsByChain.set(key, [row]);
  }

  const charts: Record<string, {
    blockTime: Array<number | null>;
    difficulty: Array<string | number | null>;
    txCount: Array<number | null>;
    gasUsed: Array<number | null>;
    labels: Array<number>;
  }> = {};
  const best: Record<string, { number: number; hash: string | null; ts: string | null }> = {};
  // RT-UI-1: last N blocks per chain for the live recent-blocks ticker.
  // Chart rows arrive oldest -> newest, so take the tail and reverse.
  const RECENT_BLOCKS_WINDOW = 15;
  const recent: Record<string, Array<{
    number: number;
    hash: string | null;
    miner: string | null;
    txCount: number | null;
    gasUsed: number | null;
    blockTs: string | null;
    firstSeenAt: string | null;
  }>> = {};

  for (const [key, rows] of chartsByChain) {
    charts[key] = {
      blockTime: rows.map((r) => toNumOrNull(r.block_time_ms)),
      difficulty: rows.map((r) =>
        r.difficulty === null || r.difficulty === undefined
          ? null
          : (r.difficulty as string | number)
      ),
      txCount: rows.map((r) => toNumOrNull(r.tx_count)),
      gasUsed: rows.map((r) => toNumOrNull(r.gas_used)),
      labels: rows.map((r) => toNumOrNull(r.number) ?? 0),
    };
    const top = rows[rows.length - 1];
    if (top && toNumOrNull(top.number) !== null) {
      best[key] = {
        number: toNumOrNull(top.number) as number,
        hash: (top.hash as string | null) ?? null,
        ts: toIsoOrNull(top.block_ts),
      };
    }
    recent[key] = rows
      .slice(-RECENT_BLOCKS_WINDOW)
      .reverse()
      .map((r) => ({
        number: toNumOrNull(r.number) ?? 0,
        hash: (r.hash as string | null) ?? null,
        miner: r.miner === null || r.miner === undefined ? null : String(r.miner),
        txCount: toNumOrNull(r.tx_count),
        gasUsed: toNumOrNull(r.gas_used),
        blockTs: toIsoOrNull(r.block_ts),
        firstSeenAt: toIsoOrNull(r.first_seen_at),
      }));
  }

  // topMiners: prefer the pre-aggregated jsonb from v_stats_network; fall back
  // to counting miners across the chain's chart rows. Skipped entirely when
  // the caller passed a still-fresh cached value (RT-SERVER-2(b)).
  const topMiners: Record<string, Array<{ miner: string; blocks: number }>> = cachedTopMiners ?? {};
  if (!cachedTopMiners) {
  for (const row of networkRows) {
    const key = String(row.chain_id);
    const raw = row.top_miners;
    if (Array.isArray(raw) && raw.length > 0) {
      topMiners[key] = raw.map((m) => {
        const entry = m as StatsRow;
        return {
          miner: String(entry.miner ?? ''),
          blocks: toNumOrNull(entry.blocks) ?? 0,
        };
      });
    }
  }
  for (const [key, rows] of chartsByChain) {
    if (topMiners[key]) continue;
    const counts = new Map<string, number>();
    for (const r of rows) {
      if (r.miner === null || r.miner === undefined) continue;
      const miner = String(r.miner);
      counts.set(miner, (counts.get(miner) ?? 0) + 1);
    }
    topMiners[key] = Array.from(counts.entries())
      .map(([miner, blocks]) => ({ miner, blocks }))
      .sort((a, b) => b.blocks - a.blocks);
  }
  }

  // propagationHistogram: v_stats_charts has no per-block propagation data, so
  // bucket v_stats_nodes.propagation_ms per chain instead.
  const propagationHistogram: Record<string, Array<{ bucketMs: number; count: number }>> = {};
  for (const row of nodeRows) {
    if (row.chain_id === null || row.chain_id === undefined) continue;
    const key = String(row.chain_id);
    if (!propagationHistogram[key]) {
      propagationHistogram[key] = [
        ...PROPAGATION_BUCKET_EDGES_MS.map((bucketMs) => ({ bucketMs, count: 0 })),
        { bucketMs: PROPAGATION_OVERFLOW_BUCKET_MS, count: 0 },
      ];
    }
    const ms = toNumOrNull(row.propagation_ms);
    if (ms === null) continue;
    const bucket =
      PROPAGATION_BUCKET_EDGES_MS.find((edge) => ms < edge) ?? PROPAGATION_OVERFLOW_BUCKET_MS;
    const entry = propagationHistogram[key].find((b) => b.bucketMs === bucket);
    if (entry) entry.count += 1;
  }

  // best fallback: chains with no chart rows still report v_stats_network.best_block.
  for (const row of networkRows) {
    const key = String(row.chain_id);
    if (best[key]) continue;
    // #537: a stale chain's best_block is node-reported history, not a live
    // tip — including it lets a years-old height win the 'all'-mode chart slot.
    if (row.blocks_fresh === false) continue;
    const bestBlock = toNumOrNull(row.best_block);
    if (bestBlock === null) continue;
    best[key] = {
      number: bestBlock,
      hash: (row.best_block_hash as string | null) ?? null,
      ts: null,
    };
  }

  return { charts, topMiners, propagationHistogram, best, recent };
}

// =============================================================================
// Consensus war-room channel (operators)
// =============================================================================

interface ConsensusSnapshot {
  blockNumber: number | null;
  epoch: number | null;
  blocksInEpoch: number | null;
  qcValid: boolean | null;
  qcSignatures: number | null;
  voteParticipationPercent: number | null;
  gapBlockDetected: boolean;
}

const CONSENSUS_EPOCH_LENGTH = 900;

async function getConsensusSnapshot(): Promise<ConsensusSnapshot> {
  const empty: ConsensusSnapshot = {
    blockNumber: null,
    epoch: null,
    blocksInEpoch: null,
    qcValid: null,
    qcSignatures: null,
    voteParticipationPercent: null,
    gapBlockDetected: false,
  };
  try {
    const result = await consensusSnapshotRow(dbQuery);
    const row = result.rows[0] as Record<string, unknown> | undefined;
    if (!row || row.block_height === null || row.block_height === undefined) return empty;
    const block = Number(row.block_height);
    return {
      blockNumber: block,
      epoch: (row.consensus_epoch as number | null) ?? Math.floor(block / CONSENSUS_EPOCH_LENGTH),
      blocksInEpoch: block % CONSENSUS_EPOCH_LENGTH,
      qcValid: (row.qc_valid as boolean | null) ?? null,
      qcSignatures: (row.qc_signatures as number | null) ?? null,
      voteParticipationPercent: (row.vote_participation_percent as number | null) ?? null,
      gapBlockDetected: (row.gap_block_detected as boolean | null) ?? false,
    };
  } catch {
    return empty;
  }
}

let lastConsensusKey = '';

async function broadcastConsensusIfChanged(wss: WebSocketServer): Promise<void> {
  if (lifecycle.shuttingDown) return;
  const snap = await getConsensusSnapshot();
  if (lifecycle.shuttingDown || snap.blockNumber === null) return;
  const key = `${snap.blockNumber}:${snap.qcValid}:${snap.gapBlockDetected}:${snap.voteParticipationPercent}`;
  if (key === lastConsensusKey) return;
  lastConsensusKey = key;
  broadcastToChannel(wss, 'consensus', snap);
}

// =============================================================================
// Backpressure-aware broadcast
// =============================================================================

interface BroadcastMessage {
  type: 'metrics' | 'incidents' | 'peers' | 'health' | 'nodes' | 'blocks' | 'consensus' | 'error' | 'ack' | 'auth_required' | 'auth_success';
  data: unknown;
  timestamp: string;
}

// R9: last serialized frame per broadcast channel, with its build time.
// New subscribers get this snapshot immediately on connect/subscribe instead
// of staring at a spinner until the next 10s tick (the "lone spinner"
// first-90-seconds gap). Frames older than SNAPSHOT_FRESH_MS are treated as
// absent and a refresh is triggered instead of serving stale-as-live data.
const SNAPSHOT_FRESH_MS = 30_000;

// RT-SERVER-2: entries keep the raw data + timestamp alongside the serialized
// frames so sockets with a chainId filter can be served per-chain frames
// (built on demand, memoized per broadcast) on both the broadcast and the
// snapshot paths.
interface ChannelFrameEntry {
  frame: string;
  anonFrame: string | null;
  at: number;
  data: unknown;
  anonData: unknown;
  timestamp: string;
}
const lastChannelFrames = new Map<string, ChannelFrameEntry>();

/**
 * RT-SERVER-2: pick the serialized frame for one socket. Sockets without a
 * chainId filter (or on non-filterable channels) get the pre-serialized full
 * / anon frame; filtered sockets get a per-chain frame, memoized in `memo`
 * (keyed by chainId + variant) so N filtered sockets on the same chain cost
 * one JSON.stringify per broadcast, not N.
 */
function frameForSocket(
  channel: string,
  entry: ChannelFrameEntry,
  ws: HardenedWebSocket,
  memo: Map<string, string>,
): string {
  const anon = entry.anonFrame !== null && !ws.isAuthenticated;
  const chainId = clientChainFilters.get(ws);
  if (chainId === undefined || (channel !== 'nodes' && channel !== 'blocks')) {
    return anon ? (entry.anonFrame as string) : entry.frame;
  }
  const memoKey = `${chainId}:${anon ? 'anon' : 'full'}`;
  const hit = memo.get(memoKey);
  if (hit !== undefined) return hit;
  const base = anon ? entry.anonData : entry.data;
  const filtered = channel === 'nodes'
    ? filterNodesPayloadForChain(base as StatsNodesPayload, chainId)
    : filterBlocksPayloadForChain(base as StatsBlocksPayload, chainId);
  const frame = JSON.stringify({ type: channel, data: filtered, timestamp: entry.timestamp });
  memo.set(memoKey, frame);
  return frame;
}

function broadcastToChannel(wss: WebSocketServer, channel: string, data: unknown, anonData?: unknown): void {
  if (lifecycle.shuttingDown) return;
  const message: BroadcastMessage = {
    type: channel as BroadcastMessage['type'],
    data,
    timestamp: new Date().toISOString(),
  };
  const messageStr = JSON.stringify(message);
  // R9: channels may carry a redacted variant for anonymous sockets (nodes:
  // masked IPs). Anonymous sockets receive anonData; authenticated sockets
  // receive the full frame. Both are cached for the snapshot path.
  const anonStr = anonData !== undefined
    ? JSON.stringify({ ...message, data: anonData })
    : null;
  const entry: ChannelFrameEntry = {
    frame: messageStr,
    anonFrame: anonStr,
    at: Date.now(),
    data,
    anonData: anonData !== undefined ? anonData : data,
    timestamp: message.timestamp,
  };
  lastChannelFrames.set(channel, entry);
  const filteredFrameMemo = new Map<string, string>();
  recordWsBroadcast(channel); // #501

  wss.clients.forEach((socket) => {
    const ws = socket as HardenedWebSocket;
    if (ws.readyState !== WebSocket.OPEN) return;

    const subs = clientSubscriptions.get(ws);
    if (!subs?.has(channel) && !subs?.has('all')) return;

    // #486 — ops channels are never sent to anonymous sockets, regardless of
    // how the subscription was obtained (default subs, 'all' wildcard, or an
    // explicit subscribe before the gate existed).
    if (PRIVATE_CHANNELS.has(channel) && !ws.isAuthenticated) return;

    // #503 — defense in depth: even if a subscription predates an ACL
    // narrowing, a socket never receives a channel outside its allowed set.
    if (!ws.allowedChannels?.has(channel)) return;

    // --- Primitive 4: Backpressure ---
    const buffered = ws.bufferedAmount;
    if (buffered > BACKPRESSURE_KILL) {
      jsonLog('warn', 'ws_backpressure_kill', {
        remoteIp: safeForLog(ws.remoteIp),
        bufferedBytes: buffered,
        threshold: BACKPRESSURE_KILL,
      });
      ws.terminate();
      return;
    }
    if (buffered > BACKPRESSURE_WARN) {
      jsonLog('warn', 'ws_backpressure_skip', {
        remoteIp: safeForLog(ws.remoteIp),
        bufferedBytes: buffered,
        threshold: BACKPRESSURE_WARN,
      });
      return; // skip this client, don't block the loop
    }

    wsSend(ws, frameForSocket(channel, entry, ws, filteredFrameMemo), `broadcast:${channel}`, true);
  });
}

// RT-SERVER-2(b): last computed blocks topMiners with its build time. The
// stats_block notify rebroadcast (every ~2s per block) reuses it for up to
// TOP_MINERS_CACHE_MS instead of re-deriving miner rankings per push; the
// 10s tick keeps computing fresh and re-primes the cache.
const TOP_MINERS_CACHE_MS = 30_000;
let topMinersCache: {
  value: Record<string, Array<{ miner: string; blocks: number }>>;
  at: number;
} | null = null;

function buildBlocksDataReusingTopMiners(
  chartRows: StatsRow[],
  nodeRows: StatsRow[],
  networkRows: StatsRow[],
) {
  const now = Date.now();
  const cached =
    topMinersCache !== null && now - topMinersCache.at <= TOP_MINERS_CACHE_MS
      ? topMinersCache.value
      : undefined;
  const data = buildBlocksMessageData(chartRows, nodeRows, networkRows, cached);
  if (!cached) topMinersCache = { value: data.topMiners, at: now };
  return data;
}

async function broadcastUpdates(wss: WebSocketServer): Promise<void> {
  if (lifecycle.shuttingDown) return;
  // R9: with no connected clients the 10s tick ran 7 DB queries forever for
  // zero consumers. Skip; the snapshot-refresh path re-primes the cache the
  // moment a subscriber appears.
  if (wss.clients.size === 0) return;
  try {
    const [metrics, incidents, peers, health, statsNodes, statsNetwork, statsCharts, managedNodeKeys] = await Promise.all([
      getLatestMetrics(),
      getActiveIncidents(),
      getPeersOverview(),
      getLatestHealth(),
      getStatsNodes(),
      getStatsNetwork(),
      getStatsCharts(),
      getManagedNodeKeysCached(),
    ]);
    broadcastToChannel(wss, 'metrics',   { nodes: (metrics as unknown[]).length, data: metrics });
    broadcastToChannel(wss, 'incidents', { count: (incidents as unknown[]).length, data: incidents });
    broadcastToChannel(wss, 'peers',   peers);
    broadcastToChannel(wss, 'health',  health);
    broadcastToChannel(
      wss,
      'nodes',
      buildNodesMessageData(statsNodes, statsNetwork, false, managedNodeKeys),
      buildNodesMessageData(statsNodes, statsNetwork, true, managedNodeKeys) // R9 anon variant: masked IPs
    );
    // RT-SERVER-2(b): the 10s tick always computes topMiners fresh and
    // re-primes the cache the frequent notify rebroadcast reuses.
    const blocksData = buildBlocksMessageData(statsCharts, statsNodes, statsNetwork);
    topMinersCache = { value: blocksData.topMiners, at: Date.now() };
    broadcastToChannel(wss, 'blocks',  blocksData);
  } catch (error) {
    jsonLog('error', 'ws_broadcast_error', {
      stack: safeForLog(error instanceof Error ? error.stack : String(error)),
    });
  }
}

/**
 * R9: send the cached fresh frames for every channel this socket is
 * subscribed to (private channels only when authenticated — the same gate
 * broadcastToChannel applies). Returns true when every wanted channel had a
 * fresh frame to serve; false means the caller should trigger a refresh.
 */
function sendSnapshotToSocket(ws: HardenedWebSocket): boolean {
  if (lifecycle.shuttingDown) return true;
  if (ws.readyState !== WebSocket.OPEN) return true;
  const subs = clientSubscriptions.get(ws);
  if (!subs || subs.size === 0) return true;
  const wanted = subs.has('all')
    ? [...PUBLIC_CHANNELS, ...PRIVATE_CHANNELS]
    : Array.from(subs);
  let allFresh = true;
  const filteredFrameMemo = new Map<string, string>();
  for (const channel of wanted) {
    if (PRIVATE_CHANNELS.has(channel) && !ws.isAuthenticated) continue;
    if (!PUBLIC_CHANNELS.has(channel) && !PRIVATE_CHANNELS.has(channel)) continue;
    const entry = lastChannelFrames.get(channel);
    if (entry && Date.now() - entry.at <= SNAPSHOT_FRESH_MS) {
      if (!wsSend(ws, frameForSocket(channel, entry, ws, filteredFrameMemo), `snapshot:${channel}`, true)) {
        // Failed send: skip this channel but keep evaluating others.
      }
    } else {
      allFresh = false;
    }
  }
  return allFresh;
}

/** Coalesced one-shot refresh for snapshot misses (subscribe/connect storms
 * collapse onto a single broadcastUpdates run). */
let snapshotRefresh: Promise<void> | null = null;
function triggerSnapshotRefresh(wss: WebSocketServer): void {
  if (lifecycle.shuttingDown || snapshotRefresh) return;
  snapshotRefresh = broadcastUpdates(wss)
    .catch((err) =>
      jsonLog('error', 'ws_snapshot_refresh_error', {
        stack: safeForLog(err instanceof Error ? err.stack : String(err)),
      })
    )
    .finally(() => {
      snapshotRefresh = null;
    });
}

// =============================================================================
// Authentication
// =============================================================================

interface AuthenticatedWebSocket extends WebSocket {
  userId?: string;
  nodeId?: string;
  isAuthenticated: boolean;
}

function authenticateClient(token: string): { valid: boolean; userId?: string; nodeId?: string } {
  // #536: timing-safe compare against master API keys. The JWT path was
  // removed — no JWT issuer exists in this codebase, and JWT_SECRET fell
  // back to API_KEYS[0] / a public default, making it pure attack surface.
  const apiKeys = (process.env.API_KEYS?.split(',') || []).map((k) => k.trim()).filter(Boolean);
  const tokenBuf = Buffer.from(token);
  const isValid = apiKeys.some((key) => {
    const keyBuf = Buffer.from(key);
    return keyBuf.length === tokenBuf.length && crypto.timingSafeEqual(tokenBuf, keyBuf);
  });
  return isValid ? { valid: true, userId: 'api-key-user' } : { valid: false };
}

interface WsAuthResult {
  valid: boolean;
  userId?: string;
  nodeId?: string;
  /** null = unrestricted (master env key); otherwise the key's channel ACL. */
  allowedChannels: Set<string> | null;
  /** Server-log-only failure detail — never sent to the client. */
  reason?: string;
}

/**
 * #503: master env keys first (timing-safe, unrestricted), then DB keys from
 * skynet.api_keys. A DB key needs the `ws:read` (or `*`) permission AND a
 * non-empty ws_channels ACL (migration 109); anything else fails closed.
 * DB errors degrade to "invalid" — they never crash the socket handler and
 * never grant access.
 */
async function authenticateWsKey(token: string): Promise<WsAuthResult> {
  const master = authenticateClient(token);
  if (master.valid) {
    return { valid: true, userId: master.userId, allowedChannels: null };
  }
  try {
    // #975: verify against key_hash (hash-at-rest), not the plaintext `key`
    // column. `key_hash IS NULL AND key = $2` is a time-boxed fallback for
    // any row migration 226 did not backfill — see lib/auth.ts for the
    // removal condition (identical fallback, same reasoning).
    const tokenHash = hashApiKey(token);
    const result = await dbQuery(
      `SELECT permissions, ws_channels, node_id
       FROM skynet.api_keys
       WHERE is_active = true AND (key_hash = $1 OR (key_hash IS NULL AND key = $2))`,
      [tokenHash, token]
    );
    const row = result.rows[0] as
      | { permissions: string[] | null; ws_channels: string[] | null; node_id: string | null }
      | undefined;
    if (!row) return { valid: false, allowedChannels: null };
    const verdict = evaluateApiKeyRow(row);
    if (!verdict.ok) {
      return { valid: false, allowedChannels: null, reason: verdict.reason };
    }
    return {
      valid: true,
      userId: 'api-key-user',
      nodeId: row.node_id ?? undefined,
      allowedChannels: verdict.allowedChannels,
    };
  } catch (error) {
    jsonLog('error', 'ws_auth_db_error', {
      error: safeForLog(error instanceof Error ? error.message : String(error)),
    });
    return { valid: false, allowedChannels: null, reason: 'db_error' };
  }
}

/**
 * Apply a successful auth to the socket: mark authenticated, set the ACL
 * (null → all channels), narrow existing subscriptions to the ACL and grant
 * the allowed channels, then notify the client.
 */
function applyAuthSuccess(wss: WebSocketServer, ws: HardenedWebSocket, auth: WsAuthResult): void {
  ws.isAuthenticated = true;
  ws.userId = auth.userId;
  ws.nodeId = auth.nodeId;
  ws.allowedChannels = auth.allowedChannels ?? new Set<string>(WS_ALL_CHANNELS);
  authenticatedClients.add(ws);
  // Authed clients receive the channels their ACL allows (#486 granted all
  // private channels to master keys; #503 narrows DB keys to ws_channels).
  const authSubs = clientSubscriptions.get(ws) || new Set<string>();
  Array.from(authSubs).forEach((ch) => {
    if (!ws.allowedChannels.has(ch)) authSubs.delete(ch);
  });
  ws.allowedChannels.forEach((ch) => authSubs.add(ch));
  clientSubscriptions.set(ws, authSubs);
  wsSend(ws, JSON.stringify({
    type: 'auth_success',
    data: { userId: auth.userId, channels: Array.from(ws.allowedChannels) },
    timestamp: new Date().toISOString(),
  }), 'auth_success');
  // R9: channels were just granted — serve their cached frames immediately
  // instead of waiting for the next tick.
  if (!sendSnapshotToSocket(ws)) triggerSnapshotRefresh(wss);
}

function sendAuthFailure(ws: HardenedWebSocket, reason?: string): void {
  if (reason) {
    jsonLog('warn', 'ws_auth_rejected', { remoteIp: safeForLog(ws.remoteIp), reason });
  }
  wsSend(ws, JSON.stringify({
    type: 'error',
    data: { message: 'Invalid token' },
    timestamp: new Date().toISOString(),
  }), 'auth_failure');
  ws.close(1008, 'Invalid token');
}

// =============================================================================
// Message handler
// =============================================================================

async function handleClientMessage(wss: WebSocketServer, ws: HardenedWebSocket, message: string): Promise<void> {
  // Primitive 3: update idle timestamp on every incoming message
  ws.lastActivityAt = Date.now();

  try {
    const data = JSON.parse(message);

    switch (data.type) {
      case 'auth': {
        if (!data.token) {
          wsSend(ws, JSON.stringify({
            type: 'error',
            data: { message: 'Token required' },
            timestamp: new Date().toISOString(),
          }), 'auth_missing_token');
          return;
        }
        const auth = await authenticateWsKey(String(data.token));
        if (!auth.valid) {
          sendAuthFailure(ws, auth.reason);
          return;
        }
        applyAuthSuccess(wss, ws, auth);
        break;
      }

      case 'subscribe': {
        // #486/#503 — a socket may only subscribe within its allowed set:
        // anonymous → public stats channels; authed DB key → its ws_channels
        // ACL; master key → everything. 'all' expands to the allowed set.
        const requested = ((data.channels as string[] | undefined) || []).map(String);
        const { granted, denied } = partitionSubscribe(ws.allowedChannels, requested);
        const subs = clientSubscriptions.get(ws) || new Set<string>();
        granted.forEach((ch) => subs.add(ch));
        clientSubscriptions.set(ws, subs);
        // RT-SERVER-2: optional per-chain filter. Absent/invalid leaves the
        // current filter untouched; chainId:null or 'all' clears it; a valid
        // positive integer narrows this socket's nodes/blocks frames to that
        // chain. Persists in clientChainFilters until a later subscribe
        // changes it.
        const chainFilter = parseChainIdFilter(data.chainId);
        if (chainFilter === null) clientChainFilters.delete(ws);
        else if (chainFilter !== undefined) clientChainFilters.set(ws, chainFilter);
        if (denied.length > 0) {
          if (!ws.isAuthenticated && denied.some((ch) => PRIVATE_CHANNELS.has(ch))) {
            wsSend(ws, JSON.stringify({
              type: 'auth_required',
              data: { message: 'Authentication required for private channels' },
              timestamp: new Date().toISOString(),
            }), 'subscribe_auth_required');
          }
          wsSend(ws, JSON.stringify({
            type: 'error',
            data: { code: 'CHANNEL_DENIED', message: 'Channels not permitted for this credential', denied },
            timestamp: new Date().toISOString(),
          }), 'subscribe_denied');
        }
        wsSend(ws, JSON.stringify({
          type: 'ack',
          data: { subscribed: Array.from(subs), chainId: clientChainFilters.get(ws) ?? null },
          timestamp: new Date().toISOString(),
        }), 'subscribe_ack');
        // R9: immediate snapshot for the newly-subscribed channels — kills
        // the 0-10s "lone spinner" first paint; a cache miss triggers one
        // coalesced refresh rather than a per-subscribe query storm.
        if (!sendSnapshotToSocket(ws)) triggerSnapshotRefresh(wss);
        // Push current consensus state immediately so new subscribers don't
        // wait for the next on-chain change (blocks are ~2s, but a quiet
        // network or static window would otherwise send nothing).
        if (subs.has('consensus') || subs.has('all')) {
          getConsensusSnapshot()
            .then((snap) => {
              if (snap.blockNumber !== null && ws.readyState === WebSocket.OPEN) {
                wsSend(ws, JSON.stringify({
                  type: 'consensus',
                  data: snap,
                  timestamp: new Date().toISOString(),
                }), 'consensus_snapshot');
              }
            })
            .catch(() => { /* snapshot is best-effort */ });
        }
        break;
      }

      case 'unsubscribe': {
        const subs = clientSubscriptions.get(ws);
        (data.channels as string[] | undefined)?.forEach((ch) => subs?.delete(ch));
        break;
      }

      case 'action': {
        if (WS_AUTH_REQUIRED && !ws.isAuthenticated) {
          wsSend(ws, JSON.stringify({
            type: 'auth_required',
            data: { message: 'Authentication required for actions' },
            timestamp: new Date().toISOString(),
          }), 'action_auth_required');
          return;
        }
        jsonLog('info', 'ws_action_received', {
          action: safeForLog(data.action),
          userId: safeForLog(ws.userId),
        });
        wsSend(ws, JSON.stringify({
          type: 'ack',
          data: { action: data.action, status: 'queued' },
          timestamp: new Date().toISOString(),
        }), 'action_ack');
        break;
      }

      default:
        wsSend(ws, JSON.stringify({
          type: 'error',
          data: { message: 'Unknown message type' },
          timestamp: new Date().toISOString(),
        }), 'unknown_message_type');
    }
  } catch {
    wsSend(ws, JSON.stringify({
      type: 'error',
      data: { message: 'Invalid message format' },
      timestamp: new Date().toISOString(),
    }), 'invalid_message');
  }
}

// =============================================================================
// Heartbeat helpers
// =============================================================================

function scheduleNextPing(ws: HardenedWebSocket): void {
  // #967: an unsolicited pong — a plain browser socket never sends one, but
  // any non-browser `ws`-protocol client legitimately can, per RFC 6455 —
  // reaches here via the same `scheduleNextPing` call as a real ping
  // response. Without clearing the still-pending timer first, each extra
  // pong armed a second concurrent ping cycle without cancelling the first,
  // so a chatty/misbehaving socket's per-connection timer chains could
  // compound without bound over a long-lived connection. Clearing here makes
  // scheduleNextPing idempotent: at most one pending ping timer per socket.
  if (ws.pingTimer) clearTimeout(ws.pingTimer);
  ws.pingTimer = setTimeout(() => {
    if (ws.readyState !== WebSocket.OPEN) return;

    ws.ping();

    // Arm the pong deadline
    ws.pongDeadline = setTimeout(() => {
      jsonLog('warn', 'ws_pong_timeout', {
        remoteIp: safeForLog(ws.remoteIp),
        pongTimeoutMs: PONG_TIMEOUT_MS,
      });
      ws.terminate(); // close code 4001 is set in the terminate path via close event
    }, PONG_TIMEOUT_MS);
  }, PING_INTERVAL_MS);
}

function clearHeartbeat(ws: HardenedWebSocket): void {
  if (ws.pingTimer)    clearTimeout(ws.pingTimer);
  if (ws.pongDeadline) clearTimeout(ws.pongDeadline);
}

// =============================================================================
// Main
// =============================================================================

function main(): void {
  // #162: WS_AUTH_REQUIRED=false set in production is ignored (fail secure) —
  // surface that loudly so a bad deploy config doesn't silently stay "safe".
  if (wsAuthResolution.ignoredInProduction) {
    jsonLog('warn', 'ws_auth_disable_ignored_in_production', {
      message: 'WS_AUTH_REQUIRED=false was set but ignored because NODE_ENV=production. ' +
        'WebSocket authentication is forced ON in production regardless of this env var. Fix the environment config.',
    });
  } else if (!WS_AUTH_REQUIRED) {
    // #352: WS_AUTH_REQUIRED=false is an explicit local-development opt-out —
    // every socket is trusted with all channels. Surface it loudly at startup.
    jsonLog('warn', 'ws_auth_disabled_dev_only', {
      message: 'WS authentication disabled — every connection is fully trusted. Local development only.',
    });
  }

  // #501: expose this process's prom-client registry for Prometheus scrapes.
  startMetricsHttpServer({ port: WS_METRICS_PORT, service: 'skynet-ws', log: jsonLog });

  // #1090: ws defaults to 100 MiB and buffers the whole frame before auth/rate
  // checks. Oversized frames are closed with 1009. Client frames are small JSON.
  const wss = new WebSocketServer({
    port: WS_PORT,
    maxPayload: parseInt(process.env.WS_MAX_MSG_BYTES || '65536', 10),
    verifyClient: (
      { origin, req }: { origin: string; secure: boolean; req: import('http').IncomingMessage },
      callback: (res: boolean, code?: number, message?: string) => void
    ) => {
      let done = false;
      const finish = (allowed: boolean, code?: number, message?: string): void => {
        if (done) return;
        done = true;
        callback(allowed, code, message);
      };

      try {
        const decision = resolveWsOriginAllowed({
          originHeader: origin,
          hostHeader: req.headers.host,
          configuredOrigins: WS_ALLOWED_ORIGINS,
        });
        if (!decision.allowed) {
          jsonLog('warn', 'ws_origin_rejected', {
            remoteIp: safeForLog(remoteIpFromRequest(req)),
            origin: safeForLog(origin),
            host: safeForLog(req.headers.host),
            reason: decision.reason,
          });
          finish(false, 403, 'Forbidden');
          return;
        }
        finish(true);
      } catch (err) {
        jsonLog('warn', 'ws_origin_rejected', {
          remoteIp: safeForLog(remoteIpFromRequest(req)),
          origin: safeForLog(origin),
          host: safeForLog(req.headers.host),
          reason: 'internal_error',
          error: safeForLog(err instanceof Error ? err.message : String(err)),
        });
        finish(false, 403, 'Forbidden');
      }
    },
  });

  // --- Primitive 1: Heartbeat ---
  // Each connection manages its own ping/pong cycle (self-rescheduling timer)
  // so the server is not blocked by a single setInterval sweep.

  // --- Primitive 3: Idle sweep ---
  lifecycle.trackInterval(setInterval(() => {
    if (lifecycle.shuttingDown) return;
    const now = Date.now();
    wss.clients.forEach((socket) => {
      const ws = socket as HardenedWebSocket;
      if (ws.readyState !== WebSocket.OPEN) return;
      const idleMs = now - ws.lastActivityAt;
      if (idleMs > IDLE_TIMEOUT_MS) {
        jsonLog('info', 'ws_idle_close', {
          remoteIp: safeForLog(ws.remoteIp),
          idleSeconds: Math.round(idleMs / 1000),
        });
        ws.close(1000, 'Idle timeout');
      }
    });
  }, IDLE_SWEEP_MS));

  wss.on('connection', (socket, req) => {
    const ws = socket as HardenedWebSocket;

    // --- Primitive 2: Connection cap ---
    if (wss.clients.size > WS_MAX_CONNECTIONS) {
      jsonLog('warn', 'ws_conn_cap_exceeded', {
        maxConnections: WS_MAX_CONNECTIONS,
        current: wss.clients.size,
      });
      ws.close(1013, 'Server at capacity — retry later');
      return;
    }

    // #551: X-Real-IP / LAST XFF entry only — the first XFF entry is
    // client-controlled (spoofed IPs poison logs and rate accounting).
    const remoteIp = remoteIpFromRequest(req);

    // --- Primitive 2b: per-IP connection cap (#503) ---
    if (!connectionTracker.tryAcquire(remoteIp)) {
      jsonLog('warn', 'ws_ip_conn_cap_exceeded', {
        remoteIp: safeForLog(remoteIp),
        maxPerIp: WS_MAX_CONN_PER_IP,
      });
      ws.close(1008, 'Too many connections from your IP');
      return;
    }

    ws.remoteIp        = remoteIp;
    ws.isAuthenticated = false;
    ws.connectedAt     = Date.now();
    ws.lastActivityAt  = Date.now();
    // #503: anonymous sockets are confined to the public stats channels until
    // applyAuthSuccess replaces this with the credential's ACL.
    // #352: with WS_AUTH_REQUIRED=false (explicit local-dev opt-out) every
    // socket is trusted — full channel set, unmasked frames, no credential.
    ws.isAuthenticated = !WS_AUTH_REQUIRED;
    ws.allowedChannels = WS_AUTH_REQUIRED
      ? new Set<string>(PUBLIC_CHANNELS)
      : new Set<string>(WS_ALL_CHANNELS);

    // Default subscriptions: public stats channels only (#486). Private ops
    // channels are granted on successful auth — or immediately when auth is
    // disabled for local development (#352).
    clientSubscriptions.set(
      ws,
      new Set(WS_AUTH_REQUIRED ? PUBLIC_CHANNELS : WS_ALL_CHANNELS)
    );

    // Primitive 5: structured open log
    jsonLog('info', 'ws_connected', {
      remoteIp: safeForLog(remoteIp),
      activeConnections: wss.clients.size,
    });
    setWsConnections(wss.clients.size); // #501

    // #503: external consumers authenticate with a DB API key via the
    // ?api_key= query param (browsers/scripts that cannot set headers).
    // Failure closes the socket; success narrows it to the key's ACL.
    // Skipped when auth is disabled (#352) — the socket is already trusted,
    // so a bogus dev param must not kill the connection with a 1008.
    const apiKeyParam = new URL(req.url || '/', 'http://localhost').searchParams.get('api_key');
    if (apiKeyParam && WS_AUTH_REQUIRED) {
      authenticateWsKey(apiKeyParam)
        .then((auth) => {
          if (ws.readyState !== WebSocket.OPEN) return;
          if (!auth.valid) {
            sendAuthFailure(ws, auth.reason);
            return;
          }
          applyAuthSuccess(wss, ws, auth);
        })
        .catch((err) =>
          jsonLog('error', 'ws_api_key_auth_error', {
            stack: safeForLog(err instanceof Error ? err.stack : String(err)),
          })
        );
    } else if (WS_AUTH_REQUIRED) {
      wsSend(ws, JSON.stringify({
        type: 'auth_required',
        data: { message: 'Please authenticate with { type: "auth", token: "your-token" }' },
        timestamp: new Date().toISOString(),
      }), 'auth_required_prompt');
    }

    // Primitive 1: arm heartbeat for this client
    scheduleNextPing(ws);

    ws.on('pong', () => {
      // Pong received — cancel the kill deadline, reschedule next ping
      if (ws.pongDeadline) {
        clearTimeout(ws.pongDeadline);
        ws.pongDeadline = undefined;
      }
      ws.lastActivityAt = Date.now(); // pong also counts as activity
      scheduleNextPing(ws);
    });

    ws.on('message', (message) => {
      // #503: per-IP inbound message rate limit — drop the frame with a
      // structured error instead of letting a flood reach the handlers.
      const rate = checkWsMessageRate(ws.remoteIp);
      if (rate.limited) {
        jsonLog('warn', 'ws_message_rate_limited', {
          remoteIp: safeForLog(ws.remoteIp),
          retryAfter: rate.retryAfter,
        });
        wsSend(ws, JSON.stringify({
          type: 'error',
          data: {
            code: 'RATE_LIMITED',
            message: 'Message rate limit exceeded',
            retryAfter: rate.retryAfter,
          },
          timestamp: new Date().toISOString(),
        }), 'rate_limited');
        return;
      }
      handleClientMessage(wss, ws, message.toString()).catch((err) =>
        jsonLog('error', 'ws_message_handler_error', {
          remoteIp: safeForLog(ws.remoteIp),
          stack: safeForLog(err instanceof Error ? err.stack : String(err)),
        })
      );
    });

    const cleanupState = {
      clearHeartbeat,
      clientSubscriptions,
      clientChainFilters,
      authenticatedClients,
      connectionTracker,
      setConnections: setWsConnections,
    };

    ws.on('close', (code, reason) => {
      const durationSeconds = Math.round((Date.now() - (ws.connectedAt || Date.now())) / 1000);
      cleanupWsSocket(ws, cleanupState, wss.clients.size);
      // Primitive 5: structured close log
      jsonLog('info', 'ws_disconnected', {
        remoteIp: safeForLog(ws.remoteIp),
        code,
        reason: safeForLog(reason?.toString()),
        duration_seconds: durationSeconds,
        activeConnections: wss.clients.size,
      });
    });

    ws.on('error', (error) => {
      jsonLog('error', 'ws_client_error', {
        remoteIp: safeForLog(ws.remoteIp),
        stack: safeForLog(error instanceof Error ? error.stack : String(error)),
      });
      cleanupWsSocket(ws, cleanupState, wss.clients.size);
    });

    // R9: default subs (nodes/blocks) are already set — serve the cached
    // snapshot immediately. This REPLACES the old `!WS_AUTH_REQUIRED →
    // broadcastUpdates(wss)` per-connection block, which ran 7 DB queries and
    // re-broadcast to EVERY client on each new connection (a connect-storm
    // query/egress amplifier).
    if (!sendSnapshotToSocket(ws)) triggerSnapshotRefresh(wss);
  });

  // Periodic broadcasts every 2 seconds for real-time /stats feel.
  // #449: skip a tick while the previous broadcast is still running — the
  // fan-out issues 7 DB queries and a hung DB must not pile them up.
  let broadcastTickInFlight = false;
  lifecycle.trackInterval(setInterval(() => {
    if (lifecycle.shuttingDown || broadcastTickInFlight) return;
    broadcastTickInFlight = true;
    broadcastUpdates(wss)
      .catch((err) => {
        if (lifecycle.shuttingDown) return;
        jsonLog('error', 'ws_broadcast_error', {
          stack: safeForLog(err instanceof Error ? err.stack : String(err)),
        });
      })
      .finally(() => { broadcastTickInFlight = false; });
  }, 2000));

  // #690: who watches the watcher — sample the aggregate WS queue depth
  // (Σ bufferedAmount across all sockets) on every tick for the in-process
  // Prometheus gauge, and publish a throttled upsert to skynet.self_metrics
  // so the Next.js process (/api/v1/health, /api/v1/self-monitoring) can
  // report WS queue depth and ws-server liveness. The upsert tolerates
  // migration 143 not being applied yet (logs once, then keeps trying in
  // case the migration lands later).
  let selfMetricsPublishedAt = 0;
  let selfMetricsMissingWarned = false;
  const SELF_METRICS_PUBLISH_INTERVAL_MS = 15_000;
  const publishWsSelfMetrics = async (queueDepthBytes: number, clients: number) => {
    if (lifecycle.shuttingDown) return;
    const now = Date.now();
    if (now - selfMetricsPublishedAt < SELF_METRICS_PUBLISH_INTERVAL_MS) return;
    selfMetricsPublishedAt = now;
    try {
      if (lifecycle.shuttingDown) return;
      await dbQuery(
        `INSERT INTO skynet.self_metrics (metric, value, detail, updated_at)
         VALUES ($1, $2, '{}'::jsonb, NOW()), ($3, $4, '{}'::jsonb, NOW())
         ON CONFLICT (metric) DO UPDATE SET
           value = EXCLUDED.value,
           updated_at = NOW()`,
        ['ws.queue_depth_bytes', queueDepthBytes, 'ws.clients', clients]
      );
      selfMetricsMissingWarned = false;
    } catch (err) {
      if (!selfMetricsMissingWarned && !lifecycle.shuttingDown) {
        selfMetricsMissingWarned = true;
        jsonLog('warn', 'ws_self_metrics_unavailable', {
          error: safeForLog(err instanceof Error ? err.message : String(err)),
        });
      }
    }
  };
  lifecycle.trackInterval(setInterval(() => {
    if (lifecycle.shuttingDown) return;
    let queueDepthBytes = 0;
    wss.clients.forEach((socket) => {
      queueDepthBytes += (socket as HardenedWebSocket).bufferedAmount || 0;
    });
    setWsQueueDepth(queueDepthBytes); // in-process Prometheus gauge (#690)
    publishWsSelfMetrics(queueDepthBytes, wss.clients.size).catch(() => {});
  }, 2000));

  // Realtime stats push (RT-SERVER-1): the ethstats ingest fires
  //   - pg_notify('stats_block', chainId)    for every genuinely new block
  //   - pg_notify('stats_node_update', name) for node-level stats/pending/
  //     latency updates (throttled to 1 notify per node per 5s at ingest)
  // Rebroadcast the affected channel immediately instead of waiting for the
  // 10s tick, like classic ethstats. Region markers are consumed by
  // __tests__/lib/stats-node-notify.test.ts — keep them intact.
  // REGION:stats-notify-schedulers:start
  let statsNotifyTimer: NodeJS.Timeout | null = null;
  const scheduleStatsRebroadcast = () => {
    if (lifecycle.shuttingDown || statsNotifyTimer) return;
    statsNotifyTimer = lifecycle.trackTimeout(setTimeout(() => {
      lifecycle.untrackTimeout(statsNotifyTimer);
      statsNotifyTimer = null;
      if (lifecycle.shuttingDown) return;
      // R9: no consumers — skip the 3 view queries (block notifies keep
      // arriving ~every 2s regardless of whether anyone is watching).
      if (wss.clients.size === 0) return;
      (async () => {
        if (lifecycle.shuttingDown) return;
        const [statsNodes, statsNetwork, statsCharts] = await Promise.all([
          getStatsNodes(),
          getStatsNetwork(),
          getStatsCharts(),
        ]);
        if (lifecycle.shuttingDown) return;
        // #522: only push `blocks` here. The full fleet `nodes` payload
        // (~44 KB vs ~6 KB) already goes out on the 2s tick above; resending
        // it per block cost ~25 KB/s per client (~72% of WS egress) for
        // freshness the table does not need.
        // RT-SERVER-2(b): topMiners reuses the <30s cached value instead of
        // being recomputed on every block.
        broadcastToChannel(wss, 'blocks', buildBlocksDataReusingTopMiners(statsCharts, statsNodes, statsNetwork));
      })().catch((err) => {
        if (lifecycle.shuttingDown) return;
        jsonLog('error', 'ws_stats_notify_error', {
          stack: safeForLog(err instanceof Error ? err.stack : String(err)),
        });
      });
    }, 1));
  };

  // RT-SERVER-1: node updates arrive far more often than blocks, so this uses
  // a true trailing debounce (each notify re-arms the 2s timer) with a
  // max-wait cap — without the cap a continuous notify stream (a large fleet
  // inside its 5s-per-node ingest throttle) would starve the push forever.
  // Only the `nodes` channel is rebroadcast: stats/pending/latency writes do
  // not change blocks/charts data.
  const NODES_NOTIFY_DEBOUNCE_MS = 500;
  const NODES_NOTIFY_MAX_WAIT_MS = 2000;
  let nodesNotifyTimer: NodeJS.Timeout | null = null;
  let nodesNotifyArmedAt = 0;
  const fireNodesRebroadcast = () => {
    lifecycle.untrackTimeout(nodesNotifyTimer);
    nodesNotifyTimer = null;
    if (lifecycle.shuttingDown) return;
    // Same no-consumer guard as the block path: node notifies keep arriving
    // regardless of whether anyone is watching.
    if (wss.clients.size === 0) return;
    (async () => {
      if (lifecycle.shuttingDown) return;
      const [statsNodes, statsNetwork, managedNodeKeys] = await Promise.all([
        getStatsNodes(),
        getStatsNetwork(),
        getManagedNodeKeysCached(),
      ]);
      if (lifecycle.shuttingDown) return;
      broadcastToChannel(
        wss,
        'nodes',
        buildNodesMessageData(statsNodes, statsNetwork, false, managedNodeKeys),
        buildNodesMessageData(statsNodes, statsNetwork, true, managedNodeKeys) // R9 anon variant: masked IPs
      );
    })().catch((err) => {
      if (lifecycle.shuttingDown) return;
      jsonLog('error', 'ws_node_notify_error', {
        stack: safeForLog(err instanceof Error ? err.stack : String(err)),
      });
    });
  };
  const scheduleNodesRebroadcast = () => {
    if (lifecycle.shuttingDown) return;
    const now = Date.now();
    if (nodesNotifyTimer) {
      // Max wait reached — let the pending fire cover this notify.
      if (now - nodesNotifyArmedAt >= NODES_NOTIFY_MAX_WAIT_MS) return;
      nodesNotifyTimer = lifecycle.clearTrackedTimeout(nodesNotifyTimer);
    } else {
      nodesNotifyArmedAt = now;
    }
    nodesNotifyTimer = lifecycle.trackTimeout(setTimeout(fireNodesRebroadcast, NODES_NOTIFY_DEBOUNCE_MS));
  };
  // REGION:stats-notify-schedulers:end

  let listenClient: Client | null = null;
  const startStatsListener = () => {
    if (lifecycle.shuttingDown) return;
    // One dedicated LISTEN connection for BOTH stats channels — extended from
    // the original stats_block-only listener, not duplicated.
    const client = new Client({ connectionString: DB_URL });
    listenClient = client;
    let restarting = false;
    const restart = (why: string) => {
      if (lifecycle.shuttingDown) return;
      if (restarting) return;
      restarting = true;
      jsonLog('warn', 'ws_stats_listener_restart', { reason: why });
      try { client.end().catch(() => undefined); } catch { /* already closed */ }
      if (listenClient === client) listenClient = null;
      const restartTimer = setTimeout(() => {
        lifecycle.untrackTimeout(restartTimer);
        if (lifecycle.shuttingDown) return;
        startStatsListener();
      }, 5000);
      lifecycle.trackTimeout(restartTimer);
    };
    client.on('notification', (msg) => {
      if (lifecycle.shuttingDown) return;
      if (msg.channel === 'stats_node_update') scheduleNodesRebroadcast();
      else if (msg.channel === 'stats_block_live') {
        // Memory-only chain block: feed the in-memory ring, then rebroadcast.
        if (msg.payload) recordLiveBlock(msg.payload);
        scheduleStatsRebroadcast();
      } else scheduleStatsRebroadcast();
    });
    client.on('error', (err) =>
      restart(safeForLog(err instanceof Error ? err.message : String(err)))
    );
    client.on('end', () => restart('connection ended'));
    client
      .connect()
      .then(() => { if (lifecycle.shuttingDown) return; return client.query('LISTEN stats_block'); })
      .then(() => { if (lifecycle.shuttingDown) return; return client.query('LISTEN stats_block_live'); })
      .then(() => { if (lifecycle.shuttingDown) return; return client.query('LISTEN stats_node_update'); })
      .then(() => { if (!lifecycle.shuttingDown) jsonLog('info', 'ws_stats_listener_started', {}); })
      .catch((err) =>
        restart(safeForLog(err instanceof Error ? err.message : String(err)))
      );
  };
  startStatsListener();

  // Consensus war-room channel every 2 seconds (matches XDC block time)
  lifecycle.trackInterval(setInterval(() => {
    if (lifecycle.shuttingDown) return;
    broadcastConsensusIfChanged(wss).catch((err) => {
      if (lifecycle.shuttingDown) return;
      jsonLog('error', 'ws_consensus_broadcast_error', {
        stack: safeForLog(err instanceof Error ? err.stack : String(err)),
      });
    });
  }, 2000));

  jsonLog('info', 'ws_server_started', {
    port: WS_PORT,
    maxConnections: WS_MAX_CONNECTIONS,
    maxConnectionsPerIp: WS_MAX_CONN_PER_IP,
    pingIntervalMs: PING_INTERVAL_MS,
    pongTimeoutMs: PONG_TIMEOUT_MS,
    idleSweepMs: IDLE_SWEEP_MS,
    idleTimeoutMs: IDLE_TIMEOUT_MS,
    backpressureWarnBytes: BACKPRESSURE_WARN,
    backpressureKillBytes: BACKPRESSURE_KILL,
    authRequired: WS_AUTH_REQUIRED,
    db: DB_URL.replace(/:[^:@]+@/, ':***@'),
  });

  // Graceful shutdown
  let shutdownPromise: Promise<void> | null = null;
  const shutdown = (signal: string): Promise<void> => {
    if (shutdownPromise) return shutdownPromise;
    if (!lifecycle.beginShutdown()) return shutdownPromise ?? Promise.resolve();

    shutdownPromise = (async () => {
      jsonLog('info', 'ws_shutdown_started', { signal, timeoutMs: WS_SHUTDOWN_TIMEOUT_MS });

      // 1. Stop timers / prevent new periodic work.
      lifecycle.clearAllTimers();
      statsNotifyTimer = null;
      nodesNotifyTimer = null;

      // 2. Stop per-socket heartbeat timers before any awaited shutdown step.
      for (const socket of Array.from(wss.clients)) {
        try { clearHeartbeat(socket as HardenedWebSocket); } catch { /* ignore */ }
      }

      // 3. Stop PG listener and prevent reconnection.
      const clientToClose = listenClient;
      listenClient = null;
      if (clientToClose) {
        try { clientToClose.removeAllListeners(); } catch { /* ignore */ }
        try { await clientToClose.end(); } catch (err) {
          jsonLog('warn', 'ws_shutdown_listener_close_error', {
            error: safeForLog(err instanceof Error ? err.message : String(err)),
          });
        }
      }

      // 4. Stop accepting new WS connections.
      const wssClosed = new Promise<void>((resolve) => {
        try {
          wss.close(() => resolve());
        } catch {
          resolve();
        }
      });

      // 5. Close connected clients (best effort).
      for (const socket of Array.from(wss.clients)) {
        const ws = socket as HardenedWebSocket;
        try {
          ws.close(1001, 'Server shutting down');
        } catch {
          try { ws.terminate(); } catch { /* ignore */ }
        }
      }

      // 6. Wait for WS server close.
      await wssClosed;

      // 7. Close DB pool.
      try {
        await pool.end();
      } catch (err) {
        jsonLog('warn', 'ws_shutdown_pool_close_error', {
          error: safeForLog(err instanceof Error ? err.message : String(err)),
        });
      }

      jsonLog('info', 'ws_shutdown_complete', { signal });
    })();

    void runWithTimeout(shutdownPromise, WS_SHUTDOWN_TIMEOUT_MS, () => {
      jsonLog('error', 'ws_shutdown_timeout', { signal, timeoutMs: WS_SHUTDOWN_TIMEOUT_MS });
    }).then((result) => {
      process.exit(result.status === 'timeout' ? 1 : 0);
    }).catch((err) => {
      jsonLog('error', 'ws_shutdown_error', {
        signal,
        stack: safeForLog(err instanceof Error ? err.stack : String(err)),
      });
      process.exit(1);
    });

    return shutdownPromise;
  };

  process.on('SIGTERM', () => { void shutdown('SIGTERM'); });
  process.on('SIGINT',  () => { void shutdown('SIGINT'); });
}

main();
