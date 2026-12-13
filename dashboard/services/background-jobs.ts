/**
 * Background Jobs Service
 *
 * Manages all background job scheduling for the XDCNetOwn platform.
 *
 * Issue: #684 - Alert Trigger Engine Not Connected
 * Issue: #498 - Single canonical alert engine (lib/alert-engine.ts)
 * Issue: #33  - Cross-Client Block Hash Divergence (60-second job)
 * Issue: #474 - Multi-Client Head Divergence Detector (60-second job)
 * Issue: #34  - 'Invalid Ancestor' Sync Error Detection
 * Issue: #491 - Synthetic RPC Probe Runner (60-second job)
 * Issue: #505 - Contract/Event Watch Poller (60-second job)
 * Issue: #745 - Privileged-Operation Watch Poller (60-second job)
 * Issue: #375 - Background job failure monitoring (lib/job-monitor.ts)
 * Issue: #728 - Snapshot freshness watchdog (30-minute job)
 * Issue: #725 - SSL certificate & domain expiry monitors (lib/expiry-monitor.ts)
 * Issue: #761 - Ecosystem frontend integrity monitoring (lib/frontend-integrity.ts)
 * Issue: #703 - Explorer/indexer freshness watchdog (5-minute job)
 * Issue: #753 - Oracle/price-feed deviation monitor (5-minute job)
 * Issue: #727 - Durable webhook delivery retry queue (30-second sweep)
 * Issue: #740 - Scheduled operator reports (hourly sweep, monthly per-operator PDF/email)
 * Issue: #697 - Data replication sinks (60-second relay) + daily bulk historical exports (hourly sweep)
 * Issue: #671 - Chain usage rollups: daily/weekly/monthly active/new addresses (5-minute job)
 * Issue: #681 - Metric retention lifecycle (hourly rollup + S3 cold-tier export sweep)
 * Issue: #669 - OFAC/sanctions screening of validator and peer addresses (6-hour scan)
 * Issue: #499 - Blast broadcast delivery retry (60-second sweep, per-node fan-out backoff)
 * Issue: #811 - Masternode snapshot collector (5-minute poll of the validator contract;
 *               skynet.masternode_snapshots had zero writer anywhere in the repo)
 * Issue: #814 - Peer mesh sync (5-minute sync of fleet-to-fleet peer edges from
 *               skynet.peer_snapshots into skynet.peers; recordPeerObservation() had
 *               zero callers anywhere in the repo)
 * Issue: #426 - Disk-Full ETA Forecaster (ADR-004; 15-minute job), extending the
 *               #478 stall-predictor pattern to disk exhaustion — a linear
 *               projection, not the trained model #426 originally asked for
 *               (see the ADR for why: raw retention here is ~40h, not 90 days)
 */

import { startAlertEngine, stopAlertEngine, fireContractEventAlert } from '@/lib/alert-engine';
import { startEscalationEngine, stopEscalationEngine } from '@/lib/alert-escalation';
import { query } from '@/lib/db';
import { logger } from '@/lib/logger';
import { startNodeDiscovery, stopNodeDiscovery } from './node-discovery';
import { startHealthChecker, stopHealthChecker } from './health-checker';
import { randomUUID } from 'crypto';
import {
  assessStallRisk,
  blockAdvanceRatePerMin,
  median,
  type MetricSample,
  type StallRiskAssessment,
} from '@/lib/stall-predictor';
import { assessDiskFullEta, type DiskMetricSample } from '@/lib/disk-full-eta';
import { backfillRecentEpochs } from '@/lib/sealing-accountability';
import { startRpcProbeRunner, stopRpcProbeRunner } from './rpc-probe-runner';
import { startChaindataCollector, stopChaindataCollector } from './chaindata-collector';
import { startContractWatchPoller, stopContractWatchPoller } from '@/lib/contract-watches';
import { startChainIndexer, stopChainIndexer } from '@/lib/chain-indexer';
import { recordReorg } from '@/lib/reorg-events';
import { startChainUsageRollups, stopChainUsageRollups } from '@/lib/chain-usage-rollups';
import { startExchangeFlowsPoller, stopExchangeFlowsPoller } from '@/lib/exchange-flows';
import { startBridgeInvariantPoller, stopBridgeInvariantPoller } from '@/lib/bridge-invariants';
import { startPrivilegedOpsPoller, stopPrivilegedOpsPoller } from '@/lib/privileged-ops';
import { startTreasuryWatchPoller, stopTreasuryWatchPoller } from '@/lib/treasury-watch';
import { startMultisigWatchPoller, stopMultisigWatchPoller } from '@/lib/multisig-liveness';
import { startSnapshotWatchdog, stopSnapshotWatchdog } from '@/lib/snapshot-watchdog';
import { startExplorerWatchdog, stopExplorerWatchdog } from '@/lib/explorer-watchdog';
import { startOracleDeviationMonitor, stopOracleDeviationMonitor } from '@/lib/oracle-deviation';
import { startClientCveMonitor, stopClientCveMonitor } from '@/lib/client-cve-monitor';
import { checkExpiryMonitors } from '@/lib/expiry-monitor';
import { checkFrontendIntegrityMonitors } from '@/lib/frontend-integrity';
import { purgeExpiredStatusSubscribers } from '@/lib/status-subscribers';
import { runScheduledOperatorReports } from '@/lib/operator-reports';
import { runReplicationRelay } from '@/lib/replication-sinks';
import { runDueSnapshots } from '@/lib/historical-exports';
import { runMetricRetentionLifecycle, retentionConfigFromEnv } from '@/lib/metric-retention';
import { startSanctionsScreeningMonitor, stopSanctionsScreeningMonitor } from '@/lib/sanctions-screening';
import { retryDueFailedDeliveries } from '@/lib/blast';
import { startMasternodeSnapshotCollector, stopMasternodeSnapshotCollector } from '@/lib/masternode-snapshot-collector';
import { startPeerMeshSync, stopPeerMeshSync } from './peer-mesh';
import { startWebhookDeliveryWorker, stopWebhookDeliveryWorker } from '@/lib/webhook-queue';
import { recordStallPrediction as recordStallPredictionMetric, recordDiskFullPrediction as recordDiskFullPredictionMetric } from '@/lib/metrics';
import {
  getJobState,
  markJobStarted,
  markJobStopped,
  scheduleJob,
  stopAllManagedJobs,
} from '@/lib/job-monitor';
import { latestBlockHashPerActiveNode, activeNodesReportingAtHeight, stallRiskFleetHistory, stallOutcomeCheck, diskPercentFleetHistory } from '@/lib/db/queries/node-metrics-internal';
import { recordSelfMetric, SELF_METRIC } from '@/lib/self-monitor';

interface JobConfig {
  name: string;
  enabled: boolean;
  intervalMs: number;
  startFunction: () => void;
  /** Optional per-module cleanup, called by stopBackgroundJobs() (#375). */
  stopFunction?: () => void;
}

// ─────────────────────────────────────────────────────────────
// Issue #33: Cross-Client Block Hash Divergence Detector
// Runs every 60 s. Queries all online nodes at the same block
// height; if any two report different hashes, creates an alert
// and persists the event in skynet.block_divergence_events.
// ─────────────────────────────────────────────────────────────

async function checkBlockHashDivergence(): Promise<void> {
  try {
    // #208 — block_hash lives on skynet.node_metrics, not skynet.nodes.
    // Join to pull the latest metrics row per active node and use those values.
    // #1092 — LATERAL ... LIMIT 1 with a time bound instead of a 90-day DISTINCT ON scan.
    const nodesResult = await latestBlockHashPerActiveNode(query);

    if (nodesResult.rows.length < 2) return; // Nothing to compare

    // Group nodes by block_height
    const byHeight = new Map<number, typeof nodesResult.rows>();
    for (const row of nodesResult.rows) {
      const h = Number(row.block_height);
      if (!byHeight.has(h)) byHeight.set(h, []);
      byHeight.get(h)!.push(row);
    }

    for (const [height, nodes] of byHeight.entries()) {
      if (nodes.length < 2) continue;

      // Check if any hashes differ at this height
      const hashSet = new Set(nodes.map((n: any) => n.block_hash?.toLowerCase()));
      if (hashSet.size <= 1) continue; // All agree

      logger.warn('[Divergence] Block hash divergence detected', {
        blockHeight: height,
        nodeCount: nodes.length,
        distinctHashes: hashSet.size,
      });

      // Persist divergence event (#1093: the table has no unique key, so dedupe
      // with WHERE NOT EXISTS on the open pair+height, like checkClientHeadDivergence)
      for (let i = 0; i < nodes.length; i++) {
        for (let j = i + 1; j < nodes.length; j++) {
          const a = nodes[i];
          const b = nodes[j];
          if (a.block_hash?.toLowerCase() === b.block_hash?.toLowerCase()) continue;

          try {
            await query(
              `INSERT INTO skynet.block_divergence_events
                 (block_height, node_a_id, node_a_hash, node_b_id, node_b_hash, detected_at)
               SELECT $1, $2, $3, $4, $5, NOW()
               WHERE NOT EXISTS (
                 SELECT 1 FROM skynet.block_divergence_events
                 WHERE block_height = $1
                   AND node_a_id = $2
                   AND node_b_id = $4
                   AND resolved_at IS NULL
               )`,
              [height, a.node_id, a.block_hash, b.node_id, b.block_hash]
            );
          } catch (insertErr: any) {
            // Table may not exist yet — log and continue
            if (!insertErr.message?.includes('does not exist')) {
              logger.error('[Divergence] Failed to insert divergence event', {
              message: insertErr?.message ?? String(insertErr),
              code: insertErr?.code,
            });
            }
          }

          // Create an alert for the divergence (deduplicated by fingerprint)
          const fingerprint = `divergence-${height}-${a.node_id}-${b.node_id}`;
          try {
            await query(
              `INSERT INTO skynet.alerts
                 (node_id, severity, title, message, status, fingerprint, triggered_at)
               VALUES ($1, 'critical', $2, $3, 'active', $4, NOW())
               ON CONFLICT DO NOTHING`,
              [
                a.node_id,
                `Block Hash Divergence at #${height}`,
                `Cross-client hash mismatch at block ${height}: ` +
                  `${a.node_name} (${a.client_type}) has ${a.block_hash?.slice(0, 10)}… ` +
                  `vs ${b.node_name} (${b.client_type}) has ${b.block_hash?.slice(0, 10)}…`,
                fingerprint,
              ]
            );
          } catch (alertErr: any) {
            logger.error('[Divergence] Failed to create alert', {
              message: alertErr?.message ?? String(alertErr),
              code: alertErr?.code,
            });
          }
        }
      }
    }
  } catch (err: any) {
    // #208 — serialize the error properly; the prior `{ err }` form rendered as `{}`.
    logger.error('[Divergence] checkBlockHashDivergence error', {
      message: err?.message ?? String(err),
      code: err?.code,
    });
    throw err; // #375 — let the job monitor record the failure
  }
}

// ─────────────────────────────────────────────────────────────────────────────
// Issue #67: Cross-Client Consensus Divergence Resolution
// When divergence is detected, identify the minority (wrong) node(s) by
// comparing against the majority hash and create a resolution incident.
// ─────────────────────────────────────────────────────────────────────────────

async function resolveDivergence(): Promise<void> {
  try {
    // Look for unresolved divergence events
    const events = await query(`
      SELECT DISTINCT block_height
        FROM skynet.block_divergence_events
       WHERE resolved_at IS NULL
         AND detected_at > NOW() - INTERVAL '10 minutes'
    `).catch(() => ({ rows: [] as any[] }));

    for (const event of events.rows) {
      const height = Number(event.block_height);

      // Get all nodes reporting at this height.
      // Bug #227-1: block_hash lives on skynet.node_metrics, not skynet.nodes.
      // Mirror the pattern from checkBlockHashDivergence: JOIN node_metrics and
      // pick the latest row per node by collected_at DESC.
      const nodesAtHeight = await activeNodesReportingAtHeight(query, height);

      if (nodesAtHeight.rows.length < 2) continue;

      // Count votes per hash (majority wins)
      const hashVotes = new Map<string, { count: number; nodes: any[] }>();
      for (const node of nodesAtHeight.rows) {
        const h = String(node.block_hash).toLowerCase();
        if (!hashVotes.has(h)) hashVotes.set(h, { count: 0, nodes: [] });
        const entry = hashVotes.get(h)!;
        entry.count++;
        entry.nodes.push(node);
      }

      // Majority hash = the one with the most votes
      let majorityHash = '';
      let majorityCount = 0;
      for (const [hash, data] of hashVotes.entries()) {
        if (data.count > majorityCount) {
          majorityCount = data.count;
          majorityHash = hash;
        }
      }

      // Nodes NOT on the majority hash are the minority (likely wrong)
      const minorityNodes: any[] = [];
      for (const [hash, data] of hashVotes.entries()) {
        if (hash !== majorityHash) {
          minorityNodes.push(...data.nodes);
        }
      }

      if (minorityNodes.length === 0) continue;

      const rootCause =
        minorityNodes.length === 1
          ? `Node "${minorityNodes[0].node_name}" (${minorityNodes[0].client_type}) is on minority fork at block ${height}. ` +
            `All other nodes (${majorityCount}) agree on hash ${majorityHash.slice(0, 10)}….`
          : `${minorityNodes.length} nodes are on minority fork at block ${height}: ` +
            `${minorityNodes.map((n: any) => n.node_name).join(', ')}. ` +
            `Majority (${majorityCount} nodes) agree on hash ${majorityHash.slice(0, 10)}….`;

      logger.warn('[Divergence] Resolution identified minority nodes', {
        blockHeight: height,
        minority: minorityNodes.map((n: any) => n.node_name),
        majorityHash: majorityHash.slice(0, 12),
      });

      // #1144: the majority side won — log it as a reorg event (never throws).
      // chain_id 0 = fleet-wide: the divergence tables carry no chain id.
      // Dedup: the events are resolved below, so this runs once per height.
      await recordReorg({
        chainId: 0,
        depth: 1,
        forkBlock: height,
        oldHeadHash: String(minorityNodes[0].block_hash).toLowerCase(),
        newHeadHash: majorityHash,
        droppedHashes: [...new Set(minorityNodes.map((n: any) => String(n.block_hash).toLowerCase()))],
        nodeIds: minorityNodes.map((n: any) => String(n.node_id)),
        source: 'divergence',
      });

      // Create an incident for the divergence resolution
      const incidentFingerprint = `divergence-resolution-${height}`;
      try {
        await query(
          `INSERT INTO skynet.incidents
             (title, description, severity, status, fingerprint, created_at)
           VALUES ($1, $2, 'critical', 'active', $3, NOW())
           ON CONFLICT (fingerprint) DO NOTHING`,
          [
            `Consensus Divergence at Block #${height}`,
            rootCause,
            incidentFingerprint,
          ]
        );
      } catch (incErr: any) {
        // incidents table may not exist — try alerts instead
        if (incErr.message?.includes('does not exist')) {
          await query(
            `INSERT INTO skynet.alerts
               (node_id, severity, title, message, status, fingerprint, triggered_at)
             VALUES ($1, 'critical', $2, $3, 'active', $4, NOW())
             ON CONFLICT (fingerprint) DO NOTHING`,
            [
              minorityNodes[0].node_id,
              `Consensus Divergence Resolved at Block #${height}`,
              rootCause,
              incidentFingerprint,
            ]
          ).catch(() => {});
        } else {
          logger.error('[Divergence] Failed to create resolution incident', {
            message: incErr?.message ?? String(incErr),
            code: incErr?.code,
          });
        }
      }

      // Mark the divergence events as resolved
      await query(
        `UPDATE skynet.block_divergence_events
            SET resolved_at = NOW()
          WHERE block_height = $1
            AND resolved_at IS NULL`,
        [height]
      ).catch(() => {});
    }
  } catch (err: any) {
    logger.error('[Divergence] resolveDivergence error', {
      message: err?.message ?? String(err),
      code: err?.code,
    });
    throw err; // #375 — let the job monitor record the failure
  }
}

function startDivergenceResolver(): void {
  logger.info('[Divergence] Starting divergence resolution engine (90s)');
  // delay first run so detector goes first
  scheduleJob('DivergenceResolver', resolveDivergence, {
    intervalMs: 90_000,
    initialDelayMs: 30_000,
  });
}

function startDivergenceDetector(): void {
  logger.info('[Divergence] Starting cross-client block hash divergence detector (60s)');
  scheduleJob('BlockHashDivergenceDetector', checkBlockHashDivergence, {
    intervalMs: 60_000,
    runImmediately: true,
  });
}

// ─────────────────────────────────────────────────────────────
// Issue #474: Multi-Client Head Divergence Detector
// Runs every 60 s. Reads the per-node per-client heads reported via the
// heartbeat clients[] payload (skynet.node_client_heads, migration 155) and
// compares head hashes across all (node, client) observers at the same
// block height — including multiple clients on the SAME node. Mismatches
// are persisted to skynet.block_divergence_events and alerted on.
// Degrades silently when migration 155 has not been applied yet.
// ─────────────────────────────────────────────────────────────

async function checkClientHeadDivergence(): Promise<void> {
  let headsResult: { rows: any[] };
  try {
    headsResult = await query(`
      SELECT h.node_id, h.client_type, h.block_height, h.block_hash,
             n.name AS node_name
        FROM skynet.node_client_heads h
        JOIN skynet.nodes n ON n.id = h.node_id
       WHERE n.is_active = true
         AND h.block_hash IS NOT NULL
         AND h.reported_at > NOW() - INTERVAL '5 minutes'
    `);
  } catch (err: any) {
    if (err?.code === '42P01' || err?.message?.includes('does not exist')) {
      return; // migration 155 not applied yet
    }
    logger.error('[ClientHeadDivergence] Failed to read client heads', {
      message: err?.message ?? String(err),
      code: err?.code,
    });
    throw err; // #375 — let the job monitor record the failure
  }

  if (headsResult.rows.length < 2) return; // Nothing to compare

  // Group observers (node_id + client_type) by block_height
  const byHeight = new Map<number, typeof headsResult.rows>();
  for (const row of headsResult.rows) {
    const h = Number(row.block_height);
    if (!byHeight.has(h)) byHeight.set(h, []);
    byHeight.get(h)!.push(row);
  }

  for (const [height, observers] of byHeight.entries()) {
    if (observers.length < 2) continue;

    const hashSet = new Set(observers.map((o: any) => String(o.block_hash).toLowerCase()));
    if (hashSet.size <= 1) continue; // All agree

    logger.warn('[ClientHeadDivergence] Client head divergence detected', {
      blockHeight: height,
      observerCount: observers.length,
      distinctHashes: hashSet.size,
    });

    for (let i = 0; i < observers.length; i++) {
      for (let j = i + 1; j < observers.length; j++) {
        const a = observers[i];
        const b = observers[j];
        if (String(a.block_hash).toLowerCase() === String(b.block_hash).toLowerCase()) continue;

        // Dedupe: skip when an unresolved event already covers this pair at
        // this height (block_divergence_events has no unique constraint, so
        // ON CONFLICT DO NOTHING alone would not dedupe).
        try {
          await query(
            `INSERT INTO skynet.block_divergence_events
               (block_height, node_a_id, node_a_hash, node_b_id, node_b_hash, detected_at)
             SELECT $1, $2, $3, $4, $5, NOW()
             WHERE NOT EXISTS (
               SELECT 1 FROM skynet.block_divergence_events
               WHERE block_height = $1
                 AND node_a_id = $2
                 AND node_b_id = $4
                 AND resolved_at IS NULL
             )`,
            [height, a.node_id, a.block_hash, b.node_id, b.block_hash]
          );
        } catch (insertErr: any) {
          if (!insertErr.message?.includes('does not exist')) {
            logger.error('[ClientHeadDivergence] Failed to insert divergence event', {
              message: insertErr?.message ?? String(insertErr),
              code: insertErr?.code,
            });
          }
        }

        // Create an alert for the divergence (deduplicated by fingerprint).
        // a/b may be the same node running two clients — the client labels in
        // the message make that visible.
        const fingerprint = `client-head-divergence-${height}-${a.node_id}-${a.client_type}-${b.node_id}-${b.client_type}`;
        try {
          await query(
            `INSERT INTO skynet.alerts
               (node_id, severity, title, message, status, fingerprint, triggered_at)
             VALUES ($1, 'critical', $2, $3, 'active', $4, NOW())
             ON CONFLICT DO NOTHING`,
            [
              a.node_id,
              `Client Head Divergence at #${height}`,
              `Multi-client hash mismatch at block ${height}: ` +
                `${a.node_name} (${a.client_type}) has ${String(a.block_hash).slice(0, 10)}… ` +
                `vs ${b.node_name} (${b.client_type}) has ${String(b.block_hash).slice(0, 10)}…`,
              fingerprint,
            ]
          );
        } catch (alertErr: any) {
          logger.error('[ClientHeadDivergence] Failed to create alert', {
            message: alertErr?.message ?? String(alertErr),
            code: alertErr?.code,
          });
        }
      }
    }
  }
}

function startClientHeadDivergenceDetector(): void {
  logger.info('[Divergence] Starting multi-client head divergence detector (60s)');
  scheduleJob('ClientHeadDivergenceDetector', checkClientHeadDivergence, {
    intervalMs: 60_000,
    initialDelayMs: 15_000, // let the metrics-based detector run first
  });
}

// ──────────────────────────────────────────────────────────────
// Issue #34: Invalid Ancestor Error Detection
// Polls skynet.node_logs for 'invalid ancestor' pattern every 5 minutes.
// Creates an incident with root_cause='bad_block' when found.
// ──────────────────────────────────────────────────────────────

async function checkInvalidAncestorErrors(): Promise<void> {
  try {
    // Query node_logs for 'invalid ancestor' pattern in last 10 minutes
    const logsResult = await query(`
      SELECT
        nl.node_id,
        n.name AS node_name,
        nl.log_line,
        nl.collected_at
      FROM skynet.node_logs nl
      JOIN skynet.nodes n ON nl.node_id = n.id
      WHERE nl.log_line ILIKE '%invalid ancestor%'
        AND nl.collected_at > NOW() - INTERVAL '10 minutes'
      ORDER BY nl.collected_at DESC
      LIMIT 50
    `).catch(() => ({ rows: [] })); // Table may not exist yet

    if (!logsResult.rows.length) return;

    // Deduplicate by node_id
    const seen = new Set<string>();
    for (const row of logsResult.rows) {
      if (seen.has(row.node_id)) continue;
      seen.add(row.node_id);

      logger.warn('[InvalidAncestor] Detected invalid ancestor error', {
        nodeId: row.node_id,
        nodeName: row.node_name,
        logLine: row.log_line?.slice(0, 200),
      });

      // Create incident (idempotent via fingerprint)
      const fingerprint = `invalid_ancestor-${row.node_id}-${new Date().toISOString().slice(0, 13)}`; // hourly dedup
      try {
        await query(
          `INSERT INTO skynet.alerts
             (node_id, severity, title, message, status, fingerprint, triggered_at)
           VALUES ($1, 'critical', $2, $3, 'active', $4, NOW())
           ON CONFLICT (fingerprint) DO NOTHING`,
          [
            row.node_id,
            `Invalid Ancestor Error: ${row.node_name}`,
            `Node ${row.node_name} reported 'invalid ancestor' — possible bad block or fork. Log: ${(row.log_line ?? '').slice(0, 300)}`,
            fingerprint,
          ]
        );

        // Also create an incident with root_cause tag
        await query(
          `INSERT INTO skynet.incidents
             (node_id, node_name, type, severity, title, description, status, root_cause, detected_at)
           VALUES ($1, $2, 'sync_error', 'critical', $3, $4, 'active', 'bad_block', NOW())
           ON CONFLICT DO NOTHING`,
          [
            row.node_id,
            row.node_name,
            `Invalid Ancestor: ${row.node_name}`,
            `Detected 'invalid ancestor' error in node logs. This indicates a bad block or chain fork. Log excerpt: ${(row.log_line ?? '').slice(0, 400)}`,
          ]
        ).catch((err: any) => {
          // incidents table may not have root_cause column yet — try without it
          if (err.message?.includes('root_cause')) {
            return query(
              `INSERT INTO skynet.incidents
                 (node_id, node_name, type, severity, title, description, status, detected_at)
               VALUES ($1, $2, 'sync_error', 'critical', $3, $4, 'active', NOW())
               ON CONFLICT DO NOTHING`,
              [row.node_id, row.node_name,
               `Invalid Ancestor: ${row.node_name}`,
               `Detected 'invalid ancestor' error. Bad block suspected. Log: ${(row.log_line ?? '').slice(0, 300)}`]
            );
          }
        });
      } catch (insertErr: any) {
        if (!insertErr.message?.includes('does not exist')) {
          logger.error('[InvalidAncestor] Failed to create incident', {
            message: insertErr?.message ?? String(insertErr),
            code: insertErr?.code,
          });
        }
      }
    }
  } catch (err: any) {
    logger.error('[InvalidAncestor] Error in checkInvalidAncestorErrors', {
      message: err?.message ?? String(err),
      code: err?.code,
    });
    throw err; // #375 — let the job monitor record the failure
  }
}

function startInvalidAncestorDetector(): void {
  logger.info('[InvalidAncestor] Starting invalid ancestor error detector (5-min interval)');
  scheduleJob('InvalidAncestorDetector', checkInvalidAncestorErrors, {
    intervalMs: 5 * 60_000,
    initialDelayMs: 60_000, // 1-min delay on startup
  });
}

// ──────────────────────────────────────────────────────────────
// Issue #478: Predictive Stall Detection
// Runs every 5 minutes. Computes the block-advance rate of every online
// node over sliding windows; flags nodes whose rate decays toward zero
// while the rest of the fleet keeps advancing (pre-stall), records the
// prediction for the feedback loop (skynet.stall_predictions, migration
// 104), and raises a deduped watch/predicted alert per episode.
// ──────────────────────────────────────────────────────────────

const STALL_LOOKBACK_MINUTES = 120;

async function checkStallRisk(): Promise<void> {
  try {
    const now = Date.now();

    // One query for the whole fleet's recent history.
    const metricsResult = await stallRiskFleetHistory(query, STALL_LOOKBACK_MINUTES);

    if (metricsResult.rows.length === 0) return;

    const byNode = new Map<string, { name: string; samples: MetricSample[] }>();
    for (const row of metricsResult.rows) {
      let entry = byNode.get(row.node_id);
      if (!entry) {
        entry = { name: row.node_name, samples: [] };
        byNode.set(row.node_id, entry);
      }
      entry.samples.push({
        collectedAt: new Date(row.collected_at).getTime(),
        blockHeight: row.block_height === null ? null : Number(row.block_height),
        peerCount: row.peer_count === null ? null : Number(row.peer_count),
      });
    }

    // Fleet context: median recent advance rate across all online nodes.
    const fleetRates: number[] = [];
    for (const { samples } of byNode.values()) {
      const rate = blockAdvanceRatePerMin(samples, now - 15 * 60_000, now);
      if (rate !== null) fleetRates.push(rate);
    }
    const fleetMedianRate = median(fleetRates);

    for (const [nodeId, { name, samples }] of byNode) {
      const assessment = assessStallRisk(samples, {
        now,
        fleetMedianRatePerMin: fleetMedianRate,
      });
      if (assessment.level === 'none') continue;

      await recordStallPrediction(nodeId, name, assessment, fleetMedianRate);
    }

    await resolveStallPredictionOutcomes();
  } catch (err: any) {
    logger.error('[StallPredictor] checkStallRisk error', err instanceof Error ? err : new Error(String(err)));
    throw err; // #375 — let the job monitor record the failure
  }
}

async function recordStallPrediction(
  nodeId: string,
  nodeName: string,
  assessment: StallRiskAssessment,
  fleetMedianRate: number | null
): Promise<void> {
  try {
    // Dedup per episode: reuse the open episode for this node if one exists.
    const open = await query(
      `SELECT episode_id FROM skynet.stall_predictions
        WHERE node_id = $1 AND outcome_recorded_at IS NULL
        ORDER BY predicted_at DESC
        LIMIT 1`,
      [nodeId]
    );
    const episodeId: string = open.rows[0]?.episode_id ?? randomUUID();

    await query(
      `INSERT INTO skynet.stall_predictions
         (node_id, episode_id, level, eta_minutes, confidence, reason_codes,
          current_rate_per_min, baseline_rate_per_min, fleet_median_rate_per_min)
       VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)`,
      [
        nodeId,
        episodeId,
        assessment.level,
        assessment.etaMinutes,
        assessment.confidence,
        assessment.reasonCodes,
        assessment.currentRatePerMin,
        assessment.baselineRatePerMin,
        fleetMedianRate,
      ]
    );
    recordStallPredictionMetric(assessment.level); // #501

    // One alert per episode+level (fingerprint dedup).
    const fingerprint = `stall-risk-${assessment.level}-${nodeId}-${episodeId}`;
    const severity = assessment.level === 'predicted' ? 'critical' : 'warning';
    const etaText = assessment.etaMinutes === null
      ? 'ETA unknown'
      : assessment.etaMinutes === 0
        ? 'advance rate at stall floor'
        : `stall ETA ~${assessment.etaMinutes} min`;
    await query(
      `INSERT INTO skynet.alerts
         (node_id, node_name, rule_type, severity, title, message, status, fingerprint, triggered_at)
       VALUES ($1, $2, $3, $4, $5, $6, 'active', $7, NOW())
       ON CONFLICT (fingerprint) DO NOTHING`,
      [
        nodeId,
        nodeName,
        `stall_risk_${assessment.level}`,
        severity,
        `${assessment.level === 'predicted' ? 'Predicted stall' : 'Stall risk'} on ${nodeName}`,
        `${etaText} (confidence ${Math.round(assessment.confidence * 100)}%). ` +
          assessment.reasons.join('; ') +
          '. Runbook: /docs/runbooks/sync-stall',
        fingerprint,
      ]
    );
  } catch (err: any) {
    // stall_predictions table may not exist yet (migration 104 not applied)
    if (!err.message?.includes('does not exist')) {
      logger.error('[StallPredictor] Failed to record prediction', err instanceof Error ? err : new Error(String(err)));
    }
  }
}

/**
 * Feedback loop: close episodes whose ETA (with a 60-min floor) has elapsed
 * and record whether the node actually stalled, so thresholds can be tuned
 * from real accuracy data.
 */
async function resolveStallPredictionOutcomes(): Promise<void> {
  try {
    const episodes = await query(`
      SELECT node_id, episode_id
        FROM skynet.stall_predictions
       WHERE outcome_recorded_at IS NULL
       GROUP BY node_id, episode_id
      HAVING MIN(predicted_at) < NOW() - (GREATEST(MAX(COALESCE(eta_minutes, 60)), 60) || ' minutes')::interval
    `);

    for (const ep of episodes.rows) {
      // Actual stall = block height flat over the last 10 min while online.
      const stallCheck = await stallOutcomeCheck(query, ep.node_id);
      const row = stallCheck.rows[0] || {};
      // Offline node → inconclusive outcome (NULL), but still close the episode.
      const stallOccurred: boolean | null = row.online ? Boolean(row.flat) : null;

      await query(
        `UPDATE skynet.stall_predictions
            SET stall_occurred = $3, outcome_recorded_at = NOW()
          WHERE episode_id = $1 AND node_id = $2 AND outcome_recorded_at IS NULL`,
        [ep.episode_id, ep.node_id, stallOccurred]
      );
    }
  } catch (err: any) {
    if (!err.message?.includes('does not exist')) {
      logger.error('[StallPredictor] Failed to resolve prediction outcomes', err instanceof Error ? err : new Error(String(err)));
    }
  }
}

function startStallPredictor(): void {
  logger.info('[StallPredictor] Starting predictive stall detector (5-min interval)');
  scheduleJob('StallPredictor', checkStallRisk, {
    intervalMs: 5 * 60_000,
    initialDelayMs: 2 * 60_000, // let metrics accumulate after boot
  });
}

// ──────────────────────────────────────────────────────────────
// Issue #426 (ADR-004): Disk-Full ETA Forecaster
// Runs every 15 minutes. Extends the #478 stall-predictor pattern to disk
// exhaustion: fits a linear trend over each online node's recent
// disk_percent history (lib/disk-full-eta.ts) and raises a deduped
// watch/predicted alert when the projected ETA to 100% falls within the
// forecaster's horizon.
//
// ADR-004: this is a linear projection, not a trained model — #426's "90
// days of training data" and "Prophet/LSTM/XGBoost" acceptance criteria are
// not achievable in this environment (raw retention here is ~40h). Unlike
// the stall predictor (migration 104's skynet.stall_predictions outcome
// table), this job does not persist predictions for accuracy tracking —
// that needs a new table, and adding a migration is out of scope for this
// change (see the #426 PR). Alerts to the existing skynet.alerts table are
// the only side effect for now.
// ──────────────────────────────────────────────────────────────

const DISK_FULL_LOOKBACK_HOURS = 6;

async function checkDiskFullEta(): Promise<void> {
  try {
    const now = Date.now();

    // One bounded query for the whole fleet's recent disk-percent history,
    // same shape as checkStallRisk's fleet query — filtered to online nodes
    // and a fixed lookback window, ordered by (node_id, collected_at) which
    // idx_metrics_node_time (node_id, collected_at DESC) covers.
    const metricsResult = await diskPercentFleetHistory(query, DISK_FULL_LOOKBACK_HOURS);

    if (metricsResult.rows.length === 0) return;

    const byNode = new Map<string, { name: string; samples: DiskMetricSample[] }>();
    for (const row of metricsResult.rows) {
      let entry = byNode.get(row.node_id);
      if (!entry) {
        entry = { name: row.node_name, samples: [] };
        byNode.set(row.node_id, entry);
      }
      entry.samples.push({
        collectedAt: new Date(row.collected_at).getTime(),
        diskPercent: row.disk_percent === null ? null : Number(row.disk_percent),
      });
    }

    for (const [nodeId, { name, samples }] of byNode) {
      const assessment = assessDiskFullEta(samples, {
        now,
        windowMs: DISK_FULL_LOOKBACK_HOURS * 3_600_000,
      });
      if (assessment.level === 'none') continue;

      recordDiskFullPredictionMetric(assessment.level);

      // One alert per node+level (fingerprint dedup) — no episode table
      // (see header note), so a level that stays constant across runs
      // reuses the same fingerprint and ON CONFLICT DO NOTHING no-ops.
      const fingerprint = `disk-full-${assessment.level}-${nodeId}`;
      const severity = assessment.level === 'predicted' ? 'critical' : 'warning';
      const etaText =
        assessment.etaHours === null
          ? 'ETA unknown'
          : assessment.etaHours === 0
            ? 'disk is already at capacity'
            : `disk-full ETA ~${assessment.etaHours}h`;
      try {
        await query(
          `INSERT INTO skynet.alerts
             (node_id, node_name, rule_type, severity, title, message, status, fingerprint, triggered_at)
           VALUES ($1, $2, $3, $4, $5, $6, 'active', $7, NOW())
           ON CONFLICT (fingerprint) DO NOTHING`,
          [
            nodeId,
            name,
            `disk_full_${assessment.level}`,
            severity,
            `${assessment.level === 'predicted' ? 'Predicted disk-full' : 'Disk-full risk'} on ${name}`,
            `${etaText} (confidence ${Math.round(assessment.confidence * 100)}%). ` +
              assessment.reasons.join('; '),
            fingerprint,
          ]
        );
      } catch (insertErr: any) {
        logger.error(
          '[DiskFullPredictor] Failed to record alert',
          insertErr instanceof Error ? insertErr : new Error(String(insertErr))
        );
      }
    }
  } catch (err: any) {
    logger.error('[DiskFullPredictor] checkDiskFullEta error', err instanceof Error ? err : new Error(String(err)));
    throw err; // #375 — let the job monitor record the failure
  }
}

function startDiskFullPredictor(): void {
  logger.info('[DiskFullPredictor] Starting disk-full ETA forecaster (15-min interval)');
  scheduleJob('DiskFullPredictor', checkDiskFullEta, {
    intervalMs: 15 * 60_000,
    initialDelayMs: 3 * 60_000, // let metrics accumulate after boot
  });
}

// ─────────────────────────────────────────────────────────────
// Issue #473: Sealing-Slot Accountability backfill
// Runs every 5 min. Computes per-epoch per-masternode sealing
// stats for the last 3 completed epochs and caches them in
// skynet.sealing_stats. Per-epoch RPC/DB hiccups still degrade
// gracefully without losing progress on the other epochs, but
// (#813) backfillRecentEpochs() now throws if the RPC masternode-
// set lookup failed for every epoch attempted this cycle, so this
// scheduleJob() call's own consecutive-failure tracking (job-monitor.ts)
// — and the alert it raises after 3 consecutive cycles — actually
// fires instead of every cycle being recorded as a silent success.
// ─────────────────────────────────────────────────────────────

function startSealingBackfill(): void {
  logger.info('[Sealing] Starting sealing accountability backfill (5-min interval)');
  scheduleJob('SealingAccountability', () => backfillRecentEpochs(3), {
    intervalMs: 5 * 60_000,
    initialDelayMs: 90_000, // 90-s delay on startup
  });
}

// ─────────────────────────────────────────────────────────────
// Issue #725: SSL certificate & domain expiry monitors
// Runs every 6 h. Probes TLS certificate notAfter (handshake) and domain
// registration expiry (RDAP) for every active row in skynet.expiry_monitors
// (migration 139), fires 30/14/7-day threshold alerts, and auto-resolves
// when an endpoint is renewed past all thresholds.
// ─────────────────────────────────────────────────────────────

function startExpiryMonitor(): void {
  const intervalMs = parseInt(process.env.EXPIRY_CHECK_INTERVAL_MS || String(6 * 60 * 60_000), 10);
  logger.info('[ExpiryMonitor] Starting SSL/domain expiry monitor (6-hour interval)');
  scheduleJob('ExpiryMonitor', async () => { await checkExpiryMonitors(); }, {
    intervalMs,
    initialDelayMs: 3 * 60_000, // let the DB and network settle after boot
  });
}

// ─────────────────────────────────────────────────────────────
// Issue #761: Ecosystem frontend integrity monitoring
// Runs every 15 min. Probes the DNS records (A/AAAA/NS), TLS certificate
// fingerprint and page content hash of each active property in
// skynet.frontend_integrity_monitors (migration 166) whose own
// interval_seconds has elapsed. First probes establish baselines; drift fires
// deduped alerts (DNS/TLS critical, content warning) that auto-resolve when
// the observed value returns to baseline.
// ─────────────────────────────────────────────────────────────

function startFrontendIntegrityMonitor(): void {
  const intervalMs = parseInt(
    process.env.FRONTEND_INTEGRITY_CHECK_INTERVAL_MS || String(15 * 60_000),
    10
  );
  logger.info('[FrontendIntegrity] Starting frontend integrity monitor (15-minute interval)');
  scheduleJob('FrontendIntegrityMonitor', async () => { await checkFrontendIntegrityMonitors(); }, {
    intervalMs,
    initialDelayMs: 4 * 60_000, // let the DB and network settle after boot
  });
}

// ─────────────────────────────────────────────────────────────
// Issue #642: status page subscriber expiry sweep
// Runs hourly. Deletes 'pending' skynet.status_subscribers rows (migration
// 156) whose verification window has closed. Tolerates the table not
// existing yet and never crashes the job.
// ─────────────────────────────────────────────────────────────

function startStatusSubscriberSweeper(): void {
  const intervalMs = parseInt(
    process.env.STATUS_SUBSCRIBER_SWEEP_INTERVAL_MS || String(60 * 60_000),
    10,
  );
  logger.info('[StatusSubscribers] Starting subscriber expiry sweeper (hourly)');
  scheduleJob('StatusSubscriberSweeper', async () => { await purgeExpiredStatusSubscribers(); }, {
    intervalMs,
    initialDelayMs: 5 * 60_000, // let the DB settle after boot
  });
}

// ─────────────────────────────────────────────────────────────
// Issue #740: Scheduled operator reports
// Sweeps hourly. On/after each subscription's day_of_month (UTC) the previous
// month's report is generated (per-masternode uptime vs SLA, rewards, alerts;
// skynet.operator_reports, migration 167) and emailed as a PDF. Failed
// deliveries are retried each sweep until OPERATOR_REPORT_MAX_ATTEMPTS, then
// paged as a deduped alert. Tolerates migration 167 not being applied.
// ─────────────────────────────────────────────────────────────

function startOperatorReportScheduler(): void {
  const intervalMs = parseInt(
    process.env.OPERATOR_REPORT_SWEEP_INTERVAL_MS || String(60 * 60_000),
    10,
  );
  logger.info('[OperatorReports] Starting scheduled operator report sweep (hourly)');
  scheduleJob('OperatorReportScheduler', async () => { await runScheduledOperatorReports(); }, {
    intervalMs,
    initialDelayMs: 6 * 60_000, // let the DB and collectors settle after boot
  });
}

// ─────────────────────────────────────────────────────────────
// Issue #697: Data replication relay
// Runs every 60 s. Tails the node-health and consensus-history source
// tables per configured sink (skynet.replication_sinks, migration 182)
// using per-dataset checkpoints and delivers batches (S3 NDJSON objects /
// Postgres JSONB rows). Sink failures are counted, surfaced as deduped
// alerts, and never block core monitoring. Tolerates migration 182 not
// being applied.
// ─────────────────────────────────────────────────────────────

function startReplicationRelay(): void {
  const intervalMs = parseInt(process.env.REPLICATION_RELAY_INTERVAL_MS || '60000', 10);
  logger.info('[Replication] Starting data replication relay (60-second interval)');
  scheduleJob('ReplicationRelay', async () => { await runReplicationRelay(); }, {
    intervalMs,
    initialDelayMs: 90_000, // let the collectors write the first rows after boot
  });
}

// ─────────────────────────────────────────────────────────────
// Issue #697: Daily bulk historical exports
// Sweeps hourly; generates the previous UTC day's CSV snapshot of every
// exportable dataset (skynet.export_snapshots, migration 182) once per day,
// mirroring to active S3 sinks. Downloads via /api/v1/exports/snapshots.
// ─────────────────────────────────────────────────────────────

function startHistoricalExportScheduler(): void {
  const intervalMs = parseInt(
    process.env.HISTORICAL_EXPORT_SWEEP_INTERVAL_MS || String(60 * 60_000),
    10,
  );
  logger.info('[Exports] Starting daily historical export sweep (hourly)');
  scheduleJob('HistoricalExportScheduler', async () => { await runDueSnapshots(); }, {
    intervalMs,
    initialDelayMs: 7 * 60_000, // let the DB and collectors settle after boot
  });
}

// ─────────────────────────────────────────────────────────────
// Issue #681/#886: Metric retention lifecycle
// Hourly sweep. Rolls raw skynet.node_metrics samples older than
// METRICS_ROLLUP_AFTER_HOURS (default 24 h) up into 1-hour rollups
// (skynet.rollup_node_metrics_1h, migration 198), then exports rollups older
// than METRICS_ROLLUP_HOT_RETENTION_DAYS (default 90 d) to the S3 cold tier
// (skynet.cold_tier_exports manifest) and prunes them from the warm tier.
// Tolerates migration 198 not being applied.
//
// #886: the cold-tier export is a real no-op until METRICS_COLD_TIER_BUCKET +
// METRICS_COLD_TIER_ACCESS_KEY_ID + METRICS_COLD_TIER_SECRET_ACCESS_KEY are
// all set — it logs a warning naming exactly which are missing every sweep
// instead of silently doing nothing (previously: 0 rows ever exported,
// nothing in the logs to explain why). Because that export is what used to
// permit warm-tier rollups to be pruned, leaving it unconfigured left
// node_metrics_hourly growth unbounded even after raw growth was capped —
// every sweep now also runs a warm-prune pass (runWarmPrunePass) that bounds
// node_metrics_hourly regardless: a safety net when the cold tier IS
// configured (the export pass already deletes exported days inline), or an
// explicit, logged prune of rows past METRICS_ROLLUP_HOT_RETENTION_DAYS when
// it is not — that data will never be archived otherwise. No S3 integration
// was added; this closes the growth path without one. Every sweep also
// assesses the lifecycle for a stall (node_metrics_hourly falling behind
// NOW(), or raw rows surviving past the prune+grace boundary) and
// raises/resolves a deduped skynet.alerts row (fingerprint
// `metric-retention-stall`) — the acceptance-criteria alert from #886. This
// is deliberately independent of "did the job start": the rollup's own
// ~4-day death spiral timed out repeatedly without ever throwing past
// runMetricRetentionLifecycle, so lib/job-monitor.ts's generic
// failure-streak alert never fired for it.
// ─────────────────────────────────────────────────────────────

function startMetricRetentionLifecycle(): void {
  const intervalMs = parseInt(
    process.env.METRICS_RETENTION_SWEEP_INTERVAL_MS || String(60 * 60_000),
    10,
  );
  logger.info('[MetricRetention] Starting metric retention lifecycle sweep (hourly)');
  scheduleJob('MetricRetentionLifecycle', async () => {
    await runMetricRetentionLifecycle(query, retentionConfigFromEnv());
  }, {
    intervalMs,
    initialDelayMs: 9 * 60_000, // let the DB and collectors settle after boot
  });
}

// ─────────────────────────────────────────────────────────────
// Issue #499: Blast broadcast delivery retry
// Runs every 60 s. Re-attempts 'failed' skynet.broadcast_deliveries rows
// (migration 209) whose exponential backoff window has elapsed, until the
// attempt budget is exhausted. Degrades silently when migration 209 has not
// been applied yet.
// ─────────────────────────────────────────────────────────────

function startBroadcastDeliveryRetry(): void {
  const intervalMs = parseInt(process.env.BROADCAST_RETRY_INTERVAL_MS || '60000', 10);
  logger.info('[Blast] Starting broadcast delivery retry sweep (60-second interval)');
  scheduleJob('BroadcastDeliveryRetry', async () => { await retryDueFailedDeliveries(); }, {
    intervalMs,
    initialDelayMs: 5 * 60_000, // let the DB and channels settle after boot
  });
}

// ─────────────────────────────────────────────────────────────
// Issue #1096: job twins of the /api/cron/* routes that had no in-repo caller.
// Each runs the same function as its route (lib/cron-tasks.ts or the route's
// own lib call). ALL DEFAULT OFF: enable with JOB_<NAME>_ENABLED=true — and
// only after confirming no external cron already calls the route, or the
// work runs twice. Lazy imports keep module load unchanged while disabled.
// ─────────────────────────────────────────────────────────────

function cronTwin(
  name: string,
  envKey: string,
  defaultIntervalMs: number,
  run: () => Promise<unknown>,
): JobConfig {
  const intervalMs = parseInt(process.env[`JOB_${envKey}_INTERVAL_MS`] || String(defaultIntervalMs), 10);
  return {
    name,
    enabled: process.env[`JOB_${envKey}_ENABLED`] === 'true',
    intervalMs,
    startFunction: () => {
      scheduleJob(name, async () => { await run(); }, { intervalMs, initialDelayMs: 10 * 60_000 });
    },
  };
}

// ─────────────────────────────────────────────────────────────
// Issues #1140/#1162/#1169: ConsensusAlerts job. Evaluates the consensus-event
// rule types through the canonical alert engine (same fingerprint, hysteresis,
// silence, cooldown and delivery path). The penalty set is synced from chain
// first (best-effort) because penalty_events is only written by that sync.
// ─────────────────────────────────────────────────────────────

function startConsensusAlerts(): void {
  const intervalMs = parseInt(process.env.JOB_CONSENSUS_ALERTS_INTERVAL_MS || '60000', 10);
  logger.info(`[ConsensusAlerts] Starting consensus-event alert evaluation (${intervalMs} ms interval)`);
  scheduleJob('ConsensusAlerts', async () => {
    const { syncPenaltiesFromChain } = await import('@/lib/penalty-tracker');
    const { runAlertEngine } = await import('@/lib/alert-engine');
    const { refreshMissedSealGauges } = await import('@/lib/consensus-alert-inputs');
    try {
      await syncPenaltiesFromChain();
    } catch (err: any) {
      // RPC down: penalty_applied evaluates the rows already recorded.
      logger.warn('[ConsensusAlerts] penalty sync skipped', { message: err?.message });
    }
    await runAlertEngine({ onlyConsensus: true });
    await refreshMissedSealGauges().catch((err: any) =>
      logger.warn('[ConsensusAlerts] missed-seal gauges not refreshed', { message: err?.message }));
  }, { intervalMs, initialDelayMs: 60_000 });
}

// Issue #1158: UpgradeCountdown job. Alerts at T-24h / T-1h (UPGRADE_ALERT_OFFSETS_H)
// before each scheduled hard-fork activation; each offset fires once per
// chain and fork (skynet.upgrade_alert_sent).
function startUpgradeCountdown(): void {
  const intervalMs = parseInt(process.env.JOB_UPGRADE_COUNTDOWN_INTERVAL_MS || '300000', 10);
  logger.info(`[UpgradeCountdown] Starting hard-fork countdown alerts (${intervalMs} ms interval)`);
  scheduleJob('UpgradeCountdown', async () => {
    const { runUpgradeCountdownDefault } = await import('@/lib/upgrade-countdown');
    const res = await runUpgradeCountdownDefault();
    if (res.sent.length > 0) logger.info('[UpgradeCountdown] alerts sent', { sent: res.sent });
  }, { intervalMs, initialDelayMs: 60_000 });
}

// Issue #1159: WatchlistAlerts job. Sends penalty / resignation / reward
// shortfall / missed-seal alerts for addresses on skynet.watchlist.
function startWatchlistAlerts(): void {
  const intervalMs = parseInt(process.env.JOB_WATCHLIST_ALERTS_INTERVAL_MS || '300000', 10);
  logger.info(`[WatchlistAlerts] Starting masternode watchlist alerts (${intervalMs} ms interval)`);
  scheduleJob('WatchlistAlerts', async () => {
    const { runWatchlistAlertsDefault } = await import('@/lib/watchlist-alerts');
    const res = await runWatchlistAlertsDefault();
    if (res.skipped.length > 0) logger.warn('[WatchlistAlerts] sources skipped', { skipped: res.skipped });
  }, { intervalMs, initialDelayMs: 90_000 });
}

// Issue #1161: PushReceipts job. Reads Expo push receipts and prunes devices
// reported DeviceNotRegistered. DEFAULT OFF: JOB_PUSH_RECEIPTS_ENABLED=true.
function startPushReceipts(): void {
  const intervalMs = parseInt(process.env.JOB_PUSH_RECEIPTS_INTERVAL_MS || String(15 * 60_000), 10);
  logger.info(`[PushReceipts] Starting Expo receipt checks (${intervalMs} ms interval)`);
  scheduleJob('PushReceipts', async () => {
    const { checkPushReceipts } = await import('@/lib/push-receipts');
    const res = await checkPushReceipts();
    if (res.checked > 0) logger.info('[PushReceipts] receipts processed', res);
  }, { intervalMs, initialDelayMs: 120_000 });
}

// ─────────────────────────────────────────────────────────────
// Issues #1170/#1179/#1180/#1181/#1182/#1184: HostAlerts job. Evaluates the
// agent host-health block (crash loop, unexpected reboot, read-only fs, inode /
// OOM / PSI / IO / network / hardware thresholds) in lib/host-alerts.ts.
// DEFAULT OFF: JOB_HOST_ALERTS_ENABLED=true.
// ─────────────────────────────────────────────────────────────

function startHostAlerts(): void {
  const intervalMs = parseInt(process.env.JOB_HOST_ALERTS_INTERVAL_MS || '60000', 10);
  logger.info(`[HostAlerts] Starting host-health alert evaluation (${intervalMs} ms interval)`);
  scheduleJob('HostAlerts', async () => {
    const { runHostAlerts } = await import('@/lib/host-alerts');
    await runHostAlerts();
  }, { intervalMs, initialDelayMs: 90_000 });
}

// Issue #1132: P2pCrawler job. One bounded discv4 census cycle per interval
// (default 1h), writing skynet.p2p_peers. DEFAULT OFF: JOB_P2P_CRAWLER_ENABLED=true.
function startP2pCrawler(): void {
  const intervalMs = parseInt(process.env.JOB_P2P_CRAWLER_INTERVAL_MS || '3600000', 10);
  logger.info(`[P2pCrawler] Starting discv4 census crawler (${intervalMs} ms interval)`);
  scheduleJob('P2pCrawler', async () => {
    const { runCrawlCycle } = await import('@/lib/p2p-crawler');
    const { getPool } = await import('@/lib/db/pool');
    const bootnodes = process.env.XDC_BOOTNODES
      ? process.env.XDC_BOOTNODES.split(',').map((x) => x.trim()).filter(Boolean)
      : undefined;
    const stats = await runCrawlCycle(getPool(), {
      bootnodes,
      maxCandidates: parseInt(process.env.P2P_CRAWL_MAX_CANDIDATES || '250', 10),
      maxInFlight: parseInt(process.env.P2P_CRAWL_MAX_IN_FLIGHT || '50', 10),
      bootnodeNetwork: process.env.P2P_CRAWL_NETWORK || 'mainnet',
    }, (level, message, context) => logger[level === 'debug' ? 'debug' : level](`[P2pCrawler] ${message}`, context));
    logger.info('[P2pCrawler] cycle done', { ...stats });
  }, { intervalMs, initialDelayMs: 2 * 60_000 });
}

// Issue #1192 G1: per-chain XDPoS masternode snapshots (net2030). DEFAULT OFF:
// JOB_CHAIN_MASTERNODE_SNAPSHOT_ENABLED=true. Chains come from lib/chains.ts.
function startChainMasternodeSnapshot(): void {
  const intervalMs = parseInt(process.env.JOB_CHAIN_MASTERNODE_SNAPSHOT_INTERVAL_MS || '300000', 10);
  logger.info(`[ChainMasternodeSnapshot] Starting per-chain snapshots (${intervalMs} ms interval)`);
  scheduleJob('ChainMasternodeSnapshot', async () => {
    const { collectAllChainMasternodeSnapshots } = await import('@/lib/chain-masternode-snapshot');
    await collectAllChainMasternodeSnapshots();
  }, { intervalMs, initialDelayMs: 45_000 });
}

// Issue #1192 G3: EIP-7928 BAL presence per block for chains with an Amsterdam
// block. DEFAULT OFF: JOB_BAL_PRESENCE_ENABLED=true.
function startBalPresence(): void {
  const intervalMs = parseInt(process.env.JOB_BAL_PRESENCE_INTERVAL_MS || '60000', 10);
  logger.info(`[BalPresence] Starting BAL presence collector (${intervalMs} ms interval)`);
  scheduleJob('BalPresence', async () => {
    const { collectAllBalPresence } = await import('@/lib/bal-presence');
    await collectAllBalPresence();
  }, { intervalMs, initialDelayMs: 60_000 });
}

// Issue #1206: per-chain TPS record scanner. DEFAULT OFF: JOB_TPS_RECORDS_ENABLED=true.
function startTpsRecords(): void {
  const intervalMs = parseInt(process.env.JOB_TPS_RECORDS_INTERVAL_MS || '60000', 10);
  logger.info(`[TpsRecords] Starting TPS record collector (${intervalMs} ms interval)`);
  scheduleJob('TpsRecords', async () => {
    const { collectAllTpsRecords } = await import('@/lib/tps-record-collector');
    await collectAllTpsRecords();
  }, { intervalMs, initialDelayMs: 30_000 });
}

const HOUR_MS = 60 * 60_000;
const DAY_MS = 24 * HOUR_MS;

const cronTwinJobs: JobConfig[] = [
  cronTwin('CronSlaCheck', 'SLA_CHECK', 5 * 60_000, async () => {
    const { evaluateAllSlas, runScheduledReports } = await import('@/lib/sla');
    await evaluateAllSlas();
    await runScheduledReports();
  }),
  cronTwin('CronHeartbeatCheck', 'HEARTBEAT_CHECK', 60_000, async () => {
    await (await import('@/lib/heartbeat-monitors')).checkHeartbeatMonitors();
  }),
  cronTwin('CronMempool', 'MEMPOOL', 5 * 60_000, async () => {
    const { sampleMempool } = await import('@/lib/mempool');
    await Promise.all([sampleMempool('mainnet'), sampleMempool('apothem')]);
  }),
  cronTwin('CronCleanup', 'CLEANUP', DAY_MS, async () => {
    await (await import('@/lib/cron-tasks')).runCleanup();
  }),
  cronTwin('CronDeveloperActivity', 'DEVELOPER_ACTIVITY', DAY_MS, async () => {
    await (await import('@/lib/cron-tasks')).runDeveloperActivity();
  }),
  cronTwin('CronNetworkEconomics', 'NETWORK_ECONOMICS', DAY_MS, async () => {
    const t = await import('@/lib/cron-tasks');
    await t.runNetworkEconomics(30, t.NETWORK_ECONOMICS_DEFAULT_CHAIN_ID);
  }),
  cronTwin('CronPeerFundamentals', 'PEER_FUNDAMENTALS', DAY_MS, async () => {
    await (await import('@/lib/cron-tasks')).runPeerFundamentals();
  }),
  cronTwin('CronDecentralizationSnapshot', 'DECENTRALIZATION_SNAPSHOT', DAY_MS, async () => {
    await (await import('@/lib/cron-tasks')).runDecentralizationSnapshot();
  }),
  cronTwin('CronClientVersionSnapshot', 'CLIENT_VERSION_SNAPSHOT', DAY_MS, async () => {
    await (await import('@/lib/cron-tasks')).runClientVersionSnapshot();
  }),
  cronTwin('CronIngestAudit', 'INGEST_AUDIT', HOUR_MS, async () => {
    const { runIngestAudit } = await import('@/lib/ingest-audit');
    await runIngestAudit(query);
  }),
  // #1079/#1096: collector had no caller since its /api/cron route was retired.
  cronTwin('CronValidatorPerformance', 'VALIDATOR_PERFORMANCE', 15 * 60_000, async () => {
    const { collectLatestEpochPerformance } = await import('@/services/validator-performance-collector');
    await collectLatestEpochPerformance('mainnet');
  }),
];

// Configure all background jobs
const jobs: JobConfig[] = [
  {
    name: 'AlertTriggerEngine',
    enabled: process.env.ENABLE_ALERT_ENGINE !== 'false',
    intervalMs: parseInt(process.env.ALERT_CHECK_INTERVAL || '30000', 10),
    startFunction: () => startAlertEngine(parseInt(process.env.ALERT_CHECK_INTERVAL || '30000', 10)),
    stopFunction: stopAlertEngine,
  },
  // Issue #33: Block Hash Divergence Detector
  {
    name: 'BlockHashDivergenceDetector',
    enabled: process.env.ENABLE_DIVERGENCE_DETECTOR !== 'false',
    intervalMs: 60_000,
    startFunction: startDivergenceDetector,
  },
  // Issue #474: Per-node multi-client head divergence detector — compares
  // heads reported via the heartbeat clients[] payload (migration 155).
  {
    name: 'ClientHeadDivergenceDetector',
    enabled: process.env.ENABLE_CLIENT_HEAD_DIVERGENCE_DETECTOR !== 'false',
    intervalMs: 60_000,
    startFunction: startClientHeadDivergenceDetector,
  },
  // Issue #70: Dynamic Node Discovery
  {
    name: 'NodeDiscovery',
    enabled: process.env.ENABLE_NODE_DISCOVERY !== 'false',
    intervalMs: 5 * 60_000,
    startFunction: startNodeDiscovery,
    stopFunction: stopNodeDiscovery,
  },
  // Issue #67: Cross-Client Consensus Divergence Resolution
  {
    name: 'DivergenceResolver',
    enabled: process.env.ENABLE_DIVERGENCE_RESOLVER !== 'false',
    intervalMs: 90_000,
    startFunction: startDivergenceResolver,
  },
  // Issue #59: Container Health Checker
  {
    name: 'HealthChecker',
    enabled: process.env.ENABLE_HEALTH_CHECKER !== 'false',
    intervalMs: 60_000,
    startFunction: startHealthChecker,
    stopFunction: stopHealthChecker,
  },
  // Issue #34: Invalid Ancestor Error Detector
  {
    name: 'InvalidAncestorDetector',
    enabled: process.env.ENABLE_INVALID_ANCESTOR_DETECTOR !== 'false',
    intervalMs: 5 * 60_000,
    startFunction: startInvalidAncestorDetector,
  },
  // Issue #497: On-call escalation sweep — re-notifies unacknowledged alerts
  // per the table-driven policy in skynet.alert_escalations (migration 102).
  {
    name: 'AlertEscalationEngine',
    enabled: process.env.ENABLE_ALERT_ESCALATION !== 'false',
    intervalMs: 60_000,
    startFunction: () => startEscalationEngine(parseInt(process.env.ALERT_ESCALATION_INTERVAL_MS || '60000', 10)),
    stopFunction: stopEscalationEngine,
  },
  // Issue #478: Predictive Stall Detection
  {
    name: 'StallPredictor',
    enabled: process.env.ENABLE_STALL_PREDICTOR !== 'false',
    intervalMs: 5 * 60_000,
    startFunction: startStallPredictor,
  },
  // Issue #426 (ADR-004): Disk-Full ETA Forecaster — linear projection over
  // disk_percent, extending the #478 stall-predictor pattern.
  {
    name: 'DiskFullPredictor',
    enabled: process.env.ENABLE_DISK_FULL_PREDICTOR !== 'false',
    intervalMs: 15 * 60_000,
    startFunction: startDiskFullPredictor,
  },
  // Issue #473: Sealing-Slot Accountability backfill
  {
    name: 'SealingAccountability',
    enabled: process.env.ENABLE_SEALING_BACKFILL !== 'false',
    intervalMs: 5 * 60_000,
    startFunction: startSealingBackfill,
  },
  // Issue #491: Synthetic RPC Probe Runner (multi-region ready)
  {
    name: 'RpcProbeRunner',
    enabled: process.env.ENABLE_RPC_PROBES !== 'false',
    intervalMs: parseInt(process.env.RPC_PROBE_INTERVAL_MS || '60000', 10),
    startFunction: startRpcProbeRunner,
    stopFunction: stopRpcProbeRunner,
  },
  // Datadir (chaindata) size per net2040 node, measured over SSH (migration 300).
  {
    name: 'ChaindataCollector',
    enabled: process.env.ENABLE_CHAINDATA_COLLECTOR !== 'false',
    intervalMs: parseInt(process.env.CHAINDATA_INTERVAL_MS || '600000', 10),
    startFunction: startChaindataCollector,
    stopFunction: stopChaindataCollector,
  },
  // Issue #505: Contract/event-level alerting — polls eth_getLogs for
  // configured watches (skynet.contract_watches, migration 119) every 60 s.
  // Degrades gracefully when the upstream RPC is down: the watch is marked
  // errored and retried next cycle, the job never crashes.
  {
    name: 'ContractWatchPoller',
    enabled: process.env.ENABLE_CONTRACT_WATCHES !== 'false',
    intervalMs: parseInt(process.env.CONTRACT_WATCH_INTERVAL_MS || '60000', 10),
    startFunction: () =>
      startContractWatchPoller(
        parseInt(process.env.CONTRACT_WATCH_INTERVAL_MS || '60000', 10),
        fireContractEventAlert
      ),
    stopFunction: stopContractWatchPoller,
  },
  // Issue #679: XDC chain-data indexer — backfills and follows blocks/txs/
  // logs for registered contracts (skynet.chain_indexer_*, migration 199)
  // every 30 s, ABI-decoding logs into skynet.chain_logs and rewinding the
  // cursor on reorgs so decoded APIs never serve orphaned data. Degrades
  // gracefully when the upstream RPC is down: the chain is marked errored
  // and retried next cycle, the job never crashes.
  {
    name: 'ChainIndexer',
    enabled: process.env.ENABLE_CHAIN_INDEXER !== 'false',
    intervalMs: parseInt(process.env.CHAIN_INDEXER_INTERVAL_MS || '30000', 10),
    startFunction: () =>
      startChainIndexer(parseInt(process.env.CHAIN_INDEXER_INTERVAL_MS || '30000', 10)),
    stopFunction: stopChainIndexer,
  },
  // Issue #1143: operator-triggered historical backfill. DEFAULT OFF. Each
  // tick advances ONE slice (<= MAX_BLOCKS_PER_CYCLE blocks) of the oldest
  // queued/running skynet.indexer_backfill_jobs row (migration 255); the
  // cursor is stored per slice so a restart resumes where it stopped.
  {
    name: 'IndexerBackfill',
    enabled: process.env.JOB_INDEXER_BACKFILL_ENABLED === 'true',
    intervalMs: parseInt(process.env.JOB_INDEXER_BACKFILL_INTERVAL_MS || '30000', 10),
    startFunction: () => {
      scheduleJob(
        'IndexerBackfill',
        async () => {
          const { advanceBackfill } = await import('@/lib/indexer-backfill');
          await advanceBackfill();
        },
        {
          intervalMs: parseInt(process.env.JOB_INDEXER_BACKFILL_INTERVAL_MS || '30000', 10),
          initialDelayMs: 60_000,
        }
      );
    },
  },
  // Issue #671: Chain usage rollups — recomputes daily/weekly/monthly
  // active- and new-address rollups per chain from the indexed chain data
  // (skynet.chain_blocks / chain_transactions, migration 199) into
  // skynet.chain_usage_rollups (migration 201) every 5 min, served by
  // /api/v1/chain/usage. The recompute is idempotent (upsert on
  // (chain_id, period, period_start)) and idles quietly when the
  // migrations are not applied yet, the job never crashes.
  // Opt-in (ENABLE_CHAIN_USAGE_ROLLUPS=true): each run rescans every indexed
  // transaction, and on production (28.5M mainnet txs) it hit the statement
  // timeout every 5 min from 2026-07-29 on, producing nothing while spilling
  // GBs of temp files. No dashboard page reads the rollups.
  {
    name: 'ChainUsageRollups',
    enabled: process.env.ENABLE_CHAIN_USAGE_ROLLUPS === 'true',
    intervalMs: parseInt(process.env.CHAIN_USAGE_ROLLUPS_INTERVAL_MS || '300000', 10),
    startFunction: () =>
      startChainUsageRollups(parseInt(process.env.CHAIN_USAGE_ROLLUPS_INTERVAL_MS || '300000', 10)),
    stopFunction: stopChainUsageRollups,
  },
  // Issue #747: Bridge invariant monitoring — compares locked collateral vs
  // minted representation for configured bridges (skynet.bridge_watches,
  // migration 144) every 2 min, exports the per-bridge parity ratio gauge,
  // fires 'bridge_invariant' alerts outside the tolerance band and
  // auto-resolves them when parity returns. Degrades gracefully when the
  // upstream RPC is down: the watch is marked errored and retried next
  // cycle, the job never crashes.
  {
    name: 'BridgeInvariantPoller',
    enabled: process.env.ENABLE_BRIDGE_INVARIANTS !== 'false',
    intervalMs: parseInt(process.env.BRIDGE_INVARIANT_INTERVAL_MS || '120000', 10),
    startFunction: () =>
      startBridgeInvariantPoller(parseInt(process.env.BRIDGE_INVARIANT_INTERVAL_MS || '120000', 10)),
    stopFunction: stopBridgeInvariantPoller,
  },
  // Issue #745: Privileged-operation monitoring — polls eth_getLogs for proxy
  // upgrades, owner/admin changes, multisig signer changes and critical
  // parameter updates on watched ecosystem contracts
  // (skynet.privileged_op_watches, migration 146) every 60 s. Degrades
  // gracefully when the upstream RPC is down: the watch is marked errored
  // and retried next cycle, the job never crashes.
  {
    name: 'PrivilegedOpsPoller',
    enabled: process.env.ENABLE_PRIVILEGED_OP_WATCHES !== 'false',
    intervalMs: parseInt(process.env.PRIVILEGED_OPS_INTERVAL_MS || '60000', 10),
    startFunction: () =>
      startPrivilegedOpsPoller(parseInt(process.env.PRIVILEGED_OPS_INTERVAL_MS || '60000', 10)),
    stopFunction: stopPrivilegedOpsPoller,
  },
  // Issue #758: Treasury watch + multisig config-drift monitor — polls
  // eth_getBalance and Safe config view calls (getOwners/getThreshold/
  // getModulesPaginated/getGuard) for watched foundation/ecosystem wallets
  // (skynet.treasury_wallets, migration 166) every 60 s, firing
  // 'treasury_outflow' and 'treasury_config_drift' alerts. Degrades
  // gracefully when the upstream RPC is down: the wallet is marked errored
  // and retried next cycle, the job never crashes.
  {
    name: 'TreasuryWatchPoller',
    enabled: process.env.ENABLE_TREASURY_WATCH !== 'false',
    intervalMs: parseInt(process.env.TREASURY_WATCH_INTERVAL_MS || '60000', 10),
    startFunction: () =>
      startTreasuryWatchPoller(parseInt(process.env.TREASURY_WATCH_INTERVAL_MS || '60000', 10)),
    stopFunction: stopTreasuryWatchPoller,
  },
  // Issue #676: Exchange reserve, whale-flow and dormancy monitoring —
  // snapshots balances of watched exchange wallets (skynet.exchange_wallets,
  // migration 204) every 60 s and fires 'exchange_reserve' alerts on sharp
  // drops; scans blocks since the per-chain cursor for large native-XDC
  // transfers ('whale_flow' alerts, exchange inflow/outflow classification)
  // and for watched dormant addresses waking up ('dormancy_wake' alerts).
  // Degrades gracefully when the upstream RPC is down: wallets are marked
  // errored and retried next cycle, the job never crashes.
  {
    name: 'ExchangeFlowsPoller',
    enabled: process.env.ENABLE_EXCHANGE_FLOWS !== 'false',
    intervalMs: parseInt(process.env.EXCHANGE_FLOWS_INTERVAL_MS || '60000', 10),
    startFunction: () =>
      startExchangeFlowsPoller(parseInt(process.env.EXCHANGE_FLOWS_INTERVAL_MS || '60000', 10)),
    stopFunction: stopExchangeFlowsPoller,
  },
  // Issue #760: Stale-approval and signer-liveness monitoring — per watched
  // multisig (skynet.multisig_watches, migration 166) refreshes the owner
  // set via getOwners(), scans eth_getLogs for ApproveHash /
  // ExecutionSuccess / ExecutionFailure every 60 s, tracks the open queue
  // and per-signer activity, and fires 'multisig_stale_tx' /
  // 'signer_inactive' alerts past the per-watch thresholds. Degrades
  // gracefully when the upstream RPC is down: the watch is marked errored
  // and retried next cycle, the job never crashes.
  {
    name: 'MultisigWatchPoller',
    enabled: process.env.ENABLE_MULTISIG_WATCHES !== 'false',
    intervalMs: parseInt(process.env.MULTISIG_WATCH_INTERVAL_MS || '60000', 10),
    startFunction: () =>
      startMultisigWatchPoller(parseInt(process.env.MULTISIG_WATCH_INTERVAL_MS || '60000', 10)),
    stopFunction: stopMultisigWatchPoller,
  },
  // Issue #728: Snapshot freshness watchdog — HEADs the official mainnet and
  // Apothem snapshot URLs every 30 min, alerts when a snapshot goes stale or
  // shrinks, and feeds the dashboard SnapshotFreshnessPanel via
  // skynet.snapshot_watchdog (migration 138).
  {
    name: 'SnapshotWatchdog',
    enabled: process.env.ENABLE_SNAPSHOT_WATCHDOG !== 'false',
    intervalMs: parseInt(process.env.SNAPSHOT_WATCHDOG_INTERVAL_MS || '1800000', 10),
    startFunction: () =>
      startSnapshotWatchdog(parseInt(process.env.SNAPSHOT_WATCHDOG_INTERVAL_MS || '1800000', 10)),
    stopFunction: stopSnapshotWatchdog,
  },
  // Issue #725: SSL certificate & domain expiry monitors — refreshes
  // skynet.expiry_monitors (migration 139) every 6 h and fires 30/14/7-day
  // threshold alerts. Per-monitor failures degrade gracefully (row marked
  // errored, retried next cycle); the job never crashes.
  {
    name: 'ExpiryMonitor',
    enabled: process.env.ENABLE_EXPIRY_MONITOR !== 'false',
    intervalMs: parseInt(process.env.EXPIRY_CHECK_INTERVAL_MS || String(6 * 60 * 60_000), 10),
    startFunction: startExpiryMonitor,
  },
  // Issue #761: Ecosystem frontend integrity monitoring — probes DNS records,
  // TLS cert fingerprints and page content hashes for the watched properties
  // in skynet.frontend_integrity_monitors (migration 166) every 15 min
  // (per-monitor interval_seconds cadence) and fires deduped drift alerts.
  // Per-monitor failures degrade gracefully (row marked errored, retried next
  // cycle); the job never crashes.
  {
    name: 'FrontendIntegrityMonitor',
    enabled: process.env.ENABLE_FRONTEND_INTEGRITY_MONITOR !== 'false',
    intervalMs: parseInt(process.env.FRONTEND_INTEGRITY_CHECK_INTERVAL_MS || String(15 * 60_000), 10),
    startFunction: startFrontendIntegrityMonitor,
  },
  // Issue #642: status page subscriber expiry — hourly purge of 'pending'
  // skynet.status_subscribers rows (migration 156) that were never verified
  // within their verification window.
  {
    name: 'StatusSubscriberSweeper',
    enabled: process.env.ENABLE_STATUS_SUBSCRIBER_SWEEPER !== 'false',
    intervalMs: parseInt(process.env.STATUS_SUBSCRIBER_SWEEP_INTERVAL_MS || String(60 * 60_000), 10),
    startFunction: startStatusSubscriberSweeper,
  },
  // Issue #740: Scheduled operator reports — hourly sweep generating and
  // emailing the monthly per-operator PDF digest (uptime vs SLA, rewards,
  // alerts per masternode; skynet.operator_report_subscriptions /
  // skynet.operator_reports, migration 167), with delivery retries and a
  // deduped alert once the attempt budget is exhausted.
  {
    name: 'OperatorReportScheduler',
    enabled: process.env.ENABLE_OPERATOR_REPORTS !== 'false',
    intervalMs: parseInt(process.env.OPERATOR_REPORT_SWEEP_INTERVAL_MS || String(60 * 60_000), 10),
    startFunction: startOperatorReportScheduler,
  },
  // Issue #703: Explorer/indexer freshness watchdog — probes the public
  // explorer APIs (xdcscan, blocksscan) every 5 min, records availability,
  // latency and indexed-height lag vs SkyNet's chain tip in
  // skynet.explorer_watchdog (+history, migration 140), and alerts when an
  // explorer falls behind. Feeds the dashboard ExplorerFreshnessPanel via
  // /api/v1/explorers.
  {
    name: 'ExplorerWatchdog',
    enabled: process.env.ENABLE_EXPLORER_WATCHDOG !== 'false',
    intervalMs: parseInt(process.env.EXPLORER_WATCHDOG_INTERVAL_MS || '300000', 10),
    startFunction: () =>
      startExplorerWatchdog(parseInt(process.env.EXPLORER_WATCHDOG_INTERVAL_MS || '300000', 10)),
    stopFunction: stopExplorerWatchdog,
  },
  // Issue #753: Oracle/price-feed deviation monitor — polls the configured
  // price sources (2+ per asset) every 5 min, records per-source prices in
  // skynet.price_feed_sources and per-asset deviation/depeg samples in
  // skynet.price_deviation_history (migration 162), and alerts on
  // cross-source divergence, depeg drift, and broken feeds. Served via
  // /api/v1/oracles.
  {
    name: 'OracleDeviationMonitor',
    enabled: process.env.ENABLE_PRICE_WATCH !== 'false',
    intervalMs: parseInt(process.env.PRICE_WATCH_INTERVAL_MS || '300000', 10),
    startFunction: () =>
      startOracleDeviationMonitor(parseInt(process.env.PRICE_WATCH_INTERVAL_MS || '300000', 10)),
    stopFunction: stopOracleDeviationMonitor,
  },
  // Issue #705: Client-version CVE matching — every 10 min cross-references
  // the fleet's reported client builds against the curated CVE registry,
  // maintains per-node flags in skynet.node_cve_status (migration 147), and
  // raises deduped alerts on vulnerable/exploitable builds. Feeds the
  // fleet-wide banner and per-node flag via /api/v1/clients/cves.
  {
    name: 'ClientCveMonitor',
    enabled: process.env.ENABLE_CLIENT_CVE_MONITOR !== 'false',
    intervalMs: parseInt(process.env.CLIENT_CVE_SCAN_INTERVAL_MS || '600000', 10),
    startFunction: () =>
      startClientCveMonitor(parseInt(process.env.CLIENT_CVE_SCAN_INTERVAL_MS || '600000', 10)),
    stopFunction: stopClientCveMonitor,
  },
  // Issue #727: Durable webhook delivery — sweeps due rows in
  // skynet.webhook_deliveries (migration 141) every 30 s and retries failed
  // webhook deliveries with exponential backoff until delivered or the
  // attempt budget (WEBHOOK_MAX_ATTEMPTS) is exhausted.
  {
    name: 'WebhookDeliveryQueue',
    enabled: process.env.ENABLE_WEBHOOK_QUEUE !== 'false',
    intervalMs: parseInt(process.env.WEBHOOK_SWEEP_INTERVAL_MS || '30000', 10),
    startFunction: () =>
      startWebhookDeliveryWorker(parseInt(process.env.WEBHOOK_SWEEP_INTERVAL_MS || '30000', 10)),
    stopFunction: stopWebhookDeliveryWorker,
  },
  // Issue #697: Data replication relay — tails node-health and
  // consensus-history tables into configured external sinks
  // (skynet.replication_sinks, migration 182) every 60 s with per-dataset
  // checkpoints. Delivery failures raise deduped alerts and never block
  // core monitoring; the job degrades silently until migration 182 is
  // applied.
  {
    name: 'ReplicationRelay',
    enabled: process.env.ENABLE_REPLICATION_RELAY !== 'false',
    intervalMs: parseInt(process.env.REPLICATION_RELAY_INTERVAL_MS || '60000', 10),
    startFunction: startReplicationRelay,
  },
  // Issue #697: Daily bulk historical exports — hourly sweep that generates
  // the previous UTC day's CSV snapshot per dataset
  // (skynet.export_snapshots, migration 182), mirrored to active S3 sinks.
  // Downloads via /api/v1/exports/snapshots/{id}.
  {
    name: 'HistoricalExportScheduler',
    enabled: process.env.ENABLE_HISTORICAL_EXPORTS !== 'false',
    intervalMs: parseInt(process.env.HISTORICAL_EXPORT_SWEEP_INTERVAL_MS || String(60 * 60_000), 10),
    startFunction: startHistoricalExportScheduler,
  },
  // Issue #681/#886: Metric retention lifecycle — hourly sweep rolling raw
  // node_metrics up to 1-hour aggregates (skynet.node_metrics_hourly,
  // migration 198) and exporting aged rollups to the S3 cold tier
  // (skynet.cold_tier_exports manifest). The job degrades silently until
  // migration 198 is applied; the cold export logs loudly (rather than
  // no-op'ing silently) until the cold tier is configured via
  // METRICS_COLD_TIER_*, and the sweep raises a skynet.alerts row if the
  // lifecycle stalls (#886).
  {
    name: 'MetricRetentionLifecycle',
    enabled: process.env.ENABLE_METRIC_RETENTION !== 'false',
    intervalMs: parseInt(process.env.METRICS_RETENTION_SWEEP_INTERVAL_MS || String(60 * 60_000), 10),
    startFunction: startMetricRetentionLifecycle,
  },
  // Issue #669: OFAC/sanctions screening — every 6 h cross-checks the
  // masternode coinbase/owner addresses (skynet.masternode_snapshots) and
  // fleet peer coinbases (skynet.nodes) against the curated + configured
  // sanctions lists, persists matches and run history
  // (skynet.sanctions_screening_*, migration 203), and raises a deduped
  // critical alert plus a network banner when a flagged address sits in the
  // validator set. Stale matches auto-resolve (alert resolved, banner
  // expired). The job degrades silently until migration 203 is applied.
  {
    name: 'SanctionsScreeningMonitor',
    enabled: process.env.ENABLE_SANCTIONS_SCREENING !== 'false',
    intervalMs: parseInt(process.env.SANCTIONS_SCREENING_INTERVAL_MS || String(6 * 60 * 60_000), 10),
    startFunction: () =>
      startSanctionsScreeningMonitor(parseInt(process.env.SANCTIONS_SCREENING_INTERVAL_MS || String(6 * 60 * 60_000), 10)),
    stopFunction: stopSanctionsScreeningMonitor,
  },
  // Issue #499: Blast broadcast delivery retry — sweeps failed per-node
  // broadcast deliveries (migration 209) every 60 s and retries them with
  // exponential backoff until BLAST_MAX_ATTEMPTS. Degrades silently until
  // migration 209 is applied.
  {
    name: 'BroadcastDeliveryRetry',
    enabled: process.env.ENABLE_BROADCAST_RETRY !== 'false',
    intervalMs: parseInt(process.env.BROADCAST_RETRY_INTERVAL_MS || '60000', 10),
    startFunction: startBroadcastDeliveryRetry,
  },
  // Issue #811: masternode_snapshots had zero writer anywhere in the repo —
  // every consumer (stake concentration, decentralization index, sanctions
  // screening, operator attribution, validator scoring, the consensus war
  // room, the validators/epoch-status/upgrades APIs) silently degraded to
  // empty/zero data. Polls the XDC Validator contract (lib/masternode.ts,
  // the only module that already knows how to read the live masternode set)
  // every 5 minutes and upserts one row per candidate keyed on (address,
  // epoch) — the unique constraint migration 122 added for this table.
  {
    name: 'MasternodeSnapshotCollector',
    enabled: process.env.ENABLE_MASTERNODE_SNAPSHOT_COLLECTOR !== 'false',
    intervalMs: parseInt(process.env.MASTERNODE_SNAPSHOT_INTERVAL_MS || '300000', 10),
    startFunction: () =>
      startMasternodeSnapshotCollector(parseInt(process.env.MASTERNODE_SNAPSHOT_INTERVAL_MS || '300000', 10)),
    stopFunction: stopMasternodeSnapshotCollector,
  },
  // Issue #814: recordPeerObservation() (services/peer-mesh.ts) had zero
  // callers anywhere in the codebase, so skynet.peers stayed empty forever
  // and the mesh topology graph rendered every node with 0 inbound/outbound
  // edges. Peer telemetry already arrives via the heartbeat route into
  // skynet.peer_snapshots; every 5 minutes this matches each observed
  // peer's remote_ip against skynet.nodes.node_ip to find fleet-to-fleet
  // adjacency and records those edges.
  {
    name: 'PeerMeshSync',
    enabled: process.env.ENABLE_PEER_MESH_SYNC !== 'false',
    intervalMs: parseInt(process.env.PEER_MESH_SYNC_INTERVAL_MS || '300000', 10),
    startFunction: () =>
      startPeerMeshSync(parseInt(process.env.PEER_MESH_SYNC_INTERVAL_MS || '300000', 10)),
    stopFunction: stopPeerMeshSync,
  },
  // Issues #1140/#1162/#1169: consensus-event alert rules (penalty, timeout
  // rate, quorum margin, gap streak, chain halt, missed seals). DEFAULT OFF.
  {
    name: 'ConsensusAlerts',
    enabled: process.env.JOB_CONSENSUS_ALERTS_ENABLED === 'true',
    intervalMs: parseInt(process.env.JOB_CONSENSUS_ALERTS_INTERVAL_MS || '60000', 10),
    startFunction: startConsensusAlerts,
  },
  // Issue #1158: hard-fork activation countdown alerts. DEFAULT OFF.
  {
    name: 'UpgradeCountdown',
    enabled: process.env.JOB_UPGRADE_COUNTDOWN_ENABLED === 'true',
    intervalMs: parseInt(process.env.JOB_UPGRADE_COUNTDOWN_INTERVAL_MS || '300000', 10),
    startFunction: startUpgradeCountdown,
  },
  // Issue #1159: per-masternode-address watchlist alerts. DEFAULT OFF.
  {
    name: 'WatchlistAlerts',
    enabled: process.env.JOB_WATCHLIST_ALERTS_ENABLED === 'true',
    intervalMs: parseInt(process.env.JOB_WATCHLIST_ALERTS_INTERVAL_MS || '300000', 10),
    startFunction: startWatchlistAlerts,
  },
  // Issue #1192: chain_id-keyed XDPoS masternode snapshots + BAL presence. DEFAULT OFF.
  {
    name: 'ChainMasternodeSnapshot',
    enabled: process.env.JOB_CHAIN_MASTERNODE_SNAPSHOT_ENABLED === 'true',
    intervalMs: parseInt(process.env.JOB_CHAIN_MASTERNODE_SNAPSHOT_INTERVAL_MS || '300000', 10),
    startFunction: startChainMasternodeSnapshot,
  },
  {
    name: 'BalPresence',
    enabled: process.env.JOB_BAL_PRESENCE_ENABLED === 'true',
    intervalMs: parseInt(process.env.JOB_BAL_PRESENCE_INTERVAL_MS || '60000', 10),
    startFunction: startBalPresence,
  },
  // Issue #1206: per-chain TPS record scanner. DEFAULT OFF.
  {
    name: 'TpsRecords',
    enabled: process.env.JOB_TPS_RECORDS_ENABLED === 'true',
    intervalMs: parseInt(process.env.JOB_TPS_RECORDS_INTERVAL_MS || '60000', 10),
    startFunction: startTpsRecords,
  },
  // Issue #1161: Expo push receipt checks. DEFAULT OFF.
  {
    name: 'PushReceipts',
    enabled: process.env.JOB_PUSH_RECEIPTS_ENABLED === 'true',
    intervalMs: parseInt(process.env.JOB_PUSH_RECEIPTS_INTERVAL_MS || String(15 * 60_000), 10),
    startFunction: startPushReceipts,
  },
  // Issues #1170/#1179-#1184: host-health alerts. DEFAULT OFF.
  {
    name: 'HostAlerts',
    enabled: process.env.JOB_HOST_ALERTS_ENABLED === 'true',
    intervalMs: parseInt(process.env.JOB_HOST_ALERTS_INTERVAL_MS || '60000', 10),
    startFunction: startHostAlerts,
  },
  // Issue #1132: discv4 peer census crawler. DEFAULT OFF.
  {
    name: 'P2pCrawler',
    enabled: process.env.JOB_P2P_CRAWLER_ENABLED === 'true',
    intervalMs: parseInt(process.env.JOB_P2P_CRAWLER_INTERVAL_MS || '3600000', 10),
    startFunction: startP2pCrawler,
  },
  // Issue #1096: default-off twins of the /api/cron/* routes (block above).
  // Issue #1154: archive nodes silent for N days (never deletes). DEFAULT OFF.
  {
    name: 'NodeArchive',
    enabled: process.env.JOB_NODE_ARCHIVE_ENABLED === 'true',
    intervalMs: parseInt(process.env.JOB_NODE_ARCHIVE_INTERVAL_MS || String(60 * 60_000), 10),
    startFunction: () => {
      scheduleJob(
        'NodeArchive',
        async () => {
          const { archiveStaleNodes } = await import('@/lib/node-archive');
          await archiveStaleNodes();
        },
        {
          intervalMs: parseInt(process.env.JOB_NODE_ARCHIVE_INTERVAL_MS || String(60 * 60_000), 10),
          initialDelayMs: 10 * 60_000,
        }
      );
    },
  },
  // Issue #1150: poll GitHub for new XDC client releases and alert once per
  // release. DEFAULT OFF; stops on HTTP 403/429 and retries next tick.
  {
    name: 'ClientReleases',
    enabled: process.env.JOB_CLIENT_RELEASES_ENABLED === 'true',
    intervalMs: parseInt(process.env.JOB_CLIENT_RELEASES_INTERVAL_MS || String(6 * 60 * 60_000), 10),
    startFunction: () => {
      scheduleJob(
        'ClientReleases',
        async () => {
          const { runClientReleaseCheck } = await import('@/lib/client-releases');
          await runClientReleaseCheck();
        },
        {
          intervalMs: parseInt(process.env.JOB_CLIENT_RELEASES_INTERVAL_MS || String(6 * 60 * 60_000), 10),
          initialDelayMs: 5 * 60_000,
        }
      );
    },
  },
  ...cronTwinJobs,
];

const WORKER_HEARTBEAT_INTERVAL_MS = 30_000;
let workerHeartbeatTimer: NodeJS.Timeout | null = null;

function getRunningJobCount(): number {
  return getJobStatus().filter((j) => j.running).length;
}

async function recordWorkerHeartbeat(state: 'running' | 'stopped'): Promise<boolean> {
  try {
    await recordSelfMetric(SELF_METRIC.WORKER_HEARTBEAT, getRunningJobCount(), {
      state,
      pid: process.pid,
      timestamp: new Date().toISOString(),
    });
    return true;
  } catch {
    // self-monitoring must never break jobs
    return false;
  }
}

function startWorkerHeartbeat(): void {
  if (workerHeartbeatTimer) return;
  void recordWorkerHeartbeat('running');
  workerHeartbeatTimer = setInterval(() => {
    void recordWorkerHeartbeat('running');
  }, WORKER_HEARTBEAT_INTERVAL_MS);
  workerHeartbeatTimer.unref?.();
}

function stopWorkerHeartbeat(): void {
  if (workerHeartbeatTimer) {
    clearInterval(workerHeartbeatTimer);
    workerHeartbeatTimer = null;
  }
}

/**
 * Initialize and start all enabled background jobs
 */
export function startBackgroundJobs(): void {
  logger.info('Initializing background jobs...');

  for (const job of jobs) {
    if (job.enabled) {
      try {
        logger.info(`Starting background job: ${job.name}`);
        job.startFunction();
        // #375 — record actual execution state (the job monitor tracks runs,
        // failures and watchdog heartbeats from here on).
        markJobStarted(job.name, job.intervalMs);
        logger.info(`Background job started: ${job.name}`);
      } catch (error: any) {
        logger.error(`Failed to start background job: ${job.name}`, {
          message: error?.message ?? String(error),
          code: error?.code,
        });
      }
    } else {
      logger.info(`Background job disabled: ${job.name}`);
    }
  }

  startWorkerHeartbeat();
  logger.info('Background jobs initialization complete');
}

/**
 * Stop all background jobs gracefully.
 *
 * #375 — previously this only logged; no interval was ever cleared. Now each
 * job's module-level stop function runs and all job-monitor-managed timers
 * are cleared.
 */
export async function stopBackgroundJobs(): Promise<void> {
  logger.info('Stopping background jobs...');

  for (const job of jobs) {
    if (!job.stopFunction) continue;
    try {
      job.stopFunction();
    } catch (error: any) {
      logger.error(`Failed to stop background job: ${job.name}`, {
        message: error?.message ?? String(error),
        code: error?.code,
      });
    }
    markJobStopped(job.name);
  }

  stopAllManagedJobs();
  stopWorkerHeartbeat();
  const heartbeatPersisted = await recordWorkerHeartbeat('stopped');
  if (!heartbeatPersisted) {
    logger.warn('Worker shutdown heartbeat could not be persisted');
  }
  logger.info('Background jobs stopped');
}

export interface JobStatus {
  name: string;
  enabled: boolean;
  /** True only while the job's timers are actually live (#375). */
  running: boolean;
  lastRunAt: string | null;
  lastSuccessAt: string | null;
  lastFailureAt: string | null;
  consecutiveFailures: number;
  lastError: string | null;
}

/**
 * Get status of all background jobs.
 *
 * #375 — previously this echoed configuration state (`running = enabled`).
 * It now reports actual execution state from the job monitor.
 */
export function getJobStatus(): JobStatus[] {
  return jobs.map(job => {
    const state = getJobState(job.name);
    return {
      name: job.name,
      enabled: job.enabled,
      running: state?.running ?? false,
      lastRunAt: state?.lastRunAt ?? null,
      lastSuccessAt: state?.lastSuccessAt ?? null,
      lastFailureAt: state?.lastFailureAt ?? null,
      consecutiveFailures: state?.consecutiveFailures ?? 0,
      lastError: state?.lastError ?? null,
    };
  });
}
