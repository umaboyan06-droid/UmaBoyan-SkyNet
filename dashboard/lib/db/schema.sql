-- dashboard/lib/db/schema.sql
--
-- Regenerated from a migration-built local SkyNet database (skynet schema)
-- using the canonical pg_dump flags:
--   pg_dump -U skynet -d skynet --schema-only --no-owner --no-privileges --schema=skynet
--
-- Migration status at regeneration (read-only check): 207 applied, 0 pending;
-- latest applied migration: 303_stats_nodes_fresh_head.
-- Regenerate after any schema-changing migration:
--   1. Build/apply migrations on a clean DB: npm run db:migrate
--   2. Dump: npm run schema:dump (or equivalent pg_dump with the flags above)
--   3. Keep this header accurate; remove pg_dump 16+ \restrict/\unrestrict lines if present.
--
-- db:init:legacy loads this file directly for emergency recovery only; the
-- canonical migration path is `npm run db:migrate`.
--
--
-- PostgreSQL database dump
--


-- Dumped from database version 16.14
-- Dumped by pg_dump version 16.14

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

--
-- Name: skynet; Type: SCHEMA; Schema: -; Owner: -
--

CREATE SCHEMA skynet;


--
-- Name: cleanup_old_metrics(); Type: FUNCTION; Schema: skynet; Owner: -
--

CREATE FUNCTION skynet.cleanup_old_metrics() RETURNS TABLE(metrics_deleted bigint, peers_deleted bigint, incidents_archived bigint)
    LANGUAGE plpgsql
    AS $$
DECLARE
  v_metrics_deleted    BIGINT;
  v_peers_deleted      BIGINT;
  v_incidents_archived BIGINT;
  v_stats_blocks_deleted BIGINT;
BEGIN
  -- Delete node_metrics older than 90 days
  DELETE FROM skynet.node_metrics
  WHERE collected_at < NOW() - INTERVAL '90 days';
  GET DIAGNOSTICS v_metrics_deleted = ROW_COUNT;

  -- Delete peer_snapshots older than 30 days
  DELETE FROM skynet.peer_snapshots
  WHERE collected_at < NOW() - INTERVAL '30 days';
  GET DIAGNOSTICS v_peers_deleted = ROW_COUNT;

  -- Resolve incidents older than 180 days.
  -- NOTE: skynet.incidents.status is constrained to (active, acknowledged, resolved).
  -- 'archived' is not a valid value, so long-lived incidents are marked 'resolved'.
  UPDATE skynet.incidents
  SET status = 'resolved'
  WHERE status NOT IN ('resolved')
    AND detected_at < NOW() - INTERVAL '180 days';
  GET DIAGNOSTICS v_incidents_archived = ROW_COUNT;

  -- Delete stats_blocks older than 7 days (036). All readers (v_stats_network,
  -- v_stats_charts) filter to <= 1 day; the table previously grew unbounded.
  DELETE FROM skynet.stats_blocks
  WHERE first_seen_at < NOW() - INTERVAL '7 days';
  GET DIAGNOSTICS v_stats_blocks_deleted = ROW_COUNT;

  -- Log the operation, including the stats_blocks purge count (115).
  INSERT INTO skynet.maintenance_log
    (operation, metrics_deleted, peers_deleted, incidents_archived, stats_blocks_deleted)
  VALUES
    ('cleanup_old_metrics', v_metrics_deleted, v_peers_deleted, v_incidents_archived, v_stats_blocks_deleted);

  RETURN QUERY SELECT v_metrics_deleted, v_peers_deleted, v_incidents_archived;
END;
$$;


--
-- Name: FUNCTION cleanup_old_metrics(); Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON FUNCTION skynet.cleanup_old_metrics() IS 'Retention policy: node_metrics 90 d, peer_snapshots 30 d, incidents archived after 180 d,
stats_blocks 7 d (036). Called daily by the Node.js background-jobs scheduler
(services/background-jobs.ts).';


--
-- Name: rollup_node_metrics_1h(interval); Type: FUNCTION; Schema: skynet; Owner: -
--

CREATE FUNCTION skynet.rollup_node_metrics_1h(p_older_than interval DEFAULT '24:00:00'::interval) RETURNS bigint
    LANGUAGE plpgsql
    AS $$
DECLARE
  v_rows BIGINT;
  v_since TIMESTAMPTZ;
BEGIN
  -- Lower bound: only re-aggregate buckets at or after the newest one already
  -- rolled up (minus one hour of overlap, so a partially-filled boundary bucket
  -- is recomputed and the ON CONFLICT upsert corrects it).
  --
  -- Without this the GROUP BY scanned every row older than p_older_than on
  -- EVERY hourly run — 34.4M rows and growing ~6.5M/day. It crossed
  -- DB_STATEMENT_TIMEOUT (30s) and then could not recover: each failure let
  -- the backlog grow, making the next attempt more expensive. Observed stalled
  -- from 2026-07-31 to 2026-08-03 with 'canceling statement due to statement
  -- timeout' every hour.
  --
  -- COALESCE to the table minimum on an empty warm tier so a fresh install
  -- still performs its initial full rollup.
  SELECT COALESCE(MAX(bucket) - INTERVAL '1 hour',
                  (SELECT MIN(collected_at) FROM skynet.node_metrics))
    INTO v_since
    FROM skynet.node_metrics_hourly;

  INSERT INTO skynet.node_metrics_hourly (
    node_id, bucket, sample_count,
    avg_block_height, max_block_height,
    avg_sync_percent,
    avg_peer_count, min_peer_count, max_peer_count,
    avg_cpu_percent, max_cpu_percent,
    avg_memory_percent, max_memory_percent,
    avg_disk_percent, max_disk_percent,
    avg_rpc_latency_ms, max_rpc_latency_ms,
    avg_tps,
    avg_chain_data_size, avg_database_size,
    avg_disk_read_bps, avg_disk_write_bps, avg_disk_iops,
    avg_net_rx_bps, avg_net_tx_bps
  )
  SELECT
    s.node_id,
    s.bucket,
    s.sample_count,
    s.avg_block_height,
    s.max_block_height,
    s.avg_sync_percent,
    s.avg_peer_count,
    s.min_peer_count,
    s.max_peer_count,
    s.avg_cpu_percent,
    s.max_cpu_percent,
    s.avg_memory_percent,
    s.max_memory_percent,
    s.avg_disk_percent,
    s.max_disk_percent,
    s.avg_rpc_latency_ms,
    s.max_rpc_latency_ms,
    s.avg_tps,
    s.avg_chain_data_size,
    s.avg_database_size,
    s.avg_disk_read_bps,
    s.avg_disk_write_bps,
    s.avg_disk_iops,
    s.avg_net_rx_bps,
    s.avg_net_tx_bps
  FROM (
    SELECT
      node_id,
      date_trunc('hour', collected_at) AS bucket,
      COUNT(*)::INT AS sample_count,
      AVG(block_height)::BIGINT AS avg_block_height,
      MAX(block_height) AS max_block_height,
      AVG(sync_percent) AS avg_sync_percent,
      AVG(peer_count) AS avg_peer_count,
      MIN(peer_count) AS min_peer_count,
      MAX(peer_count) AS max_peer_count,
      AVG(cpu_percent) AS avg_cpu_percent,
      MAX(cpu_percent) AS max_cpu_percent,
      AVG(memory_percent) AS avg_memory_percent,
      MAX(memory_percent) AS max_memory_percent,
      AVG(disk_percent) AS avg_disk_percent,
      MAX(disk_percent) AS max_disk_percent,
      AVG(rpc_latency_ms) AS avg_rpc_latency_ms,
      MAX(rpc_latency_ms) AS max_rpc_latency_ms,
      AVG(tps) AS avg_tps,
      AVG(chain_data_size)::BIGINT AS avg_chain_data_size,
      AVG(database_size)::BIGINT AS avg_database_size,
      AVG(disk_read_bps) AS avg_disk_read_bps,
      AVG(disk_write_bps) AS avg_disk_write_bps,
      AVG(disk_iops) AS avg_disk_iops,
      AVG(net_rx_bps) AS avg_net_rx_bps,
      AVG(net_tx_bps) AS avg_net_tx_bps,
      MAX(collected_at) AS last_sample_at
    FROM skynet.node_metrics
    WHERE collected_at < date_trunc('hour', NOW()) - p_older_than
      AND collected_at >= v_since
    GROUP BY node_id, date_trunc('hour', collected_at)
  ) s
  LEFT JOIN skynet.node_metrics_hourly h
    ON h.node_id = s.node_id AND h.bucket = s.bucket
  WHERE h.bucket IS NULL OR s.last_sample_at > h.rolled_up_at
  ON CONFLICT (node_id, bucket) DO UPDATE SET
    sample_count       = EXCLUDED.sample_count,
    avg_block_height   = EXCLUDED.avg_block_height,
    max_block_height   = EXCLUDED.max_block_height,
    avg_sync_percent   = EXCLUDED.avg_sync_percent,
    avg_peer_count     = EXCLUDED.avg_peer_count,
    min_peer_count     = EXCLUDED.min_peer_count,
    max_peer_count     = EXCLUDED.max_peer_count,
    avg_cpu_percent    = EXCLUDED.avg_cpu_percent,
    max_cpu_percent    = EXCLUDED.max_cpu_percent,
    avg_memory_percent = EXCLUDED.avg_memory_percent,
    max_memory_percent = EXCLUDED.max_memory_percent,
    avg_disk_percent   = EXCLUDED.avg_disk_percent,
    max_disk_percent   = EXCLUDED.max_disk_percent,
    avg_rpc_latency_ms = EXCLUDED.avg_rpc_latency_ms,
    max_rpc_latency_ms = EXCLUDED.max_rpc_latency_ms,
    avg_tps            = EXCLUDED.avg_tps,
    avg_chain_data_size = EXCLUDED.avg_chain_data_size,
    avg_database_size  = EXCLUDED.avg_database_size,
    avg_disk_read_bps  = EXCLUDED.avg_disk_read_bps,
    avg_disk_write_bps = EXCLUDED.avg_disk_write_bps,
    avg_disk_iops      = EXCLUDED.avg_disk_iops,
    avg_net_rx_bps     = EXCLUDED.avg_net_rx_bps,
    avg_net_tx_bps     = EXCLUDED.avg_net_tx_bps,
    rolled_up_at       = NOW();

  GET DIAGNOSTICS v_rows = ROW_COUNT;
  RETURN v_rows;
END;
$$;


--
-- Name: FUNCTION rollup_node_metrics_1h(p_older_than interval); Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON FUNCTION skynet.rollup_node_metrics_1h(p_older_than interval) IS 'Issue #681 rollup policy: aggregates raw node_metrics older than the given interval into skynet.node_metrics_hourly. Incremental and idempotent. Called hourly by the MetricRetentionLifecycle job /api/cron/metric-retention.';


--
-- Name: update_updated_at_column(); Type: FUNCTION; Schema: skynet; Owner: -
--

CREATE FUNCTION skynet.update_updated_at_column() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$;


SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: admin_audit_log; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.admin_audit_log (
    id bigint NOT NULL,
    org_id uuid,
    actor text NOT NULL,
    action character varying(64) NOT NULL,
    target_type character varying(32) NOT NULL,
    target_id text DEFAULT ''::text NOT NULL,
    detail jsonb DEFAULT '{}'::jsonb NOT NULL,
    ip_address text DEFAULT ''::text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE admin_audit_log; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.admin_audit_log IS 'Issue #680: append-only audit trail of privileged administrative actions';


--
-- Name: admin_audit_log_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.admin_audit_log_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: admin_audit_log_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.admin_audit_log_id_seq OWNED BY skynet.admin_audit_log.id;


--
-- Name: alert_channels; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.alert_channels (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    name character varying(100) NOT NULL,
    channel_type character varying(20) NOT NULL,
    config jsonb DEFAULT '{}'::jsonb NOT NULL,
    is_active boolean DEFAULT true,
    created_at timestamp with time zone DEFAULT now(),
    updated_at timestamp with time zone DEFAULT now(),
    min_severity character varying(10) DEFAULT 'info'::character varying NOT NULL,
    consecutive_failures integer DEFAULT 0 NOT NULL,
    last_error text,
    last_failure_at timestamp with time zone,
    paused_at timestamp with time zone,
    CONSTRAINT alert_channels_channel_type_check CHECK (((channel_type)::text = ANY ((ARRAY['telegram'::character varying, 'email'::character varying, 'webhook'::character varying, 'slack'::character varying, 'discord'::character varying, 'pagerduty'::character varying, 'opsgenie'::character varying, 'oncall_schedule'::character varying, 'push'::character varying])::text[]))),
    CONSTRAINT alert_channels_min_severity_check CHECK (((min_severity)::text = ANY ((ARRAY['critical'::character varying, 'warning'::character varying, 'info'::character varying])::text[])))
);


--
-- Name: alert_cluster_members; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.alert_cluster_members (
    id bigint NOT NULL,
    cluster_id bigint NOT NULL,
    alert_id bigint NOT NULL,
    node_id uuid,
    node_name character varying(200),
    rule_type character varying(50),
    severity character varying(10),
    origin_score double precision,
    origin_reasons jsonb DEFAULT '[]'::jsonb NOT NULL,
    added_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: alert_cluster_members_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.alert_cluster_members_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: alert_cluster_members_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.alert_cluster_members_id_seq OWNED BY skynet.alert_cluster_members.id;


--
-- Name: alert_clusters; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.alert_clusters (
    id bigint NOT NULL,
    cluster_key character varying(300) NOT NULL,
    title character varying(300) NOT NULL,
    status character varying(20) DEFAULT 'active'::character varying NOT NULL,
    severity character varying(10) DEFAULT 'warning'::character varying NOT NULL,
    rule_types text[] DEFAULT '{}'::text[] NOT NULL,
    started_at timestamp with time zone DEFAULT now() NOT NULL,
    last_alert_at timestamp with time zone DEFAULT now() NOT NULL,
    resolved_at timestamp with time zone,
    notified_at timestamp with time zone,
    confirmed_origin_node_id uuid,
    feedback_outcome character varying(20),
    feedback_by character varying(100),
    feedback_at timestamp with time zone,
    metadata jsonb DEFAULT '{}'::jsonb NOT NULL,
    CONSTRAINT alert_clusters_feedback_outcome_check CHECK (((feedback_outcome)::text = ANY ((ARRAY['confirmed'::character varying, 'false_positive'::character varying])::text[]))),
    CONSTRAINT alert_clusters_severity_check CHECK (((severity)::text = ANY ((ARRAY['critical'::character varying, 'warning'::character varying, 'info'::character varying])::text[]))),
    CONSTRAINT alert_clusters_status_check CHECK (((status)::text = ANY ((ARRAY['active'::character varying, 'acknowledged'::character varying, 'resolved'::character varying])::text[])))
);


--
-- Name: alert_clusters_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.alert_clusters_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: alert_clusters_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.alert_clusters_id_seq OWNED BY skynet.alert_clusters.id;


--
-- Name: alert_condition_states; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.alert_condition_states (
    fingerprint text NOT NULL,
    rule_id text NOT NULL,
    condition_type text NOT NULL,
    node_key text,
    state text DEFAULT 'pending'::text NOT NULL,
    first_breached_at timestamp with time zone DEFAULT now() NOT NULL,
    state_changed_at timestamp with time zone DEFAULT now() NOT NULL,
    last_value double precision,
    flap_count integer DEFAULT 0 NOT NULL,
    flap_window_started_at timestamp with time zone,
    suppressed_until timestamp with time zone,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT alert_condition_states_state_check CHECK ((state = ANY (ARRAY['pending'::text, 'firing'::text, 'ok'::text])))
);


--
-- Name: TABLE alert_condition_states; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.alert_condition_states IS '#668 per-fingerprint alert condition state machine (pending/firing/ok) with flap counters; drives hysteresis, minimum time-in-state and flap suppression';


--
-- Name: alert_escalations; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.alert_escalations (
    id integer NOT NULL,
    severity character varying(10) NOT NULL,
    channel_types text[] DEFAULT '{}'::text[] NOT NULL,
    escalate_after_minutes integer DEFAULT 5 NOT NULL,
    repeat_minutes integer DEFAULT 30 NOT NULL,
    max_escalations integer DEFAULT 5 NOT NULL,
    is_active boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone DEFAULT now(),
    updated_at timestamp with time zone DEFAULT now(),
    CONSTRAINT alert_escalations_severity_check CHECK (((severity)::text = ANY ((ARRAY['critical'::character varying, 'warning'::character varying, 'info'::character varying])::text[])))
);


--
-- Name: alert_escalations_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.alert_escalations_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: alert_escalations_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.alert_escalations_id_seq OWNED BY skynet.alert_escalations.id;


--
-- Name: alert_history; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.alert_history (
    id bigint NOT NULL,
    rule_id integer,
    node_id uuid,
    incident_id bigint,
    channels_notified text[],
    message text,
    sent_at timestamp with time zone DEFAULT now()
);


--
-- Name: alert_history_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.alert_history_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: alert_history_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.alert_history_id_seq OWNED BY skynet.alert_history.id;


--
-- Name: alert_investigations; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.alert_investigations (
    id bigint NOT NULL,
    alert_id bigint NOT NULL,
    status character varying(12) DEFAULT 'completed'::character varying NOT NULL,
    probable_cause text,
    confidence character varying(10) DEFAULT 'low'::character varying NOT NULL,
    evidence jsonb DEFAULT '[]'::jsonb NOT NULL,
    report text DEFAULT ''::text NOT NULL,
    triggered_by character varying(10) DEFAULT 'auto'::character varying NOT NULL,
    error text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT alert_investigations_confidence_check CHECK (((confidence)::text = ANY ((ARRAY['low'::character varying, 'medium'::character varying, 'high'::character varying])::text[]))),
    CONSTRAINT alert_investigations_status_check CHECK (((status)::text = ANY ((ARRAY['completed'::character varying, 'failed'::character varying])::text[]))),
    CONSTRAINT alert_investigations_triggered_by_check CHECK (((triggered_by)::text = ANY ((ARRAY['auto'::character varying, 'manual'::character varying])::text[])))
);


--
-- Name: alert_investigations_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.alert_investigations_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: alert_investigations_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.alert_investigations_id_seq OWNED BY skynet.alert_investigations.id;


--
-- Name: alert_rule_channels; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.alert_rule_channels (
    rule_id integer NOT NULL,
    channel_id uuid NOT NULL
);


--
-- Name: alert_rules; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.alert_rules (
    id integer NOT NULL,
    node_id uuid,
    type character varying(50),
    condition jsonb,
    channels jsonb,
    is_active boolean DEFAULT true,
    cooldown_minutes integer DEFAULT 30,
    last_triggered_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now(),
    name character varying(100),
    description text,
    condition_type character varying(50),
    threshold_value numeric(10,2),
    duration_minutes integer DEFAULT 5,
    severity character varying(10) DEFAULT 'warning'::character varying,
    updated_at timestamp with time zone DEFAULT now(),
    restore_threshold_value double precision,
    min_breach_minutes integer DEFAULT 0 NOT NULL,
    expression jsonb,
    group_by text[] DEFAULT '{}'::text[] NOT NULL,
    for_duration_minutes integer DEFAULT 0 NOT NULL,
    config_slug text,
    config_version text,
    runbook_url text,
    CONSTRAINT alert_rules_condition_type_check CHECK (((condition_type)::text = ANY ((ARRAY['block_divergence'::character varying, 'bridge_invariant'::character varying, 'chain_tip_stale'::character varying, 'client_outdated'::character varying, 'clock_skew'::character varying, 'composite'::character varying, 'contract_event'::character varying, 'cpu_usage'::character varying, 'disk_usage'::character varying, 'dormancy_wake'::character varying, 'exchange_reserve'::character varying, 'gap_block_streak'::character varying, 'memory_usage'::character varying, 'missed_seal_rate'::character varying, 'missed_seal_streak'::character varying, 'multisig_stale_tx'::character varying, 'node_offline'::character varying, 'peer_count'::character varying, 'penalty_applied'::character varying, 'privileged_op'::character varying, 'quorum_margin'::character varying, 'reorg_depth'::character varying, 'reward_shortfall'::character varying, 'round_timeout_rate'::character varying, 'signer_inactive'::character varying, 'slashing_risk'::character varying, 'stale_client_version'::character varying, 'stall_risk'::character varying, 'sync_behind'::character varying, 'sync_stall'::character varying, 'treasury_config_drift'::character varying, 'treasury_outflow'::character varying, 'upgrade_countdown'::character varying, 'watchlist_event'::character varying, 'whale_flow'::character varying])::text[])))
);


--
-- Name: COLUMN alert_rules.restore_threshold_value; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.alert_rules.restore_threshold_value IS '#668 hysteresis: firing alert resolves only when the value crosses this restore threshold; NULL = same as threshold_value';


--
-- Name: COLUMN alert_rules.min_breach_minutes; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.alert_rules.min_breach_minutes IS '#668 minimum time-in-state: a breach must hold this long before the alert fires; 0 = fire immediately';


--
-- Name: COLUMN alert_rules.expression; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.alert_rules.expression IS '#640 composite rules: boolean AND/OR/NOT tree over sample-based leaf conditions; required when condition_type = composite';


--
-- Name: COLUMN alert_rules.group_by; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.alert_rules.group_by IS '#640 per-tag multi-alerts: group breaching nodes by these attributes (tag, role, location_country, network, client_type) and fire one alert per group; {} = per-node';


--
-- Name: COLUMN alert_rules.for_duration_minutes; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.alert_rules.for_duration_minutes IS '#640 the breach must hold this long before firing; engine uses max(min_breach_minutes, for_duration_minutes)';


--
-- Name: COLUMN alert_rules.config_slug; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.alert_rules.config_slug IS '#682 monitoring-as-code: slug of the config-file rule this row was synced from; NULL = managed via UI/API';


--
-- Name: COLUMN alert_rules.config_version; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.alert_rules.config_version IS '#682 monitoring-as-code: content hash of the config set that last synced this row (drift detection)';


--
-- Name: alert_rules_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.alert_rules_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: alert_rules_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.alert_rules_id_seq OWNED BY skynet.alert_rules.id;


--
-- Name: alert_silences; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.alert_silences (
    id bigint NOT NULL,
    matchers jsonb NOT NULL,
    starts_at timestamp with time zone NOT NULL,
    ends_at timestamp with time zone NOT NULL,
    reason text DEFAULT ''::text NOT NULL,
    created_by character varying(100) DEFAULT 'api'::character varying NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT alert_silences_valid_window CHECK ((ends_at > starts_at))
);


--
-- Name: alert_silences_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.alert_silences_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: alert_silences_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.alert_silences_id_seq OWNED BY skynet.alert_silences.id;


--
-- Name: alert_templates; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.alert_templates (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    channel_id uuid NOT NULL,
    rule_id integer,
    firing_body text NOT NULL,
    resolved_body text NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT alert_templates_firing_body_check CHECK ((char_length(firing_body) <= 2000)),
    CONSTRAINT alert_templates_resolved_body_check CHECK ((char_length(resolved_body) <= 2000))
);


--
-- Name: alert_tx_simulations; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.alert_tx_simulations (
    id bigint NOT NULL,
    alert_id bigint NOT NULL,
    tx_hash character varying(66) NOT NULL,
    chain_id integer DEFAULT 50 NOT NULL,
    status character varying(12) DEFAULT 'completed'::character varying NOT NULL,
    result jsonb DEFAULT '{}'::jsonb NOT NULL,
    summary text DEFAULT ''::text NOT NULL,
    duration_ms integer,
    triggered_by character varying(10) DEFAULT 'auto'::character varying NOT NULL,
    error text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT alert_tx_simulations_status_check CHECK (((status)::text = ANY ((ARRAY['completed'::character varying, 'unavailable'::character varying, 'failed'::character varying])::text[]))),
    CONSTRAINT alert_tx_simulations_triggered_by_check CHECK (((triggered_by)::text = ANY ((ARRAY['auto'::character varying, 'manual'::character varying])::text[])))
);


--
-- Name: alert_tx_simulations_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.alert_tx_simulations_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: alert_tx_simulations_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.alert_tx_simulations_id_seq OWNED BY skynet.alert_tx_simulations.id;


--
-- Name: alerts; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.alerts (
    id bigint NOT NULL,
    rule_id integer,
    node_id uuid,
    node_name character varying(160),
    severity character varying(20) DEFAULT 'warning'::character varying NOT NULL,
    title text NOT NULL,
    message text,
    status character varying(20) DEFAULT 'active'::character varying NOT NULL,
    fingerprint text,
    triggered_at timestamp with time zone DEFAULT now(),
    resolved_at timestamp with time zone,
    acknowledged_at timestamp with time zone,
    acknowledged_by text,
    created_at timestamp with time zone DEFAULT now(),
    rule_type character varying(50),
    escalated_at timestamp with time zone,
    escalation_count integer DEFAULT 0 NOT NULL,
    CONSTRAINT alerts_severity_check CHECK (((severity)::text = ANY ((ARRAY['critical'::character varying, 'warning'::character varying, 'info'::character varying])::text[]))),
    CONSTRAINT alerts_status_check CHECK (((status)::text = ANY ((ARRAY['active'::character varying, 'acknowledged'::character varying, 'resolved'::character varying])::text[])))
);


--
-- Name: alerts_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.alerts_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: alerts_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.alerts_id_seq OWNED BY skynet.alerts.id;


--
-- Name: api_keys; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.api_keys (
    id integer NOT NULL,
    key character varying(72),
    node_id uuid,
    name character varying(100),
    permissions text[] DEFAULT '{heartbeat,metrics,notifications}'::text[],
    is_active boolean DEFAULT true,
    created_at timestamp with time zone DEFAULT now(),
    last_used_at timestamp with time zone,
    rate_limit_rpm integer DEFAULT 60,
    requests_this_min integer DEFAULT 0,
    rate_window_start timestamp with time zone DEFAULT now(),
    ws_channels text[],
    key_hash character varying(64),
    signing_secret text,
    require_signature boolean DEFAULT false NOT NULL
);


--
-- Name: COLUMN api_keys.ws_channels; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.api_keys.ws_channels IS 'WS channel ACL (#503): channels this key may subscribe to on the WebSocket feed (nodes, blocks, metrics, incidents, peers, health). NULL or empty = no WS access.';


--
-- Name: api_keys_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.api_keys_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: api_keys_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.api_keys_id_seq OWNED BY skynet.api_keys.id;


--
-- Name: api_usage_events; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.api_usage_events (
    id bigint NOT NULL,
    ts timestamp with time zone DEFAULT now() NOT NULL,
    key_label text NOT NULL,
    endpoint text NOT NULL,
    method text NOT NULL,
    status_code integer NOT NULL,
    ok boolean DEFAULT true NOT NULL,
    latency_ms integer
);


--
-- Name: TABLE api_usage_events; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.api_usage_events IS 'Issue #670: per-key API usage metering events with key-label attribution';


--
-- Name: api_usage_events_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.api_usage_events_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: api_usage_events_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.api_usage_events_id_seq OWNED BY skynet.api_usage_events.id;


--
-- Name: audit_log; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.audit_log (
    id bigint NOT NULL,
    actor text NOT NULL,
    action text NOT NULL,
    target_type text,
    target_id text,
    target_name text,
    metadata jsonb,
    ip_address text,
    user_agent text,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: audit_log_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.audit_log_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: audit_log_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.audit_log_id_seq OWNED BY skynet.audit_log.id;


--
-- Name: banned_peers; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.banned_peers (
    id integer NOT NULL,
    enode text NOT NULL,
    remote_ip character varying(45),
    reason character varying(200),
    banned_at timestamp with time zone DEFAULT now(),
    banned_by character varying(100) DEFAULT 'auto'::character varying
);


--
-- Name: banned_peers_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.banned_peers_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: banned_peers_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.banned_peers_id_seq OWNED BY skynet.banned_peers.id;


--
-- Name: block_bal_presence; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.block_bal_presence (
    chain_id integer NOT NULL,
    block_number bigint NOT NULL,
    has_bal boolean NOT NULL,
    bal_hash text,
    observed_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: block_divergence_events; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.block_divergence_events (
    id bigint NOT NULL,
    block_height bigint NOT NULL,
    node_a_id uuid NOT NULL,
    node_a_hash text NOT NULL,
    node_b_id uuid NOT NULL,
    node_b_hash text NOT NULL,
    detected_at timestamp with time zone DEFAULT now() NOT NULL,
    resolved_at timestamp with time zone
);


--
-- Name: block_divergence_events_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.block_divergence_events_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: block_divergence_events_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.block_divergence_events_id_seq OWNED BY skynet.block_divergence_events.id;


--
-- Name: block_propagation; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.block_propagation (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    node_id uuid NOT NULL,
    chain_id integer NOT NULL,
    block_number bigint NOT NULL,
    block_hash character varying(66) NOT NULL,
    sealed_at timestamp with time zone NOT NULL,
    received_at timestamp with time zone DEFAULT now() NOT NULL,
    propagation_ms integer NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT block_propagation_propagation_ms_check CHECK ((propagation_ms >= 0))
);


--
-- Name: TABLE block_propagation; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.block_propagation IS 'Per-node block-seal-to-import latency (issue #750)';


--
-- Name: COLUMN block_propagation.node_id; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.block_propagation.node_id IS 'Node that imported the block (skynet.nodes)';


--
-- Name: COLUMN block_propagation.sealed_at; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.block_propagation.sealed_at IS 'Block timestamp reported by the node (seal time)';


--
-- Name: COLUMN block_propagation.received_at; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.block_propagation.received_at IS 'Server wall-clock time when the node reported the block';


--
-- Name: COLUMN block_propagation.propagation_ms; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.block_propagation.propagation_ms IS 'received_at - sealed_at in ms, clamped >= 0';


--
-- Name: bootnodes; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.bootnodes (
    id bigint NOT NULL,
    enode text NOT NULL,
    network character varying(50) DEFAULT 'mainnet'::character varying NOT NULL,
    client_type character varying(50),
    ip text,
    port integer,
    source_node_id uuid,
    is_active boolean DEFAULT true NOT NULL,
    last_seen timestamp with time zone DEFAULT now() NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE bootnodes; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.bootnodes IS 'Bootnode enodes reported by SkyOne fleet agents, upserted on (enode, network). Freshness enforced at read time via last_seen.';


--
-- Name: bootnodes_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.bootnodes_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: bootnodes_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.bootnodes_id_seq OWNED BY skynet.bootnodes.id;


--
-- Name: bridge_watches; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.bridge_watches (
    id bigint NOT NULL,
    label character varying(120) NOT NULL,
    asset character varying(40) NOT NULL,
    lock_chain_id integer DEFAULT 50 NOT NULL,
    lock_address character varying(42) NOT NULL,
    lock_calldata character varying(10) NOT NULL,
    mint_chain_id integer DEFAULT 50 NOT NULL,
    mint_address character varying(42) NOT NULL,
    mint_calldata character varying(10) DEFAULT '0x18160ddd'::character varying NOT NULL,
    tolerance_pct numeric(7,4) DEFAULT 0 NOT NULL,
    severity character varying(20) DEFAULT 'critical'::character varying NOT NULL,
    is_active boolean DEFAULT true NOT NULL,
    last_locked numeric(78,0),
    last_minted numeric(78,0),
    last_ratio double precision,
    last_checked_at timestamp with time zone,
    last_error text,
    consecutive_failures integer DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT bridge_watches_lock_address_check CHECK (((lock_address)::text ~ '^0x[0-9a-fA-F]{40}$'::text)),
    CONSTRAINT bridge_watches_lock_calldata_check CHECK (((lock_calldata)::text ~ '^0x[0-9a-fA-F]{8}$'::text)),
    CONSTRAINT bridge_watches_mint_address_check CHECK (((mint_address)::text ~ '^0x[0-9a-fA-F]{40}$'::text)),
    CONSTRAINT bridge_watches_mint_calldata_check CHECK (((mint_calldata)::text ~ '^0x[0-9a-fA-F]{8}$'::text)),
    CONSTRAINT bridge_watches_severity_check CHECK (((severity)::text = ANY ((ARRAY['critical'::character varying, 'warning'::character varying, 'info'::character varying])::text[]))),
    CONSTRAINT bridge_watches_tolerance_check CHECK (((tolerance_pct >= (0)::numeric) AND (tolerance_pct <= (100)::numeric)))
);


--
-- Name: bridge_watches_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.bridge_watches_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: bridge_watches_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.bridge_watches_id_seq OWNED BY skynet.bridge_watches.id;


--
-- Name: broadcast_deliveries; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.broadcast_deliveries (
    id bigint NOT NULL,
    broadcast_id integer NOT NULL,
    node_id uuid NOT NULL,
    channel_type character varying(20) NOT NULL,
    status character varying(10) DEFAULT 'pending'::character varying NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    last_error text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT broadcast_deliveries_status_check CHECK (((status)::text = ANY ((ARRAY['pending'::character varying, 'sent'::character varying, 'failed'::character varying, 'acked'::character varying])::text[])))
);


--
-- Name: broadcast_deliveries_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.broadcast_deliveries_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: broadcast_deliveries_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.broadcast_deliveries_id_seq OWNED BY skynet.broadcast_deliveries.id;


--
-- Name: broadcasts; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.broadcasts (
    id integer NOT NULL,
    title character varying(200) NOT NULL,
    body text NOT NULL,
    severity character varying(20) DEFAULT 'info'::character varying NOT NULL,
    link character varying(500),
    starts_at timestamp with time zone DEFAULT now() NOT NULL,
    ends_at timestamp with time zone,
    created_by character varying(200),
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    sent_at timestamp with time zone,
    CONSTRAINT broadcasts_severity_check CHECK (((severity)::text = ANY ((ARRAY['info'::character varying, 'warning'::character varying, 'critical'::character varying])::text[]))),
    CONSTRAINT broadcasts_window_check CHECK (((ends_at IS NULL) OR (ends_at > starts_at)))
);


--
-- Name: broadcasts_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.broadcasts_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: broadcasts_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.broadcasts_id_seq OWNED BY skynet.broadcasts.id;


--
-- Name: censorship_events; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.censorship_events (
    id bigint NOT NULL,
    masternode character varying(42) NOT NULL,
    block_number bigint NOT NULL,
    event_type character varying(20) NOT NULL,
    tx_hash character varying(66) DEFAULT ''::character varying NOT NULL,
    severity character varying(10) DEFAULT 'warning'::character varying NOT NULL,
    details jsonb DEFAULT '{}'::jsonb NOT NULL,
    detected_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT censorship_events_event_type_check CHECK (((event_type)::text = ANY ((ARRAY['ordering_deviation'::character varying, 'self_insertion'::character varying, 'censorship'::character varying])::text[]))),
    CONSTRAINT censorship_events_severity_check CHECK (((severity)::text = ANY ((ARRAY['critical'::character varying, 'warning'::character varying, 'info'::character varying])::text[])))
);


--
-- Name: TABLE censorship_events; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.censorship_events IS 'Tx-ordering fairness + proposer censorship evidence per masternode (issue #739)';


--
-- Name: COLUMN censorship_events.masternode; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.censorship_events.masternode IS 'Block proposer the evidence is attributed to (lowercase 0x form)';


--
-- Name: COLUMN censorship_events.event_type; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.censorship_events.event_type IS 'ordering_deviation | self_insertion | censorship';


--
-- Name: COLUMN censorship_events.tx_hash; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.censorship_events.tx_hash IS 'Offending/skipped transaction hash, empty string for block-level events';


--
-- Name: COLUMN censorship_events.details; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.censorship_events.details IS 'Detector evidence payload (inversions, fairness score, skip counts, …)';


--
-- Name: censorship_events_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.censorship_events_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: censorship_events_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.censorship_events_id_seq OWNED BY skynet.censorship_events.id;


--
-- Name: chain_blocks; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.chain_blocks (
    chain_id integer NOT NULL,
    number bigint NOT NULL,
    hash text NOT NULL,
    parent_hash text NOT NULL,
    "timestamp" timestamp with time zone,
    miner text,
    tx_count integer DEFAULT 0 NOT NULL,
    gas_used numeric(78,0),
    indexed_at timestamp with time zone DEFAULT now() NOT NULL,
    size_bytes integer
);


--
-- Name: TABLE chain_blocks; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.chain_blocks IS 'Canonical XDC blocks indexed by the ChainIndexer job; rows above a reorg fork point are deleted and re-indexed (#679)';


--
-- Name: chain_indexer_contracts; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.chain_indexer_contracts (
    id integer NOT NULL,
    chain_id integer NOT NULL,
    address text NOT NULL,
    name text NOT NULL,
    events jsonb DEFAULT '[]'::jsonb NOT NULL,
    is_active boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE chain_indexer_contracts; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.chain_indexer_contracts IS 'Contracts whose logs the chain indexer stores and ABI-decodes; events is a JSONB array of {name, signature, inputs:[{name,type,indexed}]} (#679)';


--
-- Name: chain_indexer_contracts_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.chain_indexer_contracts_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: chain_indexer_contracts_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.chain_indexer_contracts_id_seq OWNED BY skynet.chain_indexer_contracts.id;


--
-- Name: chain_indexer_state; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.chain_indexer_state (
    chain_id integer NOT NULL,
    last_indexed_block bigint DEFAULT '-1'::integer NOT NULL,
    last_indexed_hash text,
    chain_tip bigint,
    status text DEFAULT 'idle'::text NOT NULL,
    last_error text,
    consecutive_failures integer DEFAULT 0 NOT NULL,
    last_run_at timestamp with time zone,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE chain_indexer_state; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.chain_indexer_state IS 'Per-chain indexer cursor, chain tip and health; written by the ChainIndexer job, read by /api/v1/chain/indexer/status (#679)';


--
-- Name: chain_logs; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.chain_logs (
    chain_id integer NOT NULL,
    tx_hash text NOT NULL,
    log_index integer NOT NULL,
    block_number bigint NOT NULL,
    address text NOT NULL,
    topic0 text,
    topic1 text,
    topic2 text,
    topic3 text,
    data text,
    event_name text,
    decoded jsonb,
    indexed_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE chain_logs; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.chain_logs IS 'Logs emitted by registered contracts; event_name/decoded are populated when topic0 matches a registered ABI event signature (#679)';


--
-- Name: chain_reorg_events; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.chain_reorg_events (
    id bigint NOT NULL,
    chain_id integer NOT NULL,
    detected_at timestamp with time zone DEFAULT now() NOT NULL,
    depth integer NOT NULL,
    fork_block bigint NOT NULL,
    old_head_hash text,
    new_head_hash text,
    dropped_hashes jsonb DEFAULT '[]'::jsonb NOT NULL,
    node_ids jsonb DEFAULT '[]'::jsonb NOT NULL,
    source text NOT NULL,
    CONSTRAINT chain_reorg_events_depth_check CHECK ((depth >= 1)),
    CONSTRAINT chain_reorg_events_source_check CHECK ((source = ANY (ARRAY['indexer'::text, 'divergence'::text])))
);


--
-- Name: chain_reorg_events_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.chain_reorg_events_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: chain_reorg_events_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.chain_reorg_events_id_seq OWNED BY skynet.chain_reorg_events.id;


--
-- Name: chain_tip; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.chain_tip (
    chain_id integer NOT NULL,
    number bigint NOT NULL,
    hash text,
    block_ts timestamp with time zone,
    block_period_ms double precision,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE chain_tip; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.chain_tip IS 'One advance-only row per chain: latest observed block tip for chains that do not persist per-block stats_blocks rows (lib/chains.ts persistBlocks=false). Feeds v_stats_network.blocks_fresh/avg_block_time_ms and the chain-tip route so liveness/tip-age stay correct. Upserted by upsertEthstatsNode; bounded to one row per chain.';


--
-- Name: chain_transactions; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.chain_transactions (
    chain_id integer NOT NULL,
    hash text NOT NULL,
    block_number bigint NOT NULL,
    from_address text,
    to_address text,
    value numeric(78,0),
    gas numeric(78,0),
    method_id text,
    indexed_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE chain_transactions; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.chain_transactions IS 'Transactions of indexed canonical blocks; value in wei, method_id the 4-byte selector (#679)';


--
-- Name: chain_usage_rollups; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.chain_usage_rollups (
    chain_id integer NOT NULL,
    period text NOT NULL,
    period_start date NOT NULL,
    active_addresses bigint DEFAULT 0 NOT NULL,
    new_addresses bigint DEFAULT 0 NOT NULL,
    tx_count bigint DEFAULT 0 NOT NULL,
    computed_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT chain_usage_rollups_period_check CHECK ((period = ANY (ARRAY['day'::text, 'week'::text, 'month'::text])))
);


--
-- Name: TABLE chain_usage_rollups; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.chain_usage_rollups IS 'Daily/weekly/monthly active- and new-address rollups recomputed from indexed chain data by the ChainUsageRollups job, read by /api/v1/chain/usage (#671)';


--
-- Name: client_diversity_snapshots; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.client_diversity_snapshots (
    snapshot_date date NOT NULL,
    chain_id integer DEFAULT '-1'::integer NOT NULL,
    client_key text NOT NULL,
    client_name text NOT NULL,
    node_count integer NOT NULL,
    share_pct numeric(5,1) NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT client_diversity_snapshots_node_count_check CHECK ((node_count >= 0)),
    CONSTRAINT client_diversity_snapshots_share_pct_check CHECK (((share_pct >= (0)::numeric) AND (share_pct <= (100)::numeric)))
);


--
-- Name: client_releases; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.client_releases (
    client text NOT NULL,
    repo text NOT NULL,
    latest_tag text NOT NULL,
    published_at timestamp with time zone,
    prerelease boolean DEFAULT false NOT NULL,
    etag text,
    notified_tag text,
    checked_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: client_version_snapshots; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.client_version_snapshots (
    id bigint NOT NULL,
    snapshot_day date DEFAULT CURRENT_DATE NOT NULL,
    snapshot_at timestamp with time zone DEFAULT now() NOT NULL,
    chain_id bigint NOT NULL,
    client_key text NOT NULL,
    version text NOT NULL,
    node_count integer DEFAULT 0 NOT NULL,
    source text DEFAULT 'agent'::text NOT NULL,
    CONSTRAINT client_version_snapshots_source_check CHECK ((source = ANY (ARRAY['agent'::text, 'ethstats'::text, 'census'::text])))
);


--
-- Name: client_version_snapshots_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.client_version_snapshots_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: client_version_snapshots_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.client_version_snapshots_id_seq OWNED BY skynet.client_version_snapshots.id;


--
-- Name: cold_tier_exports; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.cold_tier_exports (
    id bigint NOT NULL,
    tier character varying(20) DEFAULT 's3'::character varying NOT NULL,
    bucket_name character varying(255) NOT NULL,
    object_key text NOT NULL,
    range_start timestamp with time zone NOT NULL,
    range_end timestamp with time zone NOT NULL,
    row_count bigint NOT NULL,
    byte_size bigint NOT NULL,
    sha256 character(64) NOT NULL,
    status character varying(20) DEFAULT 'exported'::character varying NOT NULL,
    exported_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT cold_tier_exports_status_check CHECK (((status)::text = 'exported'::text))
);


--
-- Name: TABLE cold_tier_exports; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.cold_tier_exports IS 'Issue #681 cold tier: manifest of node_metrics_hourly ranges exported to S3-compatible object storage. The read path resolves cold data through this ledger; retention deletes only exported ranges.';


--
-- Name: cold_tier_exports_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.cold_tier_exports_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: cold_tier_exports_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.cold_tier_exports_id_seq OWNED BY skynet.cold_tier_exports.id;


--
-- Name: command_queue; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.command_queue (
    id integer NOT NULL,
    node_id uuid,
    command character varying(50) NOT NULL,
    params jsonb DEFAULT '{}'::jsonb,
    status character varying(20) DEFAULT 'pending'::character varying,
    created_at timestamp with time zone DEFAULT now(),
    sent_at timestamp with time zone,
    completed_at timestamp with time zone,
    result jsonb,
    acknowledged_at timestamp with time zone,
    acknowledged_by character varying(100),
    source character varying(50) DEFAULT 'manual'::character varying,
    upgrade_plan_id integer,
    error_message text
);


--
-- Name: command_queue_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.command_queue_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: command_queue_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.command_queue_id_seq OWNED BY skynet.command_queue.id;


--
-- Name: community_nodes; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.community_nodes (
    id integer NOT NULL,
    ip character varying(45) NOT NULL,
    node_name character varying(128),
    client_type character varying(32),
    chain_id integer NOT NULL,
    block_number bigint DEFAULT 0,
    peer_count integer DEFAULT 0,
    version character varying(64),
    last_report timestamp with time zone DEFAULT now()
);


--
-- Name: community_nodes_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.community_nodes_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: community_nodes_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.community_nodes_id_seq OWNED BY skynet.community_nodes.id;


--
-- Name: compliance_log; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.compliance_log (
    id bigint NOT NULL,
    actor text NOT NULL,
    action text NOT NULL,
    resource_type text,
    resource_id text,
    details jsonb,
    ip_address text,
    user_agent text,
    logged_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: compliance_log_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.compliance_log_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: compliance_log_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.compliance_log_id_seq OWNED BY skynet.compliance_log.id;


--
-- Name: consensus_health; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.consensus_health (
    id bigint NOT NULL,
    health_score integer NOT NULL,
    participation_percent real,
    qc_validity_percent real,
    gap_rate_percent real,
    active_validators integer,
    total_validators integer,
    epoch_number integer,
    block_number bigint,
    details jsonb DEFAULT '{}'::jsonb,
    calculated_at timestamp with time zone DEFAULT now(),
    CONSTRAINT consensus_health_health_score_check CHECK (((health_score >= 0) AND (health_score <= 100)))
);


--
-- Name: consensus_health_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.consensus_health_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: consensus_health_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.consensus_health_id_seq OWNED BY skynet.consensus_health.id;


--
-- Name: consensus_health_scores; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.consensus_health_scores (
    id integer NOT NULL,
    network_id character varying(50) NOT NULL,
    overall_score integer NOT NULL,
    epoch_participation_score integer NOT NULL,
    vote_propagation_score integer NOT NULL,
    masternode_stability_score integer NOT NULL,
    details jsonb DEFAULT '{}'::jsonb NOT NULL,
    recorded_at timestamp with time zone DEFAULT now(),
    created_at timestamp with time zone DEFAULT now(),
    CONSTRAINT consensus_health_scores_overall_score_check CHECK (((overall_score >= 0) AND (overall_score <= 100)))
);


--
-- Name: TABLE consensus_health_scores; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.consensus_health_scores IS 'Stores XDPoS 2.0 consensus health scores over time';


--
-- Name: consensus_health_scores_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.consensus_health_scores_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: consensus_health_scores_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.consensus_health_scores_id_seq OWNED BY skynet.consensus_health_scores.id;


--
-- Name: consensus_metrics; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.consensus_metrics (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    network_id character varying(50) DEFAULT 'mainnet'::character varying NOT NULL,
    epoch integer NOT NULL,
    round integer,
    metrics jsonb DEFAULT '{}'::jsonb NOT NULL,
    recorded_at timestamp with time zone DEFAULT now()
);


--
-- Name: TABLE consensus_metrics; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.consensus_metrics IS 'Stores consensus-level metrics for health calculation';


--
-- Name: container_health; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.container_health (
    node_id uuid NOT NULL,
    container_name character varying(120) DEFAULT 'xdc-node'::character varying NOT NULL,
    health_status character varying(20) DEFAULT 'unknown'::character varying NOT NULL,
    previous_status character varying(20),
    fail_streak integer DEFAULT 0 NOT NULL,
    checked_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT container_health_status_check CHECK (((health_status)::text = ANY ((ARRAY['healthy'::character varying, 'unhealthy'::character varying, 'starting'::character varying, 'unknown'::character varying])::text[])))
);


--
-- Name: TABLE container_health; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.container_health IS 'Latest container health state per node, written by the health checker service (Issue #364)';


--
-- Name: contract_watches; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.contract_watches (
    id bigint NOT NULL,
    address character varying(42) NOT NULL,
    topic0 character varying(66) NOT NULL,
    event_signature character varying(200),
    label character varying(120) NOT NULL,
    chain_id integer DEFAULT 50 NOT NULL,
    severity character varying(20) DEFAULT 'warning'::character varying NOT NULL,
    is_active boolean DEFAULT true NOT NULL,
    last_checked_block bigint,
    last_match_at timestamp with time zone,
    last_error text,
    consecutive_failures integer DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT contract_watches_address_check CHECK (((address)::text ~ '^0x[0-9a-fA-F]{40}$'::text)),
    CONSTRAINT contract_watches_severity_check CHECK (((severity)::text = ANY ((ARRAY['critical'::character varying, 'warning'::character varying, 'info'::character varying])::text[]))),
    CONSTRAINT contract_watches_topic0_check CHECK (((topic0)::text ~ '^0x[0-9a-fA-F]{64}$'::text))
);


--
-- Name: contract_watches_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.contract_watches_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: contract_watches_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.contract_watches_id_seq OWNED BY skynet.contract_watches.id;


--
-- Name: db_size_history; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.db_size_history (
    id bigint NOT NULL,
    node_id uuid NOT NULL,
    total_size bigint,
    chaindata_size bigint,
    ancient_size bigint,
    recorded_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: db_size_history_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.db_size_history_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: db_size_history_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.db_size_history_id_seq OWNED BY skynet.db_size_history.id;


--
-- Name: decentralization_snapshots; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.decentralization_snapshots (
    id bigint NOT NULL,
    snapshot_day date NOT NULL,
    snapshot_at timestamp with time zone DEFAULT now() NOT NULL,
    masternode_count integer,
    total_stake_xdc numeric(40,2),
    nakamoto_coefficient integer,
    supermajority_coefficient integer,
    stake_gini real,
    geo_hhi real,
    geo_top_country character varying(5),
    geo_top_country_share real,
    asn_hhi real,
    top_asn character varying(50),
    top_asn_share real,
    client_count integer,
    dominant_client character varying(50),
    dominant_client_share real,
    censorship_score integer,
    peers_counted integer,
    nodes_counted integer
);


--
-- Name: decentralization_snapshots_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.decentralization_snapshots_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: decentralization_snapshots_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.decentralization_snapshots_id_seq OWNED BY skynet.decentralization_snapshots.id;


--
-- Name: developer_activity_snapshots; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.developer_activity_snapshots (
    id bigint NOT NULL,
    snapshot_day date NOT NULL,
    snapshot_at timestamp with time zone DEFAULT now() NOT NULL,
    org character varying(100) NOT NULL,
    commits integer DEFAULT 0 NOT NULL,
    active_developers integer DEFAULT 0 NOT NULL,
    repos_tracked integer DEFAULT 0 NOT NULL,
    repos_active integer DEFAULT 0 NOT NULL
);


--
-- Name: developer_activity_snapshots_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.developer_activity_snapshots_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: developer_activity_snapshots_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.developer_activity_snapshots_id_seq OWNED BY skynet.developer_activity_snapshots.id;


--
-- Name: divergence_events; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.divergence_events (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    block_number bigint NOT NULL,
    severity character varying(20) NOT NULL,
    affected_clients text[] NOT NULL,
    expected_hash character varying(66),
    divergent_hashes jsonb DEFAULT '{}'::jsonb NOT NULL,
    detected_at timestamp with time zone DEFAULT now() NOT NULL,
    resolved_at timestamp with time zone,
    resolution_notes text,
    created_at timestamp with time zone DEFAULT now(),
    CONSTRAINT divergence_events_severity_check CHECK (((severity)::text = ANY ((ARRAY['critical'::character varying, 'warning'::character varying, 'info'::character varying])::text[])))
);


--
-- Name: TABLE divergence_events; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.divergence_events IS 'Stores network consensus fork detection events';


--
-- Name: COLUMN divergence_events.block_number; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.divergence_events.block_number IS 'Block number where divergence was detected';


--
-- Name: COLUMN divergence_events.severity; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.divergence_events.severity IS 'Alert severity: critical, warning, or info';


--
-- Name: COLUMN divergence_events.expected_hash; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.divergence_events.expected_hash IS 'Hash reported by majority of nodes';


--
-- Name: COLUMN divergence_events.divergent_hashes; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.divergence_events.divergent_hashes IS 'JSON map of hash to endpoint names reporting that hash';


--
-- Name: dormancy_watches; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.dormancy_watches (
    id bigint NOT NULL,
    address character varying(42) NOT NULL,
    label character varying(120) NOT NULL,
    chain_id integer DEFAULT 50 NOT NULL,
    dormant_after_days integer DEFAULT 90 NOT NULL,
    min_amount_wei numeric(78,0) DEFAULT 0 NOT NULL,
    severity character varying(20) DEFAULT 'warning'::character varying NOT NULL,
    is_active boolean DEFAULT true NOT NULL,
    last_active_block bigint,
    last_active_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT dormancy_watches_address_check CHECK (((address)::text ~ '^0x[0-9a-fA-F]{40}$'::text)),
    CONSTRAINT dormancy_watches_dormant_after_days_check CHECK ((dormant_after_days > 0)),
    CONSTRAINT dormancy_watches_min_amount_check CHECK ((min_amount_wei >= (0)::numeric)),
    CONSTRAINT dormancy_watches_severity_check CHECK (((severity)::text = ANY ((ARRAY['critical'::character varying, 'warning'::character varying, 'info'::character varying])::text[])))
);


--
-- Name: TABLE dormancy_watches; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.dormancy_watches IS 'Addresses watched for dormant-wallet wakes: the first observed send baselines last_active_*, a later send after >= dormant_after_days of silence fires a dormancy_wake alert (#676)';


--
-- Name: dormancy_watches_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.dormancy_watches_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: dormancy_watches_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.dormancy_watches_id_seq OWNED BY skynet.dormancy_watches.id;


--
-- Name: equivocation_events; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.equivocation_events (
    id bigint NOT NULL,
    masternode character varying(42) NOT NULL,
    block_number bigint NOT NULL,
    round_number integer,
    block_hash_a character varying(66) NOT NULL,
    block_hash_b character varying(66) NOT NULL,
    severity character varying(10) DEFAULT 'critical'::character varying NOT NULL,
    detected_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT equivocation_events_severity_check CHECK (((severity)::text = ANY ((ARRAY['critical'::character varying, 'warning'::character varying, 'info'::character varying])::text[])))
);


--
-- Name: TABLE equivocation_events; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.equivocation_events IS 'Duplicate-signing (equivocation) evidence per masternode (issue #736)';


--
-- Name: COLUMN equivocation_events.masternode; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.equivocation_events.masternode IS 'Producer that sealed both conflicting blocks (lowercase 0x form)';


--
-- Name: COLUMN equivocation_events.block_hash_a; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.equivocation_events.block_hash_a IS 'First conflicting block hash (pair stored in sorted order)';


--
-- Name: COLUMN equivocation_events.block_hash_b; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.equivocation_events.block_hash_b IS 'Second conflicting block hash';


--
-- Name: equivocation_events_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.equivocation_events_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: equivocation_events_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.equivocation_events_id_seq OWNED BY skynet.equivocation_events.id;


--
-- Name: error_events; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.error_events (
    id bigint NOT NULL,
    group_id bigint NOT NULL,
    fingerprint text NOT NULL,
    level text DEFAULT 'error'::text NOT NULL,
    message text NOT NULL,
    stack text,
    url text,
    release text,
    environment text,
    context jsonb DEFAULT '{}'::jsonb NOT NULL,
    occurred_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT error_events_level_check CHECK ((level = ANY (ARRAY['fatal'::text, 'error'::text, 'warning'::text, 'info'::text])))
);


--
-- Name: TABLE error_events; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.error_events IS 'Issue #692: individual error occurrences rolled up into skynet.error_groups by fingerprint';


--
-- Name: error_events_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.error_events_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: error_events_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.error_events_id_seq OWNED BY skynet.error_events.id;


--
-- Name: error_groups; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.error_groups (
    id bigint NOT NULL,
    fingerprint text NOT NULL,
    title text NOT NULL,
    message text NOT NULL,
    culprit text,
    level text DEFAULT 'error'::text NOT NULL,
    source text DEFAULT 'dashboard-rum'::text NOT NULL,
    status text DEFAULT 'open'::text NOT NULL,
    event_count integer DEFAULT 0 NOT NULL,
    first_seen_at timestamp with time zone DEFAULT now() NOT NULL,
    last_seen_at timestamp with time zone DEFAULT now() NOT NULL,
    resolved_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT error_groups_level_check CHECK ((level = ANY (ARRAY['fatal'::text, 'error'::text, 'warning'::text, 'info'::text]))),
    CONSTRAINT error_groups_status_check CHECK ((status = ANY (ARRAY['open'::text, 'resolved'::text, 'ignored'::text])))
);


--
-- Name: TABLE error_groups; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.error_groups IS 'Issue #692: error groups keyed by fingerprint (normalized message + top stack frame + page path); status open/resolved/ignored, regressions re-open resolved groups';


--
-- Name: error_groups_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.error_groups_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: error_groups_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.error_groups_id_seq OWNED BY skynet.error_groups.id;


--
-- Name: event_annotations; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.event_annotations (
    id integer NOT NULL,
    network character varying(20) DEFAULT 'mainnet'::character varying NOT NULL,
    annotation_type character varying(30) NOT NULL,
    title character varying(200) NOT NULL,
    description text,
    occurred_at timestamp with time zone NOT NULL,
    source character varying(50) DEFAULT 'manual'::character varying NOT NULL,
    metadata jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_by character varying(100),
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT event_annotations_annotation_type_check CHECK (((annotation_type)::text = ANY ((ARRAY['release'::character varying, 'upgrade'::character varying, 'config_change'::character varying, 'auto_remediation'::character varying, 'incident'::character varying])::text[])))
);


--
-- Name: event_annotations_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.event_annotations_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: event_annotations_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.event_annotations_id_seq OWNED BY skynet.event_annotations.id;


--
-- Name: event_subscriptions; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.event_subscriptions (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    name character varying(100) NOT NULL,
    url text NOT NULL,
    secret text,
    event_types text[] NOT NULL,
    filters jsonb DEFAULT '{}'::jsonb NOT NULL,
    is_active boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    last_matched_at timestamp with time zone,
    consecutive_failures integer DEFAULT 0 NOT NULL,
    last_error text,
    last_failure_at timestamp with time zone,
    paused_at timestamp with time zone
);


--
-- Name: exchange_flow_state; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.exchange_flow_state (
    chain_id integer NOT NULL,
    last_scanned_block bigint,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE exchange_flow_state; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.exchange_flow_state IS 'Per-chain block-scan cursor shared by the whale-flow and dormancy scanners; NULL until the first cycle baselines at the chain tip (#676)';


--
-- Name: exchange_reserve_snapshots; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.exchange_reserve_snapshots (
    id bigint NOT NULL,
    wallet_id bigint NOT NULL,
    chain_id integer NOT NULL,
    balance_wei numeric(78,0) NOT NULL,
    block_number bigint,
    taken_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE exchange_reserve_snapshots; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.exchange_reserve_snapshots IS 'Per-poll balance history for watched exchange wallets; the reserve time series behind /api/v1/exchange-flows (#676)';


--
-- Name: exchange_reserve_snapshots_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.exchange_reserve_snapshots_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: exchange_reserve_snapshots_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.exchange_reserve_snapshots_id_seq OWNED BY skynet.exchange_reserve_snapshots.id;


--
-- Name: exchange_wallets; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.exchange_wallets (
    id bigint NOT NULL,
    address character varying(42) NOT NULL,
    label character varying(120) NOT NULL,
    exchange character varying(60) NOT NULL,
    chain_id integer DEFAULT 50 NOT NULL,
    reserve_drop_threshold_pct numeric(7,4) DEFAULT 0 NOT NULL,
    whale_threshold_wei numeric(78,0) DEFAULT 0 NOT NULL,
    severity character varying(20) DEFAULT 'warning'::character varying NOT NULL,
    is_active boolean DEFAULT true NOT NULL,
    last_balance_wei numeric(78,0),
    last_balance_at timestamp with time zone,
    last_checked_block bigint,
    last_error text,
    consecutive_failures integer DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT exchange_wallets_address_check CHECK (((address)::text ~ '^0x[0-9a-fA-F]{40}$'::text)),
    CONSTRAINT exchange_wallets_reserve_drop_threshold_check CHECK (((reserve_drop_threshold_pct >= (0)::numeric) AND (reserve_drop_threshold_pct <= (100)::numeric))),
    CONSTRAINT exchange_wallets_severity_check CHECK (((severity)::text = ANY ((ARRAY['critical'::character varying, 'warning'::character varying, 'info'::character varying])::text[]))),
    CONSTRAINT exchange_wallets_whale_threshold_check CHECK ((whale_threshold_wei >= (0)::numeric))
);


--
-- Name: TABLE exchange_wallets; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.exchange_wallets IS 'Labeled exchange hot/cold wallets monitored for reserve drops and whale flows; reserve_drop_threshold_pct 0 disables reserve alerts, whale_threshold_wei 0 uses the chain-wide default (#676)';


--
-- Name: exchange_wallets_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.exchange_wallets_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: exchange_wallets_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.exchange_wallets_id_seq OWNED BY skynet.exchange_wallets.id;


--
-- Name: expiry_monitors; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.expiry_monitors (
    id bigint NOT NULL,
    kind text NOT NULL,
    target text NOT NULL,
    port integer DEFAULT 443 NOT NULL,
    label text NOT NULL,
    chain_id integer,
    is_active boolean DEFAULT true NOT NULL,
    expires_at timestamp with time zone,
    issuer text,
    subject text,
    last_checked_at timestamp with time zone,
    last_error text,
    consecutive_failures integer DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT expiry_monitors_kind_check CHECK ((kind = ANY (ARRAY['tls'::text, 'domain'::text])))
);


--
-- Name: TABLE expiry_monitors; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.expiry_monitors IS 'Issue #725: TLS certificate and domain registration expiry monitors, refreshed by the ExpiryMonitor background job';


--
-- Name: expiry_monitors_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.expiry_monitors_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: expiry_monitors_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.expiry_monitors_id_seq OWNED BY skynet.expiry_monitors.id;


--
-- Name: exploit_bot_findings; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.exploit_bot_findings (
    id bigint NOT NULL,
    bot_id character varying(64) NOT NULL,
    subject character varying(96) NOT NULL,
    severity character varying(10) DEFAULT 'warning'::character varying NOT NULL,
    confidence integer DEFAULT 0 NOT NULL,
    window_start_block bigint NOT NULL,
    window_end_block bigint NOT NULL,
    tx_hashes jsonb DEFAULT '[]'::jsonb NOT NULL,
    details jsonb DEFAULT '{}'::jsonb NOT NULL,
    detected_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT exploit_bot_findings_confidence_check CHECK (((confidence >= 0) AND (confidence <= 100))),
    CONSTRAINT exploit_bot_findings_severity_check CHECK (((severity)::text = ANY ((ARRAY['critical'::character varying, 'warning'::character varying])::text[])))
);


--
-- Name: TABLE exploit_bot_findings; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.exploit_bot_findings IS 'Findings emitted by the stateful multi-block exploit-pattern bots (issue #664)';


--
-- Name: COLUMN exploit_bot_findings.confidence; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.exploit_bot_findings.confidence IS 'Heuristic confidence 0-100 composed from pattern signals';


--
-- Name: COLUMN exploit_bot_findings.tx_hashes; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.exploit_bot_findings.tx_hashes IS 'Evidence transactions observed inside the triggering window';


--
-- Name: COLUMN exploit_bot_findings.details; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.exploit_bot_findings.details IS 'Bot-specific evidence payload (cumulative value, block spread, counterparties, …)';


--
-- Name: exploit_bot_findings_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.exploit_bot_findings_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: exploit_bot_findings_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.exploit_bot_findings_id_seq OWNED BY skynet.exploit_bot_findings.id;


--
-- Name: exploit_bot_states; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.exploit_bot_states (
    bot_id character varying(64) NOT NULL,
    subject character varying(96) NOT NULL,
    state jsonb DEFAULT '{}'::jsonb NOT NULL,
    last_block bigint,
    last_triggered_block bigint,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE exploit_bot_states; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.exploit_bot_states IS 'Serialized sliding-window state of the multi-block exploit-pattern bots (issue #664)';


--
-- Name: COLUMN exploit_bot_states.bot_id; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.exploit_bot_states.bot_id IS 'Framework bot identifier (e.g. multi_block_drain)';


--
-- Name: COLUMN exploit_bot_states.subject; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.exploit_bot_states.subject IS 'Tracked subject key: lowercase 0x address or from->to pair key';


--
-- Name: COLUMN exploit_bot_states.state; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.exploit_bot_states.state IS 'Serializable BotSubjectState: status + per-block stats window + trigger bookkeeping';


--
-- Name: explorer_head_checks; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.explorer_head_checks (
    explorer text NOT NULL,
    reference_height bigint,
    explorer_hash text,
    reference_hash text,
    status text DEFAULT 'unknown'::text NOT NULL,
    latency_ms integer,
    checked_at timestamp with time zone,
    last_error text,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE explorer_head_checks; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.explorer_head_checks IS 'Canonical-head cross-validation state of public XDC explorers vs SkyNet reference RPC; polled by the ExplorerIntegrityMonitor job (#683)';


--
-- Name: explorer_integrity_runs; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.explorer_integrity_runs (
    id bigint NOT NULL,
    explorer text NOT NULL,
    window_from bigint,
    window_to bigint,
    sampled integer DEFAULT 0 NOT NULL,
    mismatches integer DEFAULT 0 NOT NULL,
    status text DEFAULT 'skipped'::text NOT NULL,
    details jsonb,
    checked_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE explorer_integrity_runs; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.explorer_integrity_runs IS 'Indexed-data integrity audit runs: deterministic block samples re-fetched from explorer and reference RPC and compared (#683)';


--
-- Name: explorer_integrity_runs_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.explorer_integrity_runs_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: explorer_integrity_runs_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.explorer_integrity_runs_id_seq OWNED BY skynet.explorer_integrity_runs.id;


--
-- Name: explorer_watchdog; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.explorer_watchdog (
    explorer text NOT NULL,
    url text NOT NULL,
    reachable boolean,
    latency_ms integer,
    latest_block bigint,
    chain_tip bigint,
    lag_blocks bigint,
    status text DEFAULT 'unknown'::text NOT NULL,
    checked_at timestamp with time zone,
    last_error text,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE explorer_watchdog; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.explorer_watchdog IS 'Freshness/lag state of public XDC explorers; polled by the ExplorerWatchdog job (#703)';


--
-- Name: explorer_watchdog_history; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.explorer_watchdog_history (
    id bigint NOT NULL,
    explorer text NOT NULL,
    reachable boolean,
    latency_ms integer,
    latest_block bigint,
    chain_tip bigint,
    lag_blocks bigint,
    checked_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE explorer_watchdog_history; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.explorer_watchdog_history IS 'Per-probe explorer lag/latency samples behind the dashboard lag-over-time chart (#703)';


--
-- Name: explorer_watchdog_history_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.explorer_watchdog_history_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: explorer_watchdog_history_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.explorer_watchdog_history_id_seq OWNED BY skynet.explorer_watchdog_history.id;


--
-- Name: export_snapshots; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.export_snapshots (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    dataset character varying(50) NOT NULL,
    snapshot_date date NOT NULL,
    format character varying(10) DEFAULT 'csv'::character varying NOT NULL,
    row_count integer DEFAULT 0 NOT NULL,
    size_bytes bigint DEFAULT 0 NOT NULL,
    sha256 character varying(64) NOT NULL,
    storage character varying(10) DEFAULT 'local'::character varying NOT NULL,
    path text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE export_snapshots; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.export_snapshots IS 'Issue #697: metadata index of generated daily CSV bulk exports (files on local disk, mirrored to S3 sinks)';


--
-- Name: failover_events; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.failover_events (
    id bigint NOT NULL,
    pair_id bigint NOT NULL,
    masternode character varying(42) NOT NULL,
    event_type character varying(20) NOT NULL,
    from_node text,
    to_node text,
    from_last_signed_at timestamp with time zone,
    to_first_signed_at timestamp with time zone,
    ttr_seconds numeric(10,1),
    overlap_started_at timestamp with time zone,
    detected_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT failover_events_event_type_check CHECK (((event_type)::text = ANY ((ARRAY['failover'::character varying, 'concurrent_signing'::character varying])::text[])))
);


--
-- Name: TABLE failover_events; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.failover_events IS 'Failover transitions (with time-to-recover) and concurrent-signing overlaps for watched pairs (issue #737)';


--
-- Name: COLUMN failover_events.ttr_seconds; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.failover_events.ttr_seconds IS 'Seconds from the previous signer''s last observed signature to the new signer''s first; 0 when the overlap covered the gap';


--
-- Name: failover_events_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.failover_events_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: failover_events_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.failover_events_id_seq OWNED BY skynet.failover_events.id;


--
-- Name: failover_pairs; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.failover_pairs (
    id bigint NOT NULL,
    masternode character varying(42) NOT NULL,
    primary_node text NOT NULL,
    standby_node text NOT NULL,
    label text,
    enabled boolean DEFAULT true NOT NULL,
    detection_window_secs integer DEFAULT 120 NOT NULL,
    monitor_state jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT failover_pairs_detection_window_secs_check CHECK (((detection_window_secs >= 10) AND (detection_window_secs <= 3600))),
    CONSTRAINT failover_pairs_distinct_nodes CHECK ((primary_node <> standby_node))
);


--
-- Name: TABLE failover_pairs; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.failover_pairs IS 'Operator-declared primary/standby node pairs per masternode identity (issue #737)';


--
-- Name: COLUMN failover_pairs.monitor_state; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.failover_pairs.monitor_state IS 'JSONB scan cursor maintained by lib/failover-monitor.ts; not operator-editable';


--
-- Name: failover_pairs_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.failover_pairs_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: failover_pairs_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.failover_pairs_id_seq OWNED BY skynet.failover_pairs.id;


--
-- Name: fleet_archive_settings; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.fleet_archive_settings (
    id smallint DEFAULT 1 NOT NULL,
    archive_enabled boolean DEFAULT true NOT NULL,
    archive_after_days integer DEFAULT 14 NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT fleet_archive_settings_archive_after_days_check CHECK (((archive_after_days >= 1) AND (archive_after_days <= 3650))),
    CONSTRAINT fleet_archive_settings_id_check CHECK ((id = 1))
);


--
-- Name: frontend_integrity_monitors; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.frontend_integrity_monitors (
    id bigint NOT NULL,
    name text NOT NULL,
    url text NOT NULL,
    check_dns boolean DEFAULT true NOT NULL,
    check_tls boolean DEFAULT true NOT NULL,
    check_content boolean DEFAULT true NOT NULL,
    interval_seconds integer DEFAULT 3600 NOT NULL,
    is_active boolean DEFAULT true NOT NULL,
    dns_records jsonb,
    tls_fingerprint text,
    content_hash text,
    last_checked_at timestamp with time zone,
    last_changed_at timestamp with time zone,
    last_error text,
    consecutive_failures integer DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT frontend_integrity_monitors_interval_seconds_check CHECK (((interval_seconds >= 300) AND (interval_seconds <= 86400)))
);


--
-- Name: TABLE frontend_integrity_monitors; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.frontend_integrity_monitors IS 'Issue #761: ecosystem frontend integrity watchlist (DNS records, TLS cert fingerprints, page content hashes), probed by the FrontendIntegrityMonitor background job';


--
-- Name: frontend_integrity_monitors_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.frontend_integrity_monitors_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: frontend_integrity_monitors_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.frontend_integrity_monitors_id_seq OWNED BY skynet.frontend_integrity_monitors.id;


--
-- Name: gap_blocks; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.gap_blocks (
    id bigint NOT NULL,
    block_number bigint NOT NULL,
    epoch_number integer NOT NULL,
    round_number integer,
    expected_producer character varying(42) NOT NULL,
    actual_producer character varying(42),
    gap_type character varying(20),
    time_to_next_block_ms integer,
    detected_at timestamp with time zone DEFAULT now(),
    CONSTRAINT gap_blocks_gap_type_check CHECK (((gap_type)::text = ANY ((ARRAY['missed_turn'::character varying, 'late_block'::character varying, 'forked'::character varying])::text[])))
);


--
-- Name: gap_blocks_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.gap_blocks_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: gap_blocks_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.gap_blocks_id_seq OWNED BY skynet.gap_blocks.id;


--
-- Name: health_probe; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.health_probe (
    id smallint NOT NULL,
    checked_at timestamp with time zone DEFAULT now() NOT NULL,
    probe_count bigint DEFAULT 0 NOT NULL
);


--
-- Name: TABLE health_probe; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.health_probe IS 'Single-row table (id=1) updated in place by the /api/v1/health write probe (#809/D-02) to prove the DB write path — not the business schema, never grows.';


--
-- Name: heartbeat_monitors; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.heartbeat_monitors (
    id bigint NOT NULL,
    name text NOT NULL,
    token_hash character varying(64) NOT NULL,
    description text,
    expected_interval_seconds integer NOT NULL,
    grace_seconds integer DEFAULT 300 NOT NULL,
    last_ping_at timestamp with time zone,
    enabled boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT heartbeat_monitors_expected_interval_seconds_check CHECK ((expected_interval_seconds > 0)),
    CONSTRAINT heartbeat_monitors_grace_seconds_check CHECK ((grace_seconds >= 0))
);


--
-- Name: TABLE heartbeat_monitors; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.heartbeat_monitors IS 'Dead-man''s-switch monitors for external cron jobs (#694); /api/v1/heartbeat/:token records pings, the checker alerts on missed pings';


--
-- Name: heartbeat_monitors_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.heartbeat_monitors_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: heartbeat_monitors_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.heartbeat_monitors_id_seq OWNED BY skynet.heartbeat_monitors.id;


--
-- Name: incident_knowledge; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.incident_knowledge (
    id bigint NOT NULL,
    incident_id bigint,
    incident_type character varying(50) NOT NULL,
    severity character varying(10) NOT NULL,
    title text NOT NULL,
    summary text NOT NULL,
    root_cause text,
    resolution text NOT NULL,
    tags text[] DEFAULT '{}'::text[] NOT NULL,
    occurrences integer DEFAULT 1 NOT NULL,
    time_to_resolve_seconds integer,
    node_name character varying(100),
    source character varying(10) DEFAULT 'auto'::character varying NOT NULL,
    search tsvector GENERATED ALWAYS AS (to_tsvector('english'::regconfig, ((((((((COALESCE(title, ''::text) || ' '::text) || COALESCE(summary, ''::text)) || ' '::text) || COALESCE(root_cause, ''::text)) || ' '::text) || COALESCE(resolution, ''::text)) || ' '::text) || (COALESCE(incident_type, ''::character varying))::text))) STORED,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT incident_knowledge_severity_check CHECK (((severity)::text = ANY ((ARRAY['critical'::character varying, 'warning'::character varying, 'info'::character varying])::text[]))),
    CONSTRAINT incident_knowledge_source_check CHECK (((source)::text = ANY ((ARRAY['auto'::character varying, 'manual'::character varying])::text[])))
);


--
-- Name: incident_knowledge_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.incident_knowledge_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: incident_knowledge_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.incident_knowledge_id_seq OWNED BY skynet.incident_knowledge.id;


--
-- Name: incident_summaries; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.incident_summaries (
    id bigint NOT NULL,
    incident_id bigint NOT NULL,
    tone character varying(20) DEFAULT 'public'::character varying NOT NULL,
    status character varying(12) DEFAULT 'draft'::character varying NOT NULL,
    content text NOT NULL,
    edited boolean DEFAULT false NOT NULL,
    generated_by character varying(10) DEFAULT 'auto'::character varying NOT NULL,
    published_channels jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_by character varying(100) DEFAULT 'system'::character varying NOT NULL,
    published_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT incident_summaries_generated_by_check CHECK (((generated_by)::text = ANY ((ARRAY['auto'::character varying, 'manual'::character varying])::text[]))),
    CONSTRAINT incident_summaries_status_check CHECK (((status)::text = ANY ((ARRAY['draft'::character varying, 'published'::character varying])::text[]))),
    CONSTRAINT incident_summaries_tone_check CHECK (((tone)::text = ANY ((ARRAY['public'::character varying, 'technical'::character varying, 'executive'::character varying])::text[])))
);


--
-- Name: incident_summaries_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.incident_summaries_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: incident_summaries_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.incident_summaries_id_seq OWNED BY skynet.incident_summaries.id;


--
-- Name: incident_timeline; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.incident_timeline (
    id bigint NOT NULL,
    incident_id bigint NOT NULL,
    event_type character varying(30) NOT NULL,
    message text NOT NULL,
    actor character varying(100) DEFAULT 'system'::character varying NOT NULL,
    metadata jsonb DEFAULT '{}'::jsonb NOT NULL,
    occurred_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT incident_timeline_event_type_check CHECK (((event_type)::text = ANY ((ARRAY['declared'::character varying, 'lifecycle'::character varying, 'role'::character varying, 'alert'::character varying, 'node_state'::character varying, 'note'::character varying, 'status_page_prompt'::character varying, 'postmortem'::character varying, 'summary'::character varying])::text[])))
);


--
-- Name: incident_timeline_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.incident_timeline_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: incident_timeline_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.incident_timeline_id_seq OWNED BY skynet.incident_timeline.id;


--
-- Name: incidents; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.incidents (
    id bigint NOT NULL,
    node_id uuid,
    type character varying(50) NOT NULL,
    severity character varying(10) NOT NULL,
    title character varying(200) NOT NULL,
    description text,
    suggested_fix text,
    status character varying(20) DEFAULT 'active'::character varying,
    detected_at timestamp with time zone DEFAULT now(),
    resolved_at timestamp with time zone,
    auto_detected boolean DEFAULT true,
    fingerprint text,
    message text,
    context jsonb,
    context_history jsonb DEFAULT '[]'::jsonb,
    occurrence_count integer DEFAULT 1,
    first_seen timestamp with time zone DEFAULT now(),
    heal_action text,
    heal_success boolean,
    heal_attempts integer DEFAULT 0,
    last_seen timestamp with time zone,
    commander character varying(100),
    comms_lead character varying(100),
    lifecycle character varying(20) DEFAULT 'declared'::character varying NOT NULL,
    declared_at timestamp with time zone,
    mitigating_at timestamp with time zone,
    postmortem_draft text,
    status_page_prompted boolean DEFAULT false NOT NULL,
    CONSTRAINT incidents_lifecycle_check CHECK (((lifecycle)::text = ANY ((ARRAY['declared'::character varying, 'mitigating'::character varying, 'resolved'::character varying])::text[]))),
    CONSTRAINT incidents_severity_check CHECK (((severity)::text = ANY ((ARRAY['critical'::character varying, 'warning'::character varying, 'info'::character varying])::text[]))),
    CONSTRAINT incidents_status_check CHECK (((status)::text = ANY ((ARRAY['active'::character varying, 'acknowledged'::character varying, 'resolved'::character varying])::text[])))
);


--
-- Name: incidents_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.incidents_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: incidents_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.incidents_id_seq OWNED BY skynet.incidents.id;


--
-- Name: indexer_backfill_jobs; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.indexer_backfill_jobs (
    id bigint NOT NULL,
    chain_id integer NOT NULL,
    from_block bigint NOT NULL,
    to_block bigint NOT NULL,
    cursor bigint NOT NULL,
    status text DEFAULT 'queued'::text NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    error text,
    created_by text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT indexer_backfill_jobs_check CHECK (((from_block >= 0) AND (from_block <= to_block))),
    CONSTRAINT indexer_backfill_jobs_status_check CHECK ((status = ANY (ARRAY['queued'::text, 'running'::text, 'done'::text, 'failed'::text, 'cancelled'::text])))
);


--
-- Name: indexer_backfill_jobs_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.indexer_backfill_jobs_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: indexer_backfill_jobs_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.indexer_backfill_jobs_id_seq OWNED BY skynet.indexer_backfill_jobs.id;


--
-- Name: ingest_audit_findings; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.ingest_audit_findings (
    id bigint NOT NULL,
    kind character varying(20) NOT NULL,
    severity character varying(10) NOT NULL,
    node_id uuid,
    node_name character varying(200),
    title text NOT NULL,
    detail text,
    meta jsonb DEFAULT '{}'::jsonb NOT NULL,
    detected_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ingest_audit_findings_kind_check CHECK (((kind)::text = ANY ((ARRAY['silent_node'::character varying, 'metric_gap'::character varying, 'out_of_order'::character varying, 'cardinality'::character varying, 'denylist_reject'::character varying, 'signature_reject'::character varying])::text[]))),
    CONSTRAINT ingest_audit_findings_severity_check CHECK (((severity)::text = ANY ((ARRAY['info'::character varying, 'warning'::character varying, 'critical'::character varying])::text[])))
);


--
-- Name: TABLE ingest_audit_findings; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.ingest_audit_findings IS 'Issue #685: metric-ingest data-quality audit findings (silent nodes, gaps, out-of-order arrival, cardinality growth)';


--
-- Name: ingest_audit_findings_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.ingest_audit_findings_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: ingest_audit_findings_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.ingest_audit_findings_id_seq OWNED BY skynet.ingest_audit_findings.id;


--
-- Name: ingest_denylist; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.ingest_denylist (
    id bigint NOT NULL,
    kind character varying(20) NOT NULL,
    value text NOT NULL,
    reason text,
    created_by text,
    expires_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ingest_denylist_kind_check CHECK (((kind)::text = ANY ((ARRAY['ip'::character varying, 'cidr'::character varying, 'node_id'::character varying, 'chain_pattern'::character varying])::text[])))
);


--
-- Name: ingest_denylist_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.ingest_denylist_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: ingest_denylist_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.ingest_denylist_id_seq OWNED BY skynet.ingest_denylist.id;


--
-- Name: ingest_traces; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.ingest_traces (
    id bigint NOT NULL,
    trace_id text NOT NULL,
    event character varying(40) NOT NULL,
    node_name character varying(200),
    chain_id integer,
    started_at timestamp with time zone NOT NULL,
    duration_ms integer NOT NULL,
    ok boolean DEFAULT true NOT NULL,
    error text,
    spans jsonb DEFAULT '[]'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT ingest_traces_duration_check CHECK ((duration_ms >= 0))
);


--
-- Name: TABLE ingest_traces; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.ingest_traces IS 'Issue #685: sampled/slow/error ingest-path traces (parse/validate/DB persist/WS broadcast spans) for the trace waterfall UI';


--
-- Name: ingest_traces_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.ingest_traces_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: ingest_traces_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.ingest_traces_id_seq OWNED BY skynet.ingest_traces.id;


--
-- Name: ingestion_idempotency; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.ingestion_idempotency (
    idempotency_key text NOT NULL,
    key_fingerprint text NOT NULL,
    node_id text NOT NULL,
    first_seen timestamp with time zone DEFAULT now() NOT NULL,
    last_seen timestamp with time zone DEFAULT now() NOT NULL,
    delivery_count integer DEFAULT 1 NOT NULL
);


--
-- Name: TABLE ingestion_idempotency; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.ingestion_idempotency IS 'Idempotency keys seen by telemetry ingestion (#732); INSERT ON CONFLICT DO NOTHING collapses retried/dual-written samples to one stored row';


--
-- Name: issues; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.issues (
    id bigint NOT NULL,
    node_id uuid,
    node_name character varying(255),
    type character varying(50) NOT NULL,
    severity character varying(10) NOT NULL,
    title character varying(255) NOT NULL,
    description text,
    diagnostics jsonb,
    status character varying(20) DEFAULT 'open'::character varying NOT NULL,
    github_issue_url text,
    github_pr_url text,
    solution_code text,
    solution_description text,
    duplicate_of bigint,
    occurrence_count integer DEFAULT 1 NOT NULL,
    first_seen timestamp with time zone DEFAULT now() NOT NULL,
    last_seen timestamp with time zone DEFAULT now() NOT NULL,
    resolved_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    resolved_by character varying(100),
    resolution_note text,
    CONSTRAINT issues_severity_check CHECK (((severity)::text = ANY ((ARRAY['critical'::character varying, 'high'::character varying, 'medium'::character varying, 'low'::character varying, 'info'::character varying])::text[]))),
    CONSTRAINT issues_status_check CHECK (((status)::text = ANY (ARRAY['open'::text, 'investigating'::text, 'resolved'::text, 'ignored'::text])))
);


--
-- Name: issues_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.issues_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: issues_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.issues_id_seq OWNED BY skynet.issues.id;


--
-- Name: maintenance_log; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.maintenance_log (
    id integer NOT NULL,
    operation character varying(50) NOT NULL,
    metrics_deleted bigint,
    peers_deleted bigint,
    incidents_archived bigint,
    executed_at timestamp with time zone DEFAULT now(),
    stats_blocks_deleted bigint
);


--
-- Name: maintenance_log_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.maintenance_log_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: maintenance_log_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.maintenance_log_id_seq OWNED BY skynet.maintenance_log.id;


--
-- Name: marketplace_listings; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.marketplace_listings (
    id bigint NOT NULL,
    slug character varying(80) NOT NULL,
    name character varying(120) NOT NULL,
    category character varying(20) NOT NULL,
    tagline character varying(200) NOT NULL,
    description text DEFAULT ''::text NOT NULL,
    author character varying(120) NOT NULL,
    homepage_url text,
    version character varying(40),
    tags text[] DEFAULT '{}'::text[] NOT NULL,
    installs integer DEFAULT 0 NOT NULL,
    status character varying(10) DEFAULT 'pending'::character varying NOT NULL,
    is_official boolean DEFAULT false NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT marketplace_listings_category_check CHECK (((category)::text = ANY ((ARRAY['plugin'::character varying, 'integration'::character varying, 'service'::character varying])::text[]))),
    CONSTRAINT marketplace_listings_slug_format CHECK (((slug)::text ~ '^[a-z0-9][a-z0-9-]{1,79}$'::text)),
    CONSTRAINT marketplace_listings_status_check CHECK (((status)::text = ANY ((ARRAY['pending'::character varying, 'published'::character varying, 'suspended'::character varying])::text[])))
);


--
-- Name: marketplace_listings_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.marketplace_listings_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: marketplace_listings_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.marketplace_listings_id_seq OWNED BY skynet.marketplace_listings.id;


--
-- Name: masternode_claim_challenges; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.masternode_claim_challenges (
    nonce text NOT NULL,
    address text NOT NULL,
    operator_id text,
    expires_at timestamp with time zone NOT NULL,
    used_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: masternode_claims; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.masternode_claims (
    address text NOT NULL,
    operator_id text,
    signer text NOT NULL,
    nonce text NOT NULL,
    verified_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: masternode_history; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.masternode_history (
    id integer NOT NULL,
    network_id character varying(50) DEFAULT 'mainnet'::character varying NOT NULL,
    epoch integer NOT NULL,
    masternode_set jsonb NOT NULL,
    recorded_at timestamp with time zone DEFAULT now()
);


--
-- Name: TABLE masternode_history; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.masternode_history IS 'Tracks masternode set changes between epochs';


--
-- Name: masternode_history_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.masternode_history_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: masternode_history_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.masternode_history_id_seq OWNED BY skynet.masternode_history.id;


--
-- Name: masternode_identities; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.masternode_identities (
    address text NOT NULL,
    moniker text NOT NULL,
    avatar_url text,
    website text,
    contact text,
    verified boolean DEFAULT false NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE masternode_identities; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.masternode_identities IS 'Operator-registered masternode identity metadata (#698); verified=true only via master API key';


--
-- Name: masternode_lifecycle; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.masternode_lifecycle (
    id bigint NOT NULL,
    address text NOT NULL,
    owner text,
    operator_slug text,
    stake_wei numeric(78,0),
    resigned_at timestamp with time zone NOT NULL,
    unlock_at timestamp with time zone NOT NULL,
    status text DEFAULT 'unbonding'::text NOT NULL,
    withdrawn_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT masternode_lifecycle_status_check CHECK ((status = ANY (ARRAY['unbonding'::text, 'withdrawable'::text, 'withdrawn'::text, 'cancelled'::text])))
);


--
-- Name: TABLE masternode_lifecycle; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.masternode_lifecycle IS 'Resignation/unbonding countdown per masternode (#743); one row per address, unlock_at = resigned_at + 30d unbonding window';


--
-- Name: masternode_lifecycle_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.masternode_lifecycle_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: masternode_lifecycle_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.masternode_lifecycle_id_seq OWNED BY skynet.masternode_lifecycle.id;


--
-- Name: masternode_metrics; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.masternode_metrics (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    address character varying(42) NOT NULL,
    epoch integer NOT NULL,
    network_id character varying(50) DEFAULT 'mainnet'::character varying NOT NULL,
    uptime_percentage numeric(5,2),
    blocks_signed integer DEFAULT 0,
    block_opportunities integer DEFAULT 0,
    avg_vote_latency_ms integer,
    qc_participation_rate numeric(5,4),
    avg_peer_count numeric(6,2),
    recorded_at timestamp with time zone DEFAULT now()
);


--
-- Name: TABLE masternode_metrics; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.masternode_metrics IS 'Stores detailed masternode performance metrics';


--
-- Name: masternode_scores; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.masternode_scores (
    id integer NOT NULL,
    address character varying(42) NOT NULL,
    epoch integer NOT NULL,
    network_id character varying(50) DEFAULT 'mainnet'::character varying NOT NULL,
    total_score numeric(4,1) NOT NULL,
    tier character varying(20) NOT NULL,
    uptime numeric(5,2),
    block_production numeric(5,2),
    vote_latency numeric(5,2),
    qc_participation numeric(5,2),
    peer_connectivity numeric(5,2),
    created_at timestamp with time zone DEFAULT now(),
    CONSTRAINT masternode_scores_tier_check CHECK (((tier)::text = ANY ((ARRAY['gold'::character varying, 'silver'::character varying, 'bronze'::character varying, 'needs-improvement'::character varying])::text[])))
);


--
-- Name: TABLE masternode_scores; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.masternode_scores IS 'Stores individual masternode performance scores per epoch';


--
-- Name: masternode_scores_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.masternode_scores_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: masternode_scores_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.masternode_scores_id_seq OWNED BY skynet.masternode_scores.id;


--
-- Name: masternode_snapshots; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.masternode_snapshots (
    id bigint NOT NULL,
    address character varying(42) NOT NULL,
    status character varying(20) NOT NULL,
    owner character varying(42),
    stake_xdc numeric(30,2),
    voter_count integer DEFAULT 0,
    ethstats_name character varying(200),
    epoch integer,
    round integer,
    block_number bigint,
    collected_at timestamp with time zone DEFAULT now(),
    chain_id integer DEFAULT 50 NOT NULL
);


--
-- Name: masternode_snapshots_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.masternode_snapshots_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: masternode_snapshots_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.masternode_snapshots_id_seq OWNED BY skynet.masternode_snapshots.id;


--
-- Name: masternode_stake_history; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.masternode_stake_history (
    id bigint NOT NULL,
    address text NOT NULL,
    epoch integer NOT NULL,
    total_stake_xdc numeric(30,2) DEFAULT 0 NOT NULL,
    self_stake_xdc numeric(30,2) DEFAULT 0 NOT NULL,
    delegated_stake_xdc numeric(30,2) DEFAULT 0 NOT NULL,
    voter_count integer DEFAULT 0 NOT NULL,
    recorded_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE masternode_stake_history; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.masternode_stake_history IS 'Per-epoch self/delegated stake snapshots per masternode (#698); UNIQUE(address, epoch) makes recordings idempotent';


--
-- Name: masternode_stake_history_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.masternode_stake_history_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: masternode_stake_history_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.masternode_stake_history_id_seq OWNED BY skynet.masternode_stake_history.id;


--
-- Name: mempool_txs; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.mempool_txs (
    id bigint NOT NULL,
    tx_hash text NOT NULL,
    chain_id integer DEFAULT 50 NOT NULL,
    from_addr text,
    nonce bigint,
    gas_price_wei numeric(78,0),
    status text DEFAULT 'pending'::text NOT NULL,
    seen_count integer DEFAULT 1 NOT NULL,
    first_seen_at timestamp with time zone DEFAULT now() NOT NULL,
    last_seen_at timestamp with time zone DEFAULT now() NOT NULL,
    included_block bigint,
    status_updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT mempool_txs_status_check CHECK ((status = ANY (ARRAY['pending'::text, 'stuck'::text, 'mined'::text, 'dropped'::text])))
);


--
-- Name: TABLE mempool_txs; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.mempool_txs IS 'Mempool tx lifecycle (#492): txs sampled from txpool_content transition
 pending -> stuck (long-lived in pool) | mined (receipt found) | dropped
 (vanished without inclusion). Terminal rows are purged after 7 days.';


--
-- Name: mempool_txs_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.mempool_txs_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: mempool_txs_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.mempool_txs_id_seq OWNED BY skynet.mempool_txs.id;


--
-- Name: metrics_history; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.metrics_history (
    id bigint NOT NULL,
    node_id uuid,
    block_height bigint,
    peer_count integer,
    sync_percent real,
    cpu_percent real,
    memory_percent real,
    disk_percent real,
    recorded_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE metrics_history; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.metrics_history IS 'Canonical telemetry sample history written by the unified telemetry service (Issue #365)';


--
-- Name: metrics_history_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.metrics_history_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: metrics_history_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.metrics_history_id_seq OWNED BY skynet.metrics_history.id;


--
-- Name: monitoring_checks; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.monitoring_checks (
    id bigint NOT NULL,
    config_slug text NOT NULL,
    name text NOT NULL,
    description text,
    check_type text NOT NULL,
    target text NOT NULL,
    interval_seconds integer DEFAULT 60 NOT NULL,
    timeout_seconds integer DEFAULT 10 NOT NULL,
    expected_status integer,
    severity text DEFAULT 'warning'::text NOT NULL,
    enabled boolean DEFAULT true NOT NULL,
    config_version text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT monitoring_checks_check_type_check CHECK ((check_type = ANY (ARRAY['http'::text, 'tcp'::text]))),
    CONSTRAINT monitoring_checks_severity_check CHECK ((severity = ANY (ARRAY['critical'::text, 'warning'::text, 'info'::text])))
);


--
-- Name: TABLE monitoring_checks; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.monitoring_checks IS 'Issue #682: monitoring checks declared as versioned config and synced by lib/monitoring-as-code.ts';


--
-- Name: monitoring_checks_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.monitoring_checks_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: monitoring_checks_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.monitoring_checks_id_seq OWNED BY skynet.monitoring_checks.id;


--
-- Name: multisig_queued_txs; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.multisig_queued_txs (
    id bigint NOT NULL,
    watch_id bigint NOT NULL,
    safe_tx_hash character varying(66) NOT NULL,
    first_seen_at timestamp with time zone DEFAULT now() NOT NULL,
    last_approval_at timestamp with time zone,
    executed_at timestamp with time zone,
    stale_alerted_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT multisig_queued_txs_hash_check CHECK (((safe_tx_hash)::text ~ '^0x[0-9a-fA-F]{64}$'::text))
);


--
-- Name: multisig_queued_txs_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.multisig_queued_txs_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: multisig_queued_txs_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.multisig_queued_txs_id_seq OWNED BY skynet.multisig_queued_txs.id;


--
-- Name: multisig_signers; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.multisig_signers (
    id bigint NOT NULL,
    watch_id bigint NOT NULL,
    signer_address character varying(42) NOT NULL,
    first_seen_at timestamp with time zone DEFAULT now() NOT NULL,
    last_active_at timestamp with time zone,
    inactive_alerted_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT multisig_signers_address_check CHECK (((signer_address)::text ~ '^0x[0-9a-fA-F]{40}$'::text))
);


--
-- Name: multisig_signers_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.multisig_signers_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: multisig_signers_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.multisig_signers_id_seq OWNED BY skynet.multisig_signers.id;


--
-- Name: multisig_watches; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.multisig_watches (
    id bigint NOT NULL,
    safe_address character varying(42) NOT NULL,
    label character varying(120) NOT NULL,
    chain_id integer DEFAULT 50 NOT NULL,
    stale_after_seconds integer DEFAULT 259200 NOT NULL,
    signer_inactive_after_seconds integer DEFAULT 2592000 NOT NULL,
    severity character varying(20) DEFAULT 'warning'::character varying NOT NULL,
    is_active boolean DEFAULT true NOT NULL,
    last_checked_block bigint,
    last_error text,
    consecutive_failures integer DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT multisig_watches_address_check CHECK (((safe_address)::text ~ '^0x[0-9a-fA-F]{40}$'::text)),
    CONSTRAINT multisig_watches_severity_check CHECK (((severity)::text = ANY ((ARRAY['critical'::character varying, 'warning'::character varying, 'info'::character varying])::text[]))),
    CONSTRAINT multisig_watches_signer_inactive_check CHECK ((signer_inactive_after_seconds >= 86400)),
    CONSTRAINT multisig_watches_stale_after_check CHECK ((stale_after_seconds >= 3600))
);


--
-- Name: multisig_watches_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.multisig_watches_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: multisig_watches_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.multisig_watches_id_seq OWNED BY skynet.multisig_watches.id;


--
-- Name: network_economics_daily; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.network_economics_daily (
    id bigint NOT NULL,
    day date NOT NULL,
    epoch_start integer,
    epoch_end integer,
    block_count integer DEFAULT 0 NOT NULL,
    tx_count bigint DEFAULT 0 NOT NULL,
    gas_used numeric(78,0) DEFAULT 0 NOT NULL,
    avg_gas_price_gwei numeric(20,8),
    fees_xdc numeric(30,8),
    fees_usd numeric(30,2),
    rewards_xdc numeric(30,8) DEFAULT 0 NOT NULL,
    rewards_usd numeric(30,2),
    burned_xdc numeric(30,8) DEFAULT 0 NOT NULL,
    burned_usd numeric(30,2),
    net_issuance_xdc numeric(30,8),
    price_usd numeric(20,8),
    computed_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE network_economics_daily; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.network_economics_daily IS 'Per-day network economics — fees (XDC/USD), masternode rewards issued vs fees burned, net issuance — computed by /api/cron/network-economics and served by /api/v1/economics (#674)';


--
-- Name: network_economics_daily_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.network_economics_daily_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: network_economics_daily_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.network_economics_daily_id_seq OWNED BY skynet.network_economics_daily.id;


--
-- Name: network_health; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.network_health (
    id bigint NOT NULL,
    health_score integer,
    total_nodes integer,
    healthy_nodes integer,
    degraded_nodes integer,
    offline_nodes integer,
    total_peers integer,
    avg_block_height bigint,
    max_block_height bigint,
    nakamoto_coefficient integer,
    avg_sync_percent real,
    avg_rpc_latency_ms integer,
    collected_at timestamp with time zone DEFAULT now()
);


--
-- Name: network_health_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.network_health_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: network_health_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.network_health_id_seq OWNED BY skynet.network_health.id;


--
-- Name: network_security_posture; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.network_security_posture (
    id bigint NOT NULL,
    score smallint,
    tier character varying(16) NOT NULL,
    total_nodes integer DEFAULT 0 NOT NULL,
    components jsonb DEFAULT '{}'::jsonb NOT NULL,
    signals jsonb DEFAULT '{}'::jsonb NOT NULL,
    computed_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT network_security_posture_score_check CHECK (((score IS NULL) OR ((score >= 0) AND (score <= 100)))),
    CONSTRAINT network_security_posture_tier_check CHECK (((tier)::text = ANY ((ARRAY['excellent'::character varying, 'good'::character varying, 'fair'::character varying, 'poor'::character varying, 'critical'::character varying, 'unknown'::character varying])::text[])))
);


--
-- Name: TABLE network_security_posture; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.network_security_posture IS 'Issue #706: snapshot history of the public network security posture score (0-100) with tier classification';


--
-- Name: network_security_posture_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.network_security_posture_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: network_security_posture_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.network_security_posture_id_seq OWNED BY skynet.network_security_posture.id;


--
-- Name: node_actions; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.node_actions (
    id bigint NOT NULL,
    node_id uuid NOT NULL,
    action character varying(20) NOT NULL,
    payload jsonb,
    performed_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT node_actions_action_check CHECK (((action)::text = ANY ((ARRAY['restart'::character varying, 'rollback'::character varying, 'resync'::character varying, 'add-peer'::character varying])::text[])))
);


--
-- Name: node_actions_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.node_actions_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: node_actions_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.node_actions_id_seq OWNED BY skynet.node_actions.id;


--
-- Name: node_client_heads; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.node_client_heads (
    node_id uuid NOT NULL,
    client_type character varying(50) NOT NULL,
    client_version character varying(200),
    block_height bigint NOT NULL,
    block_hash text,
    is_syncing boolean DEFAULT false NOT NULL,
    reported_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE node_client_heads; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.node_client_heads IS 'Latest reported chain head per (node, client) pair for the multi-client divergence watchdog (#474)';


--
-- Name: node_config_drift; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.node_config_drift (
    node_id uuid NOT NULL,
    baseline_version integer NOT NULL,
    role text,
    ok boolean NOT NULL,
    items jsonb DEFAULT '[]'::jsonb NOT NULL,
    checked_at timestamp with time zone NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE node_config_drift; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.node_config_drift IS 'Issue #730: latest effective-vs-baseline config drift status per node, reported by the agent via heartbeat';


--
-- Name: node_config_drift_history; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.node_config_drift_history (
    id bigint NOT NULL,
    node_id uuid NOT NULL,
    baseline_version integer NOT NULL,
    ok boolean NOT NULL,
    items jsonb DEFAULT '[]'::jsonb NOT NULL,
    checked_at timestamp with time zone NOT NULL,
    recorded_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE node_config_drift_history; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.node_config_drift_history IS 'Issue #730: append-only audit trail of config drift status changes (one row per drift-signature change)';


--
-- Name: node_config_drift_history_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.node_config_drift_history_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: node_config_drift_history_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.node_config_drift_history_id_seq OWNED BY skynet.node_config_drift_history.id;


--
-- Name: node_cve_status; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.node_cve_status (
    node_id uuid NOT NULL,
    cve_id text NOT NULL,
    severity text DEFAULT 'warning'::text NOT NULL,
    exploitable boolean DEFAULT false NOT NULL,
    client_version text,
    first_seen_at timestamp with time zone DEFAULT now() NOT NULL,
    last_seen_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT node_cve_status_severity_check CHECK ((severity = ANY (ARRAY['critical'::text, 'warning'::text])))
);


--
-- Name: TABLE node_cve_status; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.node_cve_status IS 'Per-node flags for client builds matching the CVE registry; maintained by the ClientCveMonitor job (#705)';


--
-- Name: node_errors; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.node_errors (
    id bigint NOT NULL,
    node_id uuid NOT NULL,
    error_type character varying(50) NOT NULL,
    block_number bigint,
    error_message text,
    details jsonb,
    github_issue_url text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT node_errors_error_type_check CHECK (((error_type)::text = ANY ((ARRAY['bad_block'::character varying, 'crash'::character varying, 'sync_stall'::character varying, 'peer_crisis'::character varying])::text[])))
);


--
-- Name: node_errors_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.node_errors_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: node_errors_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.node_errors_id_seq OWNED BY skynet.node_errors.id;


--
-- Name: node_exec_metrics; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.node_exec_metrics (
    id bigint NOT NULL,
    node_id uuid NOT NULL,
    ts timestamp with time zone DEFAULT now() NOT NULL,
    client text NOT NULL,
    block_number bigint,
    exec_ms double precision,
    mgas_per_sec double precision
);


--
-- Name: node_exec_metrics_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.node_exec_metrics_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: node_exec_metrics_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.node_exec_metrics_id_seq OWNED BY skynet.node_exec_metrics.id;


--
-- Name: node_host_health; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.node_host_health (
    id bigint NOT NULL,
    node_id uuid NOT NULL,
    collected_at timestamp with time zone DEFAULT now() NOT NULL,
    boot_time timestamp with time zone,
    planned_maintenance boolean DEFAULT false NOT NULL,
    data jsonb NOT NULL
);


--
-- Name: node_host_health_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.node_host_health_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: node_host_health_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.node_host_health_id_seq OWNED BY skynet.node_host_health.id;


--
-- Name: node_logs; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.node_logs (
    id bigint NOT NULL,
    node_id uuid NOT NULL,
    log_line text NOT NULL,
    level character varying(10),
    collected_at timestamp with time zone DEFAULT now() NOT NULL,
    logged_at timestamp with time zone,
    source character varying(200)
);


--
-- Name: node_logs_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.node_logs_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: node_logs_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.node_logs_id_seq OWNED BY skynet.node_logs.id;


--
-- Name: node_metrics; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.node_metrics (
    id bigint NOT NULL,
    node_id uuid,
    block_height bigint,
    sync_percent real,
    peer_count integer,
    cpu_percent real,
    memory_percent real,
    disk_percent real,
    disk_used_gb real,
    disk_total_gb real,
    tx_pool_pending integer,
    tx_pool_queued integer,
    gas_price bigint,
    tps real,
    rpc_latency_ms integer,
    is_syncing boolean,
    client_version character varying(200),
    protocol_version character varying(20),
    coinbase character varying(50),
    collected_at timestamp with time zone DEFAULT now(),
    sentries jsonb,
    qc_valid boolean,
    qc_signatures integer,
    qc_threshold integer,
    vote_count integer,
    vote_participation_percent real,
    validator_index integer,
    block_producer character varying(42) DEFAULT NULL::character varying,
    expected_block_producer character varying(42) DEFAULT NULL::character varying,
    gap_block_detected boolean DEFAULT false,
    stall_hours real DEFAULT 0,
    stalled_at_block bigint DEFAULT 0,
    client_type character varying(50),
    node_type character varying(50),
    ipv4 inet,
    db_engine character varying(50),
    db_total_size bigint,
    db_chaindata_size bigint,
    db_ancient_size bigint,
    db_state_size bigint,
    consensus_epoch integer,
    consensus_round integer,
    consensus_v2 boolean,
    epoch_progress real,
    chain_id bigint,
    ipv6 inet,
    security_score integer,
    security_issues jsonb,
    storage_model character varying(100),
    mount_point character varying(255),
    mount_percent real,
    gas_used bigint,
    gas_limit bigint,
    difficulty numeric,
    tx_count integer,
    block_time bigint,
    block_received_at timestamp with time zone DEFAULT now(),
    block_hash character varying(66),
    chain_data_size bigint,
    database_size bigint,
    storage_type character varying(50),
    iops_estimate integer,
    os_type character varying(50),
    os_release character varying(100),
    os_arch character varying(20),
    kernel_version character varying(100),
    health_score real,
    disk_read_bps double precision,
    disk_write_bps double precision,
    disk_iops real,
    net_rx_bps double precision,
    net_tx_bps double precision,
    clock_offset_ms integer
);


--
-- Name: COLUMN node_metrics.sentries; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.node_metrics.sentries IS 'Erigon dual sentry P2P data: [{ port, protocol, peers }]';


--
-- Name: COLUMN node_metrics.stall_hours; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.node_metrics.stall_hours IS 'Hours the node has been stuck on the same block';


--
-- Name: COLUMN node_metrics.stalled_at_block; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.node_metrics.stalled_at_block IS 'Block number where the node got stuck';


--
-- Name: COLUMN node_metrics.disk_read_bps; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.node_metrics.disk_read_bps IS 'Issue #699: disk read throughput (bytes/sec) measured by the node agent';


--
-- Name: COLUMN node_metrics.disk_write_bps; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.node_metrics.disk_write_bps IS 'Issue #699: disk write throughput (bytes/sec) measured by the node agent';


--
-- Name: COLUMN node_metrics.disk_iops; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.node_metrics.disk_iops IS 'Issue #699: disk read+write operations/sec measured by the node agent';


--
-- Name: COLUMN node_metrics.net_rx_bps; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.node_metrics.net_rx_bps IS 'Issue #699: inbound network bandwidth (bytes/sec) measured by the node agent';


--
-- Name: COLUMN node_metrics.net_tx_bps; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.node_metrics.net_tx_bps IS 'Issue #699: outbound network bandwidth (bytes/sec) measured by the node agent';


--
-- Name: node_metrics_hourly; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.node_metrics_hourly (
    node_id uuid NOT NULL,
    bucket timestamp with time zone NOT NULL,
    sample_count integer NOT NULL,
    avg_block_height bigint,
    max_block_height bigint,
    avg_sync_percent double precision,
    avg_peer_count double precision,
    min_peer_count integer,
    max_peer_count integer,
    avg_cpu_percent double precision,
    max_cpu_percent double precision,
    avg_memory_percent double precision,
    max_memory_percent double precision,
    avg_disk_percent double precision,
    max_disk_percent double precision,
    avg_rpc_latency_ms double precision,
    max_rpc_latency_ms double precision,
    avg_tps double precision,
    avg_chain_data_size bigint,
    avg_database_size bigint,
    avg_disk_read_bps double precision,
    avg_disk_write_bps double precision,
    avg_disk_iops double precision,
    avg_net_rx_bps double precision,
    avg_net_tx_bps double precision,
    rolled_up_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE node_metrics_hourly; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.node_metrics_hourly IS 'Issue #681 warm tier: 1-hour rollups of skynet.node_metrics, maintained by skynet.rollup_node_metrics_1h(). Raw samples are deletable once their hour bucket exists here.';


--
-- Name: node_metrics_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.node_metrics_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: node_metrics_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.node_metrics_id_seq OWNED BY skynet.node_metrics.id;


--
-- Name: nodes; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.nodes (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    name character varying(160) NOT NULL,
    host character varying(255) NOT NULL,
    role character varying(20) NOT NULL,
    location_city character varying(100),
    location_country character varying(5),
    location_lat double precision,
    location_lng double precision,
    tags text[] DEFAULT '{}'::text[],
    is_active boolean DEFAULT true,
    created_at timestamp with time zone DEFAULT now(),
    updated_at timestamp with time zone DEFAULT now(),
    client_version text,
    ws_url text,
    fcu_status text,
    fcu_checked_at timestamp with time zone,
    is_syncing boolean,
    health_score integer,
    ipv4 inet,
    sync_started_at timestamp with time zone,
    sync_start_block bigint,
    sync_target_block bigint,
    sync_completed_at timestamp with time zone,
    sync_duration_seconds integer,
    state_scheme character varying(20),
    startup_params text,
    db_engine character varying(50),
    storage_type character varying(20),
    os_info jsonb,
    db_total_size bigint,
    db_chaindata_size bigint,
    db_ancient_size bigint,
    peer_geth integer DEFAULT 0,
    peer_erigon integer DEFAULT 0,
    peer_nm integer DEFAULT 0,
    peer_reth integer DEFAULT 0,
    peer_unknown integer DEFAULT 0,
    os_type character varying(50),
    os_release character varying(100),
    os_arch character varying(20),
    kernel_version character varying(100),
    cpu_percent real,
    memory_percent real,
    disk_percent real,
    disk_used_gb real,
    disk_total_gb real,
    security_score integer,
    security_issues jsonb,
    stalled boolean DEFAULT false,
    last_restart timestamp with time zone,
    fingerprint text,
    auto_heal_enabled boolean DEFAULT true NOT NULL,
    restart_count integer DEFAULT 0 NOT NULL,
    last_restart_at timestamp with time zone,
    block_hash character varying(66),
    uptime_percent real,
    mining boolean,
    pending_tx integer,
    last_committed_number bigint,
    last_committed_round integer,
    last_committed_hash character varying(66),
    node_ip character varying(45),
    network character varying(50),
    chain_id bigint,
    client_type character varying(50),
    coinbase character varying(50),
    last_seen timestamp with time zone,
    last_heartbeat timestamp with time zone,
    block_height bigint,
    peer_count integer,
    status character varying(20),
    ipv6 inet,
    node_type character varying(50),
    sync_mode character varying(20),
    email character varying(255),
    telegram character varying(100),
    enode text,
    docker_image character varying(255),
    agent_url text,
    rpc_url text,
    sync_percent real,
    agent_key text,
    api_key text,
    asn integer,
    asn_name character varying(255),
    hosting_provider character varying(100),
    registration_status character varying(10) DEFAULT 'approved'::character varying NOT NULL,
    archived_at timestamp with time zone,
    is_virtual boolean,
    gc_mode character varying(20),
    datadir_bytes bigint,
    datadir_measured_at timestamp with time zone,
    CONSTRAINT nodes_registration_status_check CHECK (((registration_status)::text = ANY ((ARRAY['pending'::character varying, 'approved'::character varying, 'rejected'::character varying])::text[]))),
    CONSTRAINT nodes_role_check CHECK (((role)::text = ANY ((ARRAY['masternode'::character varying, 'fullnode'::character varying, 'archive'::character varying, 'rpc'::character varying])::text[])))
);


--
-- Name: notifications; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.notifications (
    id bigint NOT NULL,
    type character varying(50) NOT NULL,
    title character varying(255) NOT NULL,
    message text NOT NULL,
    reference_type character varying(50),
    reference_id integer,
    status character varying(20) DEFAULT 'unread'::character varying NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    read_at timestamp with time zone,
    CONSTRAINT notifications_status_check CHECK (((status)::text = ANY (ARRAY['unread'::text, 'read'::text])))
);


--
-- Name: notifications_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.notifications_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: notifications_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.notifications_id_seq OWNED BY skynet.notifications.id;


--
-- Name: oncall_layers; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.oncall_layers (
    id bigint NOT NULL,
    schedule_id bigint NOT NULL,
    layer_index integer DEFAULT 0 NOT NULL,
    rotation_type character varying(10) DEFAULT 'weekly'::character varying NOT NULL,
    participants jsonb DEFAULT '[]'::jsonb NOT NULL,
    start_at timestamp with time zone NOT NULL,
    handoff_interval_days integer DEFAULT 7 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT oncall_layers_handoff_interval_check CHECK ((handoff_interval_days > 0)),
    CONSTRAINT oncall_layers_participants_check CHECK ((jsonb_typeof(participants) = 'array'::text)),
    CONSTRAINT oncall_layers_rotation_type_check CHECK (((rotation_type)::text = ANY ((ARRAY['daily'::character varying, 'weekly'::character varying, 'custom'::character varying])::text[])))
);


--
-- Name: TABLE oncall_layers; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.oncall_layers IS 'Stacked rotation layers per on-call schedule; participants is an ordered jsonb list rotated round-robin once per handoff interval (#637)';


--
-- Name: oncall_layers_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.oncall_layers_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: oncall_layers_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.oncall_layers_id_seq OWNED BY skynet.oncall_layers.id;


--
-- Name: oncall_overrides; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.oncall_overrides (
    id bigint NOT NULL,
    schedule_id bigint NOT NULL,
    user_ref character varying(120) NOT NULL,
    starts_at timestamp with time zone NOT NULL,
    ends_at timestamp with time zone NOT NULL,
    reason text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT oncall_overrides_window_check CHECK ((ends_at > starts_at))
);


--
-- Name: TABLE oncall_overrides; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.oncall_overrides IS 'PTO / swap overrides: while [starts_at, ends_at) covers now the override user replaces the base rotation member (#637)';


--
-- Name: oncall_overrides_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.oncall_overrides_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: oncall_overrides_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.oncall_overrides_id_seq OWNED BY skynet.oncall_overrides.id;


--
-- Name: oncall_schedules; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.oncall_schedules (
    id bigint NOT NULL,
    name character varying(120) NOT NULL,
    description text,
    time_zone character varying(64) DEFAULT 'UTC'::character varying NOT NULL,
    is_active boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE oncall_schedules; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.oncall_schedules IS 'On-call rotation schedules; time_zone is the IANA zone handoff wall-clock times are computed in (#637)';


--
-- Name: oncall_schedules_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.oncall_schedules_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: oncall_schedules_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.oncall_schedules_id_seq OWNED BY skynet.oncall_schedules.id;


--
-- Name: operator_attributions; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.operator_attributions (
    node_key text NOT NULL,
    operator_id bigint NOT NULL,
    source text DEFAULT 'manual'::text NOT NULL,
    confidence numeric(4,3) DEFAULT 1.0 NOT NULL,
    note text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT operator_attributions_confidence_check CHECK (((confidence >= (0)::numeric) AND (confidence <= (1)::numeric))),
    CONSTRAINT operator_attributions_source_check CHECK ((source = ANY (ARRAY['manual'::text, 'registration_address'::text, 'coinbase'::text, 'ip_heuristic'::text])))
);


--
-- Name: TABLE operator_attributions; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.operator_attributions IS 'Node→operator attributions with source tracking (#646); manual attributions override clustering heuristics';


--
-- Name: operator_report_subscriptions; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.operator_report_subscriptions (
    id bigint NOT NULL,
    operator_id bigint NOT NULL,
    email text NOT NULL,
    schedule text DEFAULT 'monthly'::text NOT NULL,
    day_of_month integer DEFAULT 1 NOT NULL,
    sla_target_percent numeric(5,2) DEFAULT 99.90 NOT NULL,
    enabled boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT operator_report_subscriptions_day_of_month_check CHECK (((day_of_month >= 1) AND (day_of_month <= 28))),
    CONSTRAINT operator_report_subscriptions_schedule_check CHECK ((schedule = 'monthly'::text)),
    CONSTRAINT operator_report_subscriptions_sla_target_percent_check CHECK (((sla_target_percent > (0)::numeric) AND (sla_target_percent <= (100)::numeric)))
);


--
-- Name: TABLE operator_report_subscriptions; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.operator_report_subscriptions IS 'Per-operator scheduled report delivery config (#740); monthly PDF/email SLA + rewards digest';


--
-- Name: operator_report_subscriptions_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.operator_report_subscriptions_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: operator_report_subscriptions_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.operator_report_subscriptions_id_seq OWNED BY skynet.operator_report_subscriptions.id;


--
-- Name: operator_reports; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.operator_reports (
    id bigint NOT NULL,
    subscription_id bigint NOT NULL,
    period_start timestamp with time zone NOT NULL,
    period_end timestamp with time zone NOT NULL,
    status text DEFAULT 'generated'::text NOT NULL,
    summary jsonb NOT NULL,
    pdf bytea NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    last_error text,
    generated_at timestamp with time zone DEFAULT now() NOT NULL,
    delivered_at timestamp with time zone,
    CONSTRAINT operator_reports_status_check CHECK ((status = ANY (ARRAY['generated'::text, 'sent'::text, 'failed'::text])))
);


--
-- Name: TABLE operator_reports; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.operator_reports IS 'Generated operator report ledger (#740); status/attempts/last_error drive delivery retries and failure alerts';


--
-- Name: operator_reports_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.operator_reports_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: operator_reports_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.operator_reports_id_seq OWNED BY skynet.operator_reports.id;


--
-- Name: operator_security_assessments; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.operator_security_assessments (
    id bigint NOT NULL,
    operator character varying(120) DEFAULT 'anonymous'::character varying NOT NULL,
    node_id character varying(120),
    answers jsonb DEFAULT '{}'::jsonb NOT NULL,
    score smallint NOT NULL,
    certified_level smallint NOT NULL,
    aspect_scores jsonb DEFAULT '[]'::jsonb NOT NULL,
    gaps jsonb DEFAULT '[]'::jsonb NOT NULL,
    notes text,
    submitted_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT operator_security_assessments_level_check CHECK (((certified_level >= 0) AND (certified_level <= 3))),
    CONSTRAINT operator_security_assessments_score_check CHECK (((score >= 0) AND (score <= 100)))
);


--
-- Name: TABLE operator_security_assessments; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.operator_security_assessments IS 'Issue #684: operator security self-assessment scorecard (CCSS-style) submissions with score, certified level and gap analysis';


--
-- Name: operator_security_assessments_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.operator_security_assessments_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: operator_security_assessments_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.operator_security_assessments_id_seq OWNED BY skynet.operator_security_assessments.id;


--
-- Name: operators; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.operators (
    id bigint NOT NULL,
    slug text NOT NULL,
    name text NOT NULL,
    website text,
    contact text,
    verified boolean DEFAULT false NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE operators; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.operators IS 'Operator registry for operator-weighted diversity (#646); verified=true only via master API key';


--
-- Name: operators_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.operators_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: operators_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.operators_id_seq OWNED BY skynet.operators.id;


--
-- Name: optimization_history; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.optimization_history (
    id integer NOT NULL,
    node_id character varying(64) NOT NULL,
    config_hash character varying(64),
    sync_speed real DEFAULT 0,
    peer_health real DEFAULT 0,
    resource_use real DEFAULT 0,
    composite real DEFAULT 0,
    metadata jsonb DEFAULT '{}'::jsonb,
    created_at timestamp with time zone DEFAULT now()
);


--
-- Name: optimization_history_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.optimization_history_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: optimization_history_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.optimization_history_id_seq OWNED BY skynet.optimization_history.id;


--
-- Name: organizations; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.organizations (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    slug character varying(64) NOT NULL,
    name text NOT NULL,
    is_active boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE organizations; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.organizations IS 'Issue #680: RBAC tenants — users, roles, and SSO providers belong to one organization';


--
-- Name: p2p_peers; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.p2p_peers (
    id bigint NOT NULL,
    node_id character varying(128) DEFAULT ''::character varying NOT NULL,
    enode text,
    ip character varying(45) NOT NULL,
    udp_port integer DEFAULT 0 NOT NULL,
    tcp_port integer DEFAULT 0 NOT NULL,
    client_version character varying(200),
    source character varying(20) DEFAULT 'bootnode'::character varying NOT NULL,
    alive boolean DEFAULT false NOT NULL,
    consecutive_misses integer DEFAULT 0 NOT NULL,
    rtt_ms integer,
    first_seen timestamp with time zone DEFAULT now() NOT NULL,
    last_seen timestamp with time zone,
    last_probed timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: p2p_peers_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.p2p_peers_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: p2p_peers_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.p2p_peers_id_seq OWNED BY skynet.p2p_peers.id;


--
-- Name: peer_chain_fundamentals; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.peer_chain_fundamentals (
    id bigint NOT NULL,
    snapshot_day date NOT NULL,
    snapshot_at timestamp with time zone DEFAULT now() NOT NULL,
    chain character varying(100) NOT NULL,
    tvl_usd numeric(24,2) DEFAULT 0 NOT NULL,
    tvl_rank integer NOT NULL,
    share_of_peer_tvl numeric(12,8) DEFAULT 0 NOT NULL,
    tvl_vs_median numeric(16,8) DEFAULT 0 NOT NULL
);


--
-- Name: peer_chain_fundamentals_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.peer_chain_fundamentals_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: peer_chain_fundamentals_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.peer_chain_fundamentals_id_seq OWNED BY skynet.peer_chain_fundamentals.id;


--
-- Name: peer_injection_log; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.peer_injection_log (
    id bigint NOT NULL,
    node_id uuid NOT NULL,
    injected_count integer DEFAULT 0 NOT NULL,
    failed_count integer DEFAULT 0 NOT NULL,
    source text DEFAULT 'manual'::text NOT NULL,
    injected_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE peer_injection_log; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.peer_injection_log IS 'Append-only log of peer injection events. Each row records how many peers were injected into a node and from which source.';


--
-- Name: peer_injection_log_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.peer_injection_log_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: peer_injection_log_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.peer_injection_log_id_seq OWNED BY skynet.peer_injection_log.id;


--
-- Name: peer_snapshots; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.peer_snapshots (
    id bigint NOT NULL,
    node_id uuid,
    peer_enode text NOT NULL,
    peer_name character varying(200),
    remote_ip character varying(45),
    remote_port integer,
    client_version character varying(200),
    protocols text[],
    direction character varying(10),
    latency_ms integer,
    country character varying(5),
    city character varying(100),
    asn character varying(50),
    score integer DEFAULT 50,
    collected_at timestamp with time zone DEFAULT now(),
    client_type character varying(50)
);


--
-- Name: peer_snapshots_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.peer_snapshots_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: peer_snapshots_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.peer_snapshots_id_seq OWNED BY skynet.peer_snapshots.id;


--
-- Name: peers; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.peers (
    id bigint NOT NULL,
    node_id uuid NOT NULL,
    peer_id text NOT NULL,
    peer_name character varying(200),
    latency_ms integer,
    is_trusted boolean DEFAULT false NOT NULL,
    is_active boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    enode text,
    name text,
    remote_address text,
    direction text,
    protocols jsonb,
    last_seen timestamp with time zone DEFAULT now()
);


--
-- Name: peers_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.peers_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: peers_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.peers_id_seq OWNED BY skynet.peers.id;


--
-- Name: penalty_events; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.penalty_events (
    id bigint NOT NULL,
    address text NOT NULL,
    epoch integer NOT NULL,
    block_number bigint,
    event_type text NOT NULL,
    details jsonb DEFAULT '{}'::jsonb NOT NULL,
    detected_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT penalty_events_event_type_check CHECK ((event_type = ANY (ARRAY['penalized'::text, 'released'::text])))
);


--
-- Name: penalty_events_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.penalty_events_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: penalty_events_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.penalty_events_id_seq OWNED BY skynet.penalty_events.id;


--
-- Name: price_deviation_history; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.price_deviation_history (
    id bigint NOT NULL,
    asset text NOT NULL,
    reference_price numeric(30,10),
    max_deviation_pct numeric(10,4),
    depeg_pct numeric(10,4),
    status text NOT NULL,
    checked_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT price_deviation_history_status_check CHECK ((status = ANY (ARRAY['ok'::text, 'diverged'::text, 'severely_diverged'::text, 'depegged'::text, 'severely_depegged'::text])))
);


--
-- Name: TABLE price_deviation_history; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.price_deviation_history IS 'Deviation/depeg samples per watched asset (#753); 7-day retention';


--
-- Name: price_deviation_history_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.price_deviation_history_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: price_deviation_history_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.price_deviation_history_id_seq OWNED BY skynet.price_deviation_history.id;


--
-- Name: price_feed_sources; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.price_feed_sources (
    asset text NOT NULL,
    source text NOT NULL,
    kind text DEFAULT 'cex'::text NOT NULL,
    price numeric(30,10),
    reachable boolean,
    latency_ms integer,
    fetched_at timestamp with time zone,
    last_error text,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT price_feed_sources_kind_check CHECK ((kind = ANY (ARRAY['cex'::text, 'dex'::text, 'oracle'::text])))
);


--
-- Name: TABLE price_feed_sources; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.price_feed_sources IS 'Latest price per watched asset/source for oracle deviation monitoring (#753)';


--
-- Name: privileged_op_watches; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.privileged_op_watches (
    id bigint NOT NULL,
    address character varying(42) NOT NULL,
    op_type character varying(30) NOT NULL,
    topic0 character varying(66),
    event_signature character varying(200),
    label character varying(120) NOT NULL,
    chain_id integer DEFAULT 50 NOT NULL,
    severity character varying(20) DEFAULT 'critical'::character varying NOT NULL,
    is_active boolean DEFAULT true NOT NULL,
    last_checked_block bigint,
    last_match_at timestamp with time zone,
    last_error text,
    consecutive_failures integer DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT privileged_op_watches_address_check CHECK (((address)::text ~ '^0x[0-9a-fA-F]{40}$'::text)),
    CONSTRAINT privileged_op_watches_op_type_check CHECK (((op_type)::text = ANY ((ARRAY['proxy_upgrade'::character varying, 'owner_change'::character varying, 'admin_change'::character varying, 'signer_change'::character varying, 'param_update'::character varying])::text[]))),
    CONSTRAINT privileged_op_watches_param_topic_check CHECK ((((op_type)::text <> 'param_update'::text) OR (topic0 IS NOT NULL))),
    CONSTRAINT privileged_op_watches_severity_check CHECK (((severity)::text = ANY ((ARRAY['critical'::character varying, 'warning'::character varying, 'info'::character varying])::text[]))),
    CONSTRAINT privileged_op_watches_topic0_check CHECK (((topic0 IS NULL) OR ((topic0)::text ~ '^0x[0-9a-fA-F]{64}$'::text)))
);


--
-- Name: privileged_op_watches_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.privileged_op_watches_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: privileged_op_watches_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.privileged_op_watches_id_seq OWNED BY skynet.privileged_op_watches.id;


--
-- Name: protocol_upgrades; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.protocol_upgrades (
    id integer NOT NULL,
    name character varying(200) NOT NULL,
    network character varying(20) DEFAULT 'mainnet'::character varying NOT NULL,
    target_block bigint,
    target_time timestamp with time zone,
    min_client_versions jsonb DEFAULT '{}'::jsonb NOT NULL,
    status character varying(20) DEFAULT 'scheduled'::character varying NOT NULL,
    notes text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT protocol_upgrades_status_check CHECK (((status)::text = ANY ((ARRAY['scheduled'::character varying, 'active'::character varying, 'completed'::character varying, 'cancelled'::character varying])::text[])))
);


--
-- Name: protocol_upgrades_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.protocol_upgrades_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: protocol_upgrades_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.protocol_upgrades_id_seq OWNED BY skynet.protocol_upgrades.id;


--
-- Name: push_devices; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.push_devices (
    id bigint NOT NULL,
    owner text NOT NULL,
    token text NOT NULL,
    platform text DEFAULT 'unknown'::text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    last_seen_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: push_devices_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.push_devices_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: push_devices_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.push_devices_id_seq OWNED BY skynet.push_devices.id;


--
-- Name: push_tickets; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.push_tickets (
    ticket_id text NOT NULL,
    token text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: qc_metrics; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.qc_metrics (
    id bigint NOT NULL,
    block_number bigint NOT NULL,
    block_hash character varying(66),
    epoch_number integer NOT NULL,
    round_number integer,
    qc_valid boolean DEFAULT false,
    signature_count integer DEFAULT 0,
    threshold_required integer DEFAULT 0,
    time_to_qc_ms integer,
    first_vote_time timestamp with time zone,
    qc_formed_at timestamp with time zone,
    validators_signed text[],
    collected_at timestamp with time zone DEFAULT now()
);


--
-- Name: qc_metrics_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.qc_metrics_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: qc_metrics_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.qc_metrics_id_seq OWNED BY skynet.qc_metrics.id;


--
-- Name: rbac_roles; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.rbac_roles (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    org_id uuid NOT NULL,
    name character varying(64) NOT NULL,
    description text DEFAULT ''::text NOT NULL,
    permissions text[] DEFAULT '{}'::text[] NOT NULL,
    is_builtin boolean DEFAULT false NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE rbac_roles; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.rbac_roles IS 'Issue #680: named permission sets per organization (built-in admin/operator/viewer plus custom roles)';


--
-- Name: rbac_user_roles; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.rbac_user_roles (
    user_id uuid NOT NULL,
    role_id uuid NOT NULL,
    assigned_by text DEFAULT ''::text NOT NULL,
    assigned_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE rbac_user_roles; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.rbac_user_roles IS 'Issue #680: user-to-role assignments with assigning actor for accountability';


--
-- Name: rbac_users; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.rbac_users (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    org_id uuid NOT NULL,
    email text NOT NULL,
    display_name text DEFAULT ''::text NOT NULL,
    is_active boolean DEFAULT true NOT NULL,
    last_login_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE rbac_users; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.rbac_users IS 'Issue #680: organization members; access derived from assigned roles';


--
-- Name: registration_attempts; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.registration_attempts (
    id bigint NOT NULL,
    ip text NOT NULL,
    email text,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: registration_attempts_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.registration_attempts_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: registration_attempts_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.registration_attempts_id_seq OWNED BY skynet.registration_attempts.id;


--
-- Name: relayer_workflow_executions; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.relayer_workflow_executions (
    id bigint NOT NULL,
    workflow_id bigint NOT NULL,
    alert_id bigint,
    trigger_source character varying(10) DEFAULT 'alert'::character varying NOT NULL,
    action character varying(20) NOT NULL,
    chain_id integer NOT NULL,
    target_address character varying(42) NOT NULL,
    calldata text NOT NULL,
    mode character varying(10) NOT NULL,
    status character varying(12) DEFAULT 'pending'::character varying NOT NULL,
    tx_hash character varying(66),
    revert_reason text,
    relayer_response text,
    error text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    completed_at timestamp with time zone,
    CONSTRAINT relayer_workflow_executions_source_check CHECK (((trigger_source)::text = ANY ((ARRAY['alert'::character varying, 'manual'::character varying])::text[]))),
    CONSTRAINT relayer_workflow_executions_status_check CHECK (((status)::text = ANY ((ARRAY['pending'::character varying, 'simulated'::character varying, 'reverted'::character varying, 'dispatched'::character varying, 'failed'::character varying])::text[])))
);


--
-- Name: relayer_workflow_executions_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.relayer_workflow_executions_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: relayer_workflow_executions_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.relayer_workflow_executions_id_seq OWNED BY skynet.relayer_workflow_executions.id;


--
-- Name: relayer_workflows; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.relayer_workflows (
    id bigint NOT NULL,
    name character varying(120) NOT NULL,
    enabled boolean DEFAULT false NOT NULL,
    trigger_rule_types text[] DEFAULT '{}'::text[] NOT NULL,
    min_severity character varying(10) DEFAULT 'critical'::character varying NOT NULL,
    action character varying(20) NOT NULL,
    chain_id integer DEFAULT 50 NOT NULL,
    target_address character varying(42) NOT NULL,
    actor_address character varying(42) NOT NULL,
    param_address character varying(42),
    param_role character varying(66),
    mode character varying(10) DEFAULT 'dry_run'::character varying NOT NULL,
    relayer_url text,
    cooldown_minutes integer DEFAULT 60 NOT NULL,
    notes text,
    last_triggered_at timestamp with time zone,
    trigger_count integer DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT relayer_workflows_action_check CHECK (((action)::text = ANY ((ARRAY['pause'::character varying, 'unpause'::character varying, 'blacklist'::character varying, 'unblacklist'::character varying, 'grant_role'::character varying, 'revoke_role'::character varying])::text[]))),
    CONSTRAINT relayer_workflows_actor_check CHECK (((actor_address)::text ~ '^0x[0-9a-fA-F]{40}$'::text)),
    CONSTRAINT relayer_workflows_chain_check CHECK ((chain_id >= 1)),
    CONSTRAINT relayer_workflows_cooldown_check CHECK ((cooldown_minutes >= 0)),
    CONSTRAINT relayer_workflows_live_needs_relayer_check CHECK ((((mode)::text = 'dry_run'::text) OR (relayer_url IS NOT NULL))),
    CONSTRAINT relayer_workflows_min_severity_check CHECK (((min_severity)::text = ANY ((ARRAY['info'::character varying, 'warning'::character varying, 'critical'::character varying])::text[]))),
    CONSTRAINT relayer_workflows_mode_check CHECK (((mode)::text = ANY ((ARRAY['dry_run'::character varying, 'live'::character varying])::text[]))),
    CONSTRAINT relayer_workflows_param_address_check CHECK (((param_address IS NULL) OR ((param_address)::text ~ '^0x[0-9a-fA-F]{40}$'::text))),
    CONSTRAINT relayer_workflows_param_role_check CHECK (((param_role IS NULL) OR ((param_role)::text ~ '^0x[0-9a-fA-F]{64}$'::text))),
    CONSTRAINT relayer_workflows_target_check CHECK (((target_address)::text ~ '^0x[0-9a-fA-F]{40}$'::text))
);


--
-- Name: relayer_workflows_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.relayer_workflows_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: relayer_workflows_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.relayer_workflows_id_seq OWNED BY skynet.relayer_workflows.id;


--
-- Name: replication_sinks; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.replication_sinks (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    name character varying(100) NOT NULL,
    type character varying(20) NOT NULL,
    config jsonb DEFAULT '{}'::jsonb NOT NULL,
    datasets text[] DEFAULT '{network_health,consensus_health}'::text[] NOT NULL,
    is_active boolean DEFAULT true NOT NULL,
    checkpoints jsonb DEFAULT '{}'::jsonb NOT NULL,
    last_success_at timestamp with time zone,
    last_error text,
    consecutive_failures integer DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT replication_sinks_type_check CHECK (((type)::text = ANY ((ARRAY['s3'::character varying, 'postgres'::character varying, 'http'::character varying, 'kafka'::character varying])::text[])))
);


--
-- Name: TABLE replication_sinks; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.replication_sinks IS 'Issue #697: external replication targets (S3/Postgres) for node-health and consensus-history streams';


--
-- Name: restart_history; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.restart_history (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    node_id uuid NOT NULL,
    restarted_at timestamp with time zone DEFAULT now() NOT NULL,
    reason text,
    restart_type character varying(20) DEFAULT 'soft'::character varying NOT NULL,
    result character varying(20) DEFAULT 'pending'::character varying NOT NULL,
    blocks_before bigint,
    blocks_after bigint,
    client_type character varying(50)
);


--
-- Name: reward_ledger; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.reward_ledger (
    id bigint NOT NULL,
    address text NOT NULL,
    epoch integer NOT NULL,
    checkpoint_block bigint NOT NULL,
    reward_wei numeric(78,0) DEFAULT 0 NOT NULL,
    source text DEFAULT 'chain'::text NOT NULL,
    recorded_at timestamp with time zone DEFAULT now() NOT NULL,
    expected_wei numeric(78,0),
    CONSTRAINT reward_ledger_source_check CHECK ((source = ANY (ARRAY['chain'::text, 'estimated'::text])))
);


--
-- Name: reward_ledger_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.reward_ledger_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: reward_ledger_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.reward_ledger_id_seq OWNED BY skynet.reward_ledger.id;


--
-- Name: reward_payout_audits; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.reward_payout_audits (
    id bigint NOT NULL,
    address text NOT NULL,
    epoch integer NOT NULL,
    checkpoint_block bigint NOT NULL,
    epoch_reward_wei numeric(78,0) NOT NULL,
    voter_pool_wei numeric(78,0) NOT NULL,
    owner_share_wei numeric(78,0) NOT NULL,
    voters_audited integer DEFAULT 0 NOT NULL,
    matched_count integer DEFAULT 0 NOT NULL,
    underpaid_count integer DEFAULT 0 NOT NULL,
    overpaid_count integer DEFAULT 0 NOT NULL,
    missing_count integer DEFAULT 0 NOT NULL,
    unexpected_count integer DEFAULT 0 NOT NULL,
    total_expected_wei numeric(78,0) NOT NULL,
    total_actual_wei numeric(78,0) NOT NULL,
    discrepancy_wei numeric(78,0) DEFAULT 0 NOT NULL,
    status text NOT NULL,
    findings jsonb DEFAULT '[]'::jsonb NOT NULL,
    audited_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT reward_payout_audits_status_check CHECK ((status = ANY (ARRAY['matched'::text, 'mismatch'::text, 'incomplete'::text])))
);


--
-- Name: TABLE reward_payout_audits; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.reward_payout_audits IS 'Voter reward distribution audit runs per (masternode, epoch) (#741); one row per audit with per-voter findings as JSONB';


--
-- Name: reward_payout_audits_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.reward_payout_audits_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: reward_payout_audits_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.reward_payout_audits_id_seq OWNED BY skynet.reward_payout_audits.id;


--
-- Name: reward_shortfalls; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.reward_shortfalls (
    id bigint NOT NULL,
    address text NOT NULL,
    epoch integer NOT NULL,
    checkpoint_block bigint NOT NULL,
    expected_wei numeric(78,0) NOT NULL,
    actual_wei numeric(78,0) DEFAULT 0 NOT NULL,
    shortfall_pct numeric(7,2) NOT NULL,
    alert_id bigint,
    detected_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: reward_shortfalls_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.reward_shortfalls_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: reward_shortfalls_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.reward_shortfalls_id_seq OWNED BY skynet.reward_shortfalls.id;


--
-- Name: rollout_health_gates; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.rollout_health_gates (
    id bigint NOT NULL,
    plan_id integer NOT NULL,
    cohort character varying(16) DEFAULT 'canary'::character varying NOT NULL,
    status character varying(16) DEFAULT 'pending'::character varying NOT NULL,
    node_ids uuid[] DEFAULT '{}'::uuid[] NOT NULL,
    thresholds jsonb DEFAULT '{}'::jsonb NOT NULL,
    results jsonb,
    healthy_percent real,
    evaluated_at timestamp with time zone,
    evaluated_by character varying(120),
    notes text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT rollout_health_gates_cohort_check CHECK (((cohort)::text = ANY ((ARRAY['canary'::character varying, 'fleet'::character varying])::text[]))),
    CONSTRAINT rollout_health_gates_healthy_percent_check CHECK (((healthy_percent IS NULL) OR ((healthy_percent >= (0)::double precision) AND (healthy_percent <= (100)::double precision)))),
    CONSTRAINT rollout_health_gates_status_check CHECK (((status)::text = ANY ((ARRAY['pending'::character varying, 'passed'::character varying, 'failed'::character varying, 'halted'::character varying])::text[])))
);


--
-- Name: rollout_health_gates_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.rollout_health_gates_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: rollout_health_gates_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.rollout_health_gates_id_seq OWNED BY skynet.rollout_health_gates.id;


--
-- Name: rpc_loadtest_runs; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.rpc_loadtest_runs (
    id bigint NOT NULL,
    scenario_id text NOT NULL,
    scenario_version integer NOT NULL,
    seed text NOT NULL,
    endpoint_url text NOT NULL,
    region text DEFAULT 'local'::text NOT NULL,
    started_at timestamp with time zone NOT NULL,
    duration_ms integer NOT NULL,
    total_requests integer NOT NULL,
    concurrency integer NOT NULL,
    ok_count integer NOT NULL,
    error_count integer NOT NULL,
    throughput_rps numeric(12,2),
    latency_p50_ms numeric(12,2),
    latency_p95_ms numeric(12,2),
    latency_p99_ms numeric(12,2),
    summary jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT rpc_loadtest_runs_concurrency_check CHECK ((concurrency >= 1)),
    CONSTRAINT rpc_loadtest_runs_duration_ms_check CHECK ((duration_ms >= 0)),
    CONSTRAINT rpc_loadtest_runs_error_count_check CHECK ((error_count >= 0)),
    CONSTRAINT rpc_loadtest_runs_ok_count_check CHECK ((ok_count >= 0)),
    CONSTRAINT rpc_loadtest_runs_scenario_version_check CHECK ((scenario_version >= 1)),
    CONSTRAINT rpc_loadtest_runs_total_requests_check CHECK ((total_requests >= 1))
);


--
-- Name: TABLE rpc_loadtest_runs; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.rpc_loadtest_runs IS 'Ingested RPC load-test run aggregates (#754); reproducible via scenario_id + scenario_version + pinned seed';


--
-- Name: rpc_loadtest_runs_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.rpc_loadtest_runs_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: rpc_loadtest_runs_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.rpc_loadtest_runs_id_seq OWNED BY skynet.rpc_loadtest_runs.id;


--
-- Name: rpc_meter_events; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.rpc_meter_events (
    id bigint NOT NULL,
    ts timestamp with time zone DEFAULT now() NOT NULL,
    consumer text NOT NULL,
    method text NOT NULL,
    cu integer NOT NULL,
    ok boolean DEFAULT true NOT NULL,
    latency_ms integer,
    endpoint_url text
);


--
-- Name: TABLE rpc_meter_events; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.rpc_meter_events IS 'Issue #704: metered RPC calls with server-side CU weighting and consumer attribution labels';


--
-- Name: rpc_meter_events_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.rpc_meter_events_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: rpc_meter_events_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.rpc_meter_events_id_seq OWNED BY skynet.rpc_meter_events.id;


--
-- Name: rpc_probe_results; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.rpc_probe_results (
    id bigint NOT NULL,
    ts timestamp with time zone DEFAULT now() NOT NULL,
    region text NOT NULL,
    endpoint_url text NOT NULL,
    method text NOT NULL,
    latency_ms integer,
    ok boolean NOT NULL,
    error text,
    block_number bigint
);


--
-- Name: rpc_probe_results_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.rpc_probe_results_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: rpc_probe_results_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.rpc_probe_results_id_seq OWNED BY skynet.rpc_probe_results.id;


--
-- Name: rum_events; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.rum_events (
    id bigint NOT NULL,
    page text DEFAULT '/'::text NOT NULL,
    metric text NOT NULL,
    value double precision NOT NULL,
    rating text,
    navigation_type text,
    metric_id text,
    session_id text,
    user_agent text,
    occurred_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT rum_events_metric_check CHECK ((metric = ANY (ARRAY['CLS'::text, 'FCP'::text, 'FID'::text, 'INP'::text, 'LCP'::text, 'TTFB'::text]))),
    CONSTRAINT rum_events_rating_check CHECK ((rating = ANY (ARRAY['good'::text, 'needs-improvement'::text, 'poor'::text])))
);


--
-- Name: TABLE rum_events; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.rum_events IS 'Issue #692: persisted web-vitals RUM beacons (CLS/FCP/FID/INP/LCP/TTFB) from the dashboard client';


--
-- Name: rum_events_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.rum_events_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: rum_events_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.rum_events_id_seq OWNED BY skynet.rum_events.id;


--
-- Name: runbook_runs; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.runbook_runs (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    runbook_id uuid NOT NULL,
    node_id uuid,
    node_name character varying(100),
    trigger_alert_id bigint,
    trigger_type character varying(50) NOT NULL,
    mode character varying(10) NOT NULL,
    status character varying(20) DEFAULT 'running'::character varying NOT NULL,
    current_step integer DEFAULT 0,
    trigger_block_height bigint,
    pending_action character varying(50),
    approval_requested_at timestamp with time zone,
    approved_by character varying(100),
    log jsonb DEFAULT '[]'::jsonb NOT NULL,
    next_wake_at timestamp with time zone,
    started_at timestamp with time zone DEFAULT now(),
    completed_at timestamp with time zone,
    pending_params jsonb,
    rolled_back_by character varying(100),
    rolled_back_at timestamp with time zone,
    CONSTRAINT runbook_runs_status_check CHECK (((status)::text = ANY ((ARRAY['running'::character varying, 'awaiting_approval'::character varying, 'completed'::character varying, 'failed'::character varying, 'aborted'::character varying, 'rejected'::character varying, 'rolled_back'::character varying])::text[])))
);


--
-- Name: runbooks; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.runbooks (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    slug character varying(50) NOT NULL,
    name character varying(150) NOT NULL,
    description text,
    trigger_type character varying(50) NOT NULL,
    mode character varying(10) DEFAULT 'dry-run'::character varying NOT NULL,
    steps jsonb NOT NULL,
    approval_timeout_minutes integer DEFAULT 15,
    is_active boolean DEFAULT true,
    created_at timestamp with time zone DEFAULT now(),
    updated_at timestamp with time zone DEFAULT now(),
    blast_radius character varying(10) DEFAULT 'node'::character varying NOT NULL,
    source_script character varying(200),
    CONSTRAINT runbooks_blast_radius_check CHECK (((blast_radius)::text = ANY ((ARRAY['node'::character varying, 'service'::character varying, 'network'::character varying])::text[]))),
    CONSTRAINT runbooks_mode_check CHECK (((mode)::text = ANY ((ARRAY['dry-run'::character varying, 'live'::character varying])::text[])))
);


--
-- Name: sanctions_screening_matches; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.sanctions_screening_matches (
    id bigint NOT NULL,
    address text NOT NULL,
    observation_kind character varying(32) NOT NULL,
    severity character varying(16) NOT NULL,
    source text NOT NULL,
    list_entry text,
    node_id text DEFAULT ''::text NOT NULL,
    label text DEFAULT ''::text NOT NULL,
    first_seen_at timestamp with time zone DEFAULT now() NOT NULL,
    last_seen_at timestamp with time zone DEFAULT now() NOT NULL,
    resolved_at timestamp with time zone,
    CONSTRAINT sanctions_screening_matches_kind_check CHECK (((observation_kind)::text = ANY ((ARRAY['validator_coinbase'::character varying, 'validator_owner'::character varying, 'peer_coinbase'::character varying])::text[]))),
    CONSTRAINT sanctions_screening_matches_severity_check CHECK (((severity)::text = ANY ((ARRAY['critical'::character varying, 'warning'::character varying])::text[])))
);


--
-- Name: TABLE sanctions_screening_matches; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.sanctions_screening_matches IS 'Issue #669: sanctions-list matches against validator coinbase/owner and fleet peer coinbase addresses';


--
-- Name: sanctions_screening_matches_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.sanctions_screening_matches_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: sanctions_screening_matches_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.sanctions_screening_matches_id_seq OWNED BY skynet.sanctions_screening_matches.id;


--
-- Name: sanctions_screening_runs; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.sanctions_screening_runs (
    id bigint NOT NULL,
    screened_at timestamp with time zone DEFAULT now() NOT NULL,
    duration_ms integer,
    addresses_screened integer DEFAULT 0 NOT NULL,
    validators_screened integer DEFAULT 0 NOT NULL,
    peers_screened integer DEFAULT 0 NOT NULL,
    list_entries integer DEFAULT 0 NOT NULL,
    lists_fetched integer DEFAULT 0 NOT NULL,
    lists_failed integer DEFAULT 0 NOT NULL,
    flagged_count integer DEFAULT 0 NOT NULL,
    flagged_validator_count integer DEFAULT 0 NOT NULL
);


--
-- Name: TABLE sanctions_screening_runs; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.sanctions_screening_runs IS 'Issue #669: per-scan screening run history powering the decentralization-panel transparency stat';


--
-- Name: sanctions_screening_runs_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.sanctions_screening_runs_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: sanctions_screening_runs_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.sanctions_screening_runs_id_seq OWNED BY skynet.sanctions_screening_runs.id;


--
-- Name: sandwich_attacks; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.sandwich_attacks (
    id bigint NOT NULL,
    attacker character varying(42) NOT NULL,
    victim character varying(42) DEFAULT ''::character varying NOT NULL,
    block_number bigint NOT NULL,
    frontrun_tx_hash character varying(66) NOT NULL,
    victim_tx_hash character varying(66) NOT NULL,
    backrun_tx_hash character varying(66) NOT NULL,
    pair_key character varying(90) NOT NULL,
    confidence integer DEFAULT 0 NOT NULL,
    severity character varying(10) DEFAULT 'warning'::character varying NOT NULL,
    details jsonb DEFAULT '{}'::jsonb NOT NULL,
    detected_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT sandwich_attacks_confidence_check CHECK (((confidence >= 0) AND (confidence <= 100))),
    CONSTRAINT sandwich_attacks_severity_check CHECK (((severity)::text = ANY ((ARRAY['critical'::character varying, 'warning'::character varying])::text[])))
);


--
-- Name: TABLE sandwich_attacks; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.sandwich_attacks IS 'Sandwich-attack heuristic evidence on XDC DEX swaps (issue #744)';


--
-- Name: COLUMN sandwich_attacks.attacker; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.sandwich_attacks.attacker IS 'Sender of both bracket legs (lowercase 0x form)';


--
-- Name: COLUMN sandwich_attacks.victim; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.sandwich_attacks.victim IS 'Sender of the bracketed swap, empty string when unparseable';


--
-- Name: COLUMN sandwich_attacks.pair_key; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.sandwich_attacks.pair_key IS 'Canonical unordered pair key: the two swap-path endpoint addresses, sorted, joined with |';


--
-- Name: COLUMN sandwich_attacks.confidence; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.sandwich_attacks.confidence IS 'Heuristic confidence 0-100 (structural bracket + gas-price signals)';


--
-- Name: COLUMN sandwich_attacks.details; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.sandwich_attacks.details IS 'Detector evidence payload (tokens, direction, gas prices, positions, …)';


--
-- Name: sandwich_attacks_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.sandwich_attacks_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: sandwich_attacks_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.sandwich_attacks_id_seq OWNED BY skynet.sandwich_attacks.id;


--
-- Name: saved_queries; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.saved_queries (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    name character varying(120) NOT NULL,
    description text,
    definition jsonb NOT NULL,
    created_by character varying(100),
    share_token character varying(32),
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE saved_queries; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.saved_queries IS 'Dune-style saved query-builder views; definition is an allowlisted query plan compiled to parameterised SQL (#632)';


--
-- Name: COLUMN saved_queries.share_token; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON COLUMN skynet.saved_queries.share_token IS '192-bit base64url capability token; non-NULL makes results public at /api/v1/shared-queries/<token> (#632)';


--
-- Name: schema_migrations; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.schema_migrations (
    id integer NOT NULL,
    name character varying(255) NOT NULL,
    applied_at timestamp with time zone DEFAULT now()
);


--
-- Name: schema_migrations_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.schema_migrations_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: schema_migrations_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.schema_migrations_id_seq OWNED BY skynet.schema_migrations.id;


--
-- Name: sealing_stats; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.sealing_stats (
    epoch integer NOT NULL,
    masternode character varying(66) NOT NULL,
    assigned_slots integer DEFAULT 0 NOT NULL,
    sealed_slots integer DEFAULT 0 NOT NULL,
    missed_slots integer DEFAULT 0 NOT NULL,
    seal_rate numeric(5,2) DEFAULT 0 NOT NULL,
    source character varying(16) DEFAULT 'computed'::character varying NOT NULL,
    computed_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: security_audits; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.security_audits (
    id bigint NOT NULL,
    audit_id text NOT NULL,
    firm text NOT NULL,
    scope text NOT NULL,
    audit_date date,
    report_url text NOT NULL,
    status character varying(16) NOT NULL,
    findings_critical integer DEFAULT 0 NOT NULL,
    findings_high integer DEFAULT 0 NOT NULL,
    findings_medium integer DEFAULT 0 NOT NULL,
    findings_low integer DEFAULT 0 NOT NULL,
    source text DEFAULT 'operator'::text NOT NULL,
    notes text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT security_audits_findings_check CHECK (((findings_critical >= 0) AND (findings_high >= 0) AND (findings_medium >= 0) AND (findings_low >= 0))),
    CONSTRAINT security_audits_status_check CHECK (((status)::text = ANY ((ARRAY['completed'::character varying, 'in-progress'::character varying, 'planned'::character varying])::text[])))
);


--
-- Name: TABLE security_audits; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.security_audits IS 'Issue #665: operator-registered security audits, merged with the curated in-git registry';


--
-- Name: security_audits_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.security_audits_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: security_audits_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.security_audits_id_seq OWNED BY skynet.security_audits.id;


--
-- Name: security_disclosures; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.security_disclosures (
    id bigint NOT NULL,
    advisory_id text NOT NULL,
    title text NOT NULL,
    severity character varying(16) NOT NULL,
    url text,
    source text NOT NULL,
    published_at timestamp with time zone,
    first_seen_at timestamp with time zone DEFAULT now() NOT NULL,
    last_seen_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT security_disclosures_severity_check CHECK (((severity)::text = ANY ((ARRAY['critical'::character varying, 'high'::character varying, 'medium'::character varying, 'low'::character varying, 'info'::character varying])::text[])))
);


--
-- Name: TABLE security_disclosures; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.security_disclosures IS 'Issue #665: security advisories observed on enabled bug-bounty/disclosure feeds';


--
-- Name: security_disclosures_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.security_disclosures_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: security_disclosures_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.security_disclosures_id_seq OWNED BY skynet.security_disclosures.id;


--
-- Name: security_response_drills; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.security_response_drills (
    id bigint NOT NULL,
    name character varying(120) NOT NULL,
    action character varying(20) NOT NULL,
    chain_id integer DEFAULT 50 NOT NULL,
    target_address character varying(42) NOT NULL,
    actor_address character varying(42) NOT NULL,
    param_address character varying(42),
    param_role character varying(66),
    rehearsal_rpc_url text,
    notes text,
    status character varying(16) DEFAULT 'pending'::character varying NOT NULL,
    revert_reason text,
    gas_estimate bigint,
    block_number bigint,
    executed_at timestamp with time zone,
    executed_by character varying(120),
    last_error text,
    run_count integer DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT security_response_drills_action_check CHECK (((action)::text = ANY ((ARRAY['pause'::character varying, 'unpause'::character varying, 'blacklist'::character varying, 'unblacklist'::character varying, 'grant_role'::character varying, 'revoke_role'::character varying])::text[]))),
    CONSTRAINT security_response_drills_actor_check CHECK (((actor_address)::text ~ '^0x[0-9a-fA-F]{40}$'::text)),
    CONSTRAINT security_response_drills_chain_check CHECK ((chain_id >= 1)),
    CONSTRAINT security_response_drills_param_address_check CHECK (((param_address IS NULL) OR ((param_address)::text ~ '^0x[0-9a-fA-F]{40}$'::text))),
    CONSTRAINT security_response_drills_param_role_check CHECK (((param_role IS NULL) OR ((param_role)::text ~ '^0x[0-9a-fA-F]{64}$'::text))),
    CONSTRAINT security_response_drills_status_check CHECK (((status)::text = ANY ((ARRAY['pending'::character varying, 'passed'::character varying, 'reverted'::character varying, 'failed'::character varying])::text[]))),
    CONSTRAINT security_response_drills_target_check CHECK (((target_address)::text ~ '^0x[0-9a-fA-F]{40}$'::text))
);


--
-- Name: security_response_drills_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.security_response_drills_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: security_response_drills_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.security_response_drills_id_seq OWNED BY skynet.security_response_drills.id;


--
-- Name: self_metrics; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.self_metrics (
    metric text NOT NULL,
    value double precision NOT NULL,
    detail jsonb DEFAULT '{}'::jsonb NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE self_metrics; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.self_metrics IS 'SkyNet self-monitoring samples (ingestor/collector/WS meta-metrics); written by collector + ws-server, read by /api/v1/health and /api/v1/self-monitoring (#690)';


--
-- Name: share_links; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.share_links (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    token text NOT NULL,
    label text,
    created_by text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    expires_at timestamp with time zone,
    revoked_at timestamp with time zone
);


--
-- Name: sla_breaches; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.sla_breaches (
    id bigint NOT NULL,
    sla_id bigint NOT NULL,
    window_start timestamp with time zone NOT NULL,
    window_end timestamp with time zone NOT NULL,
    target_percent real NOT NULL,
    attained_percent real NOT NULL,
    sample_count integer NOT NULL,
    passing_count integer NOT NULL,
    status text DEFAULT 'open'::text NOT NULL,
    detected_at timestamp with time zone DEFAULT now() NOT NULL,
    resolved_at timestamp with time zone,
    CONSTRAINT sla_breaches_status_check CHECK ((status = ANY (ARRAY['open'::text, 'resolved'::text])))
);


--
-- Name: TABLE sla_breaches; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.sla_breaches IS 'SLA breach history (#435); one row per failing evaluation window, resolved on recovery';


--
-- Name: sla_breaches_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.sla_breaches_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: sla_breaches_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.sla_breaches_id_seq OWNED BY skynet.sla_breaches.id;


--
-- Name: sla_definitions; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.sla_definitions (
    id bigint NOT NULL,
    name text NOT NULL,
    description text,
    node_id uuid,
    metric text NOT NULL,
    comparator text NOT NULL,
    threshold double precision NOT NULL,
    target_percent real NOT NULL,
    window_seconds integer NOT NULL,
    report_schedule text DEFAULT 'none'::text NOT NULL,
    enabled boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT sla_definitions_comparator_check CHECK ((comparator = ANY (ARRAY['gte'::text, 'lte'::text]))),
    CONSTRAINT sla_definitions_metric_check CHECK ((metric = ANY (ARRAY['availability'::text, 'sync_percent'::text, 'rpc_latency_ms'::text, 'peer_count'::text]))),
    CONSTRAINT sla_definitions_report_schedule_check CHECK ((report_schedule = ANY (ARRAY['none'::text, 'daily'::text, 'weekly'::text, 'monthly'::text]))),
    CONSTRAINT sla_definitions_target_percent_check CHECK (((target_percent > (0)::double precision) AND (target_percent <= (100)::double precision))),
    CONSTRAINT sla_definitions_window_seconds_check CHECK (((window_seconds >= 3600) AND (window_seconds <= 7776000)))
);


--
-- Name: TABLE sla_definitions; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.sla_definitions IS 'Custom SLA definitions (#435); node_id NULL = fleet-wide, evaluated against skynet.node_metrics by /api/cron/sla-check';


--
-- Name: sla_definitions_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.sla_definitions_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: sla_definitions_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.sla_definitions_id_seq OWNED BY skynet.sla_definitions.id;


--
-- Name: sla_reports; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.sla_reports (
    id bigint NOT NULL,
    sla_id bigint,
    schedule text DEFAULT 'ad_hoc'::text NOT NULL,
    period_start timestamp with time zone NOT NULL,
    period_end timestamp with time zone NOT NULL,
    attained_percent real,
    breach_count integer DEFAULT 0 NOT NULL,
    summary jsonb NOT NULL,
    generated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT sla_reports_schedule_check CHECK ((schedule = ANY (ARRAY['ad_hoc'::text, 'daily'::text, 'weekly'::text, 'monthly'::text])))
);


--
-- Name: TABLE sla_reports; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.sla_reports IS 'Generated SLA/compliance report summaries (#435); sla_id NULL = consolidated fleet report, rendered to CSV/PDF on export';


--
-- Name: sla_reports_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.sla_reports_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: sla_reports_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.sla_reports_id_seq OWNED BY skynet.sla_reports.id;


--
-- Name: snapshot_watchdog; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.snapshot_watchdog (
    endpoint text NOT NULL,
    url text NOT NULL,
    reachable boolean,
    last_modified_at timestamp with time zone,
    size_bytes bigint,
    previous_size_bytes bigint,
    status text DEFAULT 'unknown'::text NOT NULL,
    checked_at timestamp with time zone,
    last_error text,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE snapshot_watchdog; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.snapshot_watchdog IS 'Freshness state of official XDC snapshot downloads; polled by the SnapshotWatchdog job (#728)';


--
-- Name: sso_providers; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.sso_providers (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    org_id uuid NOT NULL,
    name character varying(64) NOT NULL,
    protocol character varying(8) NOT NULL,
    issuer_url text NOT NULL,
    client_id text NOT NULL,
    client_secret_ref text DEFAULT ''::text NOT NULL,
    is_enabled boolean DEFAULT false NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT sso_providers_protocol_check CHECK (((protocol)::text = ANY ((ARRAY['oidc'::character varying, 'saml'::character varying])::text[])))
);


--
-- Name: TABLE sso_providers; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.sso_providers IS 'Issue #680: per-org SSO provider configuration (secrets by reference only)';


--
-- Name: stall_predictions; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.stall_predictions (
    id bigint NOT NULL,
    node_id uuid NOT NULL,
    episode_id uuid NOT NULL,
    level character varying(20) NOT NULL,
    eta_minutes integer,
    confidence real DEFAULT 0 NOT NULL,
    reason_codes text[] DEFAULT '{}'::text[] NOT NULL,
    current_rate_per_min real,
    baseline_rate_per_min real,
    fleet_median_rate_per_min real,
    predicted_at timestamp with time zone DEFAULT now() NOT NULL,
    stall_occurred boolean,
    outcome_recorded_at timestamp with time zone,
    CONSTRAINT stall_predictions_level_check CHECK (((level)::text = ANY ((ARRAY['watch'::character varying, 'predicted'::character varying])::text[])))
);


--
-- Name: stall_predictions_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.stall_predictions_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: stall_predictions_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.stall_predictions_id_seq OWNED BY skynet.stall_predictions.id;


--
-- Name: stats_blocks; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.stats_blocks (
    chain_id integer NOT NULL,
    number bigint NOT NULL,
    hash character varying(66) NOT NULL,
    miner character varying(66),
    tx_count integer,
    gas_used bigint,
    gas_limit bigint,
    difficulty numeric,
    block_ts timestamp with time zone,
    first_seen_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: status_page_updates; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.status_page_updates (
    id bigint NOT NULL,
    incident_id bigint,
    summary_id bigint,
    title text NOT NULL,
    body text NOT NULL,
    published_by character varying(100) DEFAULT 'system'::character varying NOT NULL,
    published_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: status_page_updates_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.status_page_updates_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: status_page_updates_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.status_page_updates_id_seq OWNED BY skynet.status_page_updates.id;


--
-- Name: status_subscribers; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.status_subscribers (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    channel character varying(10) NOT NULL,
    target text NOT NULL,
    status character varying(12) DEFAULT 'pending'::character varying NOT NULL,
    verification_token_hash text NOT NULL,
    unsubscribe_token_hash text NOT NULL,
    verified_at timestamp with time zone,
    unsubscribed_at timestamp with time zone,
    expires_at timestamp with time zone NOT NULL,
    failure_count integer DEFAULT 0 NOT NULL,
    last_notified_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT status_subscribers_channel_check CHECK (((channel)::text = ANY ((ARRAY['webhook'::character varying, 'telegram'::character varying])::text[]))),
    CONSTRAINT status_subscribers_status_check CHECK (((status)::text = ANY ((ARRAY['pending'::character varying, 'active'::character varying, 'unsubscribed'::character varying])::text[])))
);


--
-- Name: threat_intel_matches; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.threat_intel_matches (
    id bigint NOT NULL,
    ioc_type character varying(16) NOT NULL,
    ioc_value text NOT NULL,
    severity character varying(16) NOT NULL,
    source text NOT NULL,
    description text,
    observation_kind character varying(32) NOT NULL,
    node_id text DEFAULT ''::text NOT NULL,
    label text DEFAULT ''::text NOT NULL,
    first_seen_at timestamp with time zone DEFAULT now() NOT NULL,
    last_seen_at timestamp with time zone DEFAULT now() NOT NULL,
    resolved_at timestamp with time zone,
    CONSTRAINT threat_intel_matches_ioc_type_check CHECK (((ioc_type)::text = ANY ((ARRAY['ipv4'::character varying, 'domain'::character varying, 'address'::character varying])::text[]))),
    CONSTRAINT threat_intel_matches_kind_check CHECK (((observation_kind)::text = ANY ((ARRAY['peer_ip'::character varying, 'watched_address'::character varying])::text[]))),
    CONSTRAINT threat_intel_matches_severity_check CHECK (((severity)::text = ANY ((ARRAY['critical'::character varying, 'warning'::character varying])::text[])))
);


--
-- Name: TABLE threat_intel_matches; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.threat_intel_matches IS 'Issue #687: threat-intel indicator matches against observed peer IPs and watched contract addresses';


--
-- Name: threat_intel_matches_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.threat_intel_matches_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: threat_intel_matches_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.threat_intel_matches_id_seq OWNED BY skynet.threat_intel_matches.id;


--
-- Name: token_vesting_schedules; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.token_vesting_schedules (
    id bigint NOT NULL,
    token_symbol character varying(20) NOT NULL,
    label character varying(120) NOT NULL,
    chain_id integer DEFAULT 50 NOT NULL,
    decimals integer DEFAULT 18 NOT NULL,
    total_amount numeric(78,0) NOT NULL,
    tge_amount numeric(78,0) DEFAULT 0 NOT NULL,
    start_at timestamp with time zone NOT NULL,
    cliff_at timestamp with time zone,
    end_at timestamp with time zone NOT NULL,
    "interval" character varying(20) DEFAULT 'monthly'::character varying NOT NULL,
    notes text,
    is_active boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT token_vesting_schedules_amounts_check CHECK (((total_amount > (0)::numeric) AND (tge_amount >= (0)::numeric) AND (tge_amount <= total_amount))),
    CONSTRAINT token_vesting_schedules_cliff_check CHECK (((cliff_at IS NULL) OR ((cliff_at >= start_at) AND (cliff_at <= end_at)))),
    CONSTRAINT token_vesting_schedules_decimals_check CHECK (((decimals >= 0) AND (decimals <= 36))),
    CONSTRAINT token_vesting_schedules_interval_check CHECK ((("interval")::text = ANY ((ARRAY['once'::character varying, 'monthly'::character varying, 'quarterly'::character varying])::text[]))),
    CONSTRAINT token_vesting_schedules_window_check CHECK ((end_at > start_at))
);


--
-- Name: TABLE token_vesting_schedules; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.token_vesting_schedules IS 'Issue #689: token unlock/vesting schedules rendered on the dashboard timeline (/token-unlocks)';


--
-- Name: token_vesting_schedules_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.token_vesting_schedules_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: token_vesting_schedules_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.token_vesting_schedules_id_seq OWNED BY skynet.token_vesting_schedules.id;


--
-- Name: tps_records; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.tps_records (
    chain_id integer NOT NULL,
    kind text NOT NULL,
    tps double precision NOT NULL,
    block_from bigint NOT NULL,
    block_to bigint NOT NULL,
    tx_count bigint NOT NULL,
    seconds double precision NOT NULL,
    block_ts timestamp with time zone,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT tps_records_kind_check CHECK ((kind = ANY (ARRAY['block'::text, 'window30'::text, 'window150'::text])))
);


--
-- Name: treasury_wallets; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.treasury_wallets (
    id bigint NOT NULL,
    address character varying(42) NOT NULL,
    label character varying(120) NOT NULL,
    chain_id integer DEFAULT 50 NOT NULL,
    wallet_type character varying(10) DEFAULT 'safe'::character varying NOT NULL,
    outflow_threshold_wei numeric(78,0) DEFAULT 0 NOT NULL,
    severity character varying(20) DEFAULT 'critical'::character varying NOT NULL,
    is_active boolean DEFAULT true NOT NULL,
    last_balance_wei numeric(78,0),
    last_balance_at timestamp with time zone,
    owners jsonb,
    threshold integer,
    modules jsonb,
    guard character varying(42),
    last_config_change_at timestamp with time zone,
    last_checked_block bigint,
    last_error text,
    consecutive_failures integer DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT treasury_wallets_address_check CHECK (((address)::text ~ '^0x[0-9a-fA-F]{40}$'::text)),
    CONSTRAINT treasury_wallets_guard_check CHECK (((guard IS NULL) OR ((guard)::text ~ '^0x[0-9a-fA-F]{40}$'::text))),
    CONSTRAINT treasury_wallets_outflow_threshold_check CHECK ((outflow_threshold_wei >= (0)::numeric)),
    CONSTRAINT treasury_wallets_severity_check CHECK (((severity)::text = ANY ((ARRAY['critical'::character varying, 'warning'::character varying, 'info'::character varying])::text[]))),
    CONSTRAINT treasury_wallets_threshold_check CHECK (((threshold IS NULL) OR (threshold >= 0))),
    CONSTRAINT treasury_wallets_wallet_type_check CHECK (((wallet_type)::text = ANY ((ARRAY['safe'::character varying, 'eoa'::character varying])::text[])))
);


--
-- Name: treasury_wallets_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.treasury_wallets_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: treasury_wallets_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.treasury_wallets_id_seq OWNED BY skynet.treasury_wallets.id;


--
-- Name: upgrade_alert_sent; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.upgrade_alert_sent (
    chain_id integer NOT NULL,
    upgrade_id text NOT NULL,
    offset_hours integer NOT NULL,
    sent_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: upgrade_plan_audit_log; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.upgrade_plan_audit_log (
    id bigint NOT NULL,
    plan_id integer NOT NULL,
    action character varying(50) NOT NULL,
    actor character varying(100) NOT NULL,
    details jsonb,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: upgrade_plan_audit_log_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.upgrade_plan_audit_log_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: upgrade_plan_audit_log_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.upgrade_plan_audit_log_id_seq OWNED BY skynet.upgrade_plan_audit_log.id;


--
-- Name: upgrade_plan_node_progress; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.upgrade_plan_node_progress (
    id bigint NOT NULL,
    plan_id integer NOT NULL,
    node_id uuid NOT NULL,
    status character varying(20) DEFAULT 'pending'::character varying NOT NULL,
    previous_version character varying(100),
    target_version character varying(100),
    started_at timestamp with time zone,
    completed_at timestamp with time zone,
    result jsonb,
    error_message text,
    CONSTRAINT upgrade_plan_node_progress_status_check CHECK (((status)::text = ANY (ARRAY['pending'::text, 'in_progress'::text, 'completed'::text, 'failed'::text, 'skipped'::text])))
);


--
-- Name: upgrade_plan_node_progress_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.upgrade_plan_node_progress_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: upgrade_plan_node_progress_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.upgrade_plan_node_progress_id_seq OWNED BY skynet.upgrade_plan_node_progress.id;


--
-- Name: upgrade_plans; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.upgrade_plans (
    id integer NOT NULL,
    name character varying(200) NOT NULL,
    target_version character varying(50),
    strategy character varying(20) DEFAULT 'rolling'::character varying,
    node_ids uuid[],
    status character varying(20) DEFAULT 'planned'::character varying,
    scheduled_at timestamp with time zone,
    started_at timestamp with time zone,
    completed_at timestamp with time zone,
    notes text,
    created_at timestamp with time zone DEFAULT now(),
    paused_at timestamp with time zone,
    cancelled_at timestamp with time zone
);


--
-- Name: upgrade_plans_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.upgrade_plans_id_seq
    AS integer
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: upgrade_plans_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.upgrade_plans_id_seq OWNED BY skynet.upgrade_plans.id;


--
-- Name: v_current_consensus; Type: VIEW; Schema: skynet; Owner: -
--

CREATE VIEW skynet.v_current_consensus AS
 SELECT block_height,
    consensus_epoch AS epoch_number,
    consensus_round AS round_number,
    qc_valid,
    qc_signatures,
    qc_threshold,
    vote_count,
    vote_participation_percent,
    gap_block_detected,
    block_producer,
    expected_block_producer,
    collected_at
   FROM skynet.node_metrics nm
  WHERE (collected_at = ( SELECT max(node_metrics.collected_at) AS max
           FROM skynet.node_metrics
          WHERE (node_metrics.block_height IS NOT NULL)));


--
-- Name: v_stats_charts; Type: VIEW; Schema: skynet; Owner: -
--

CREATE VIEW skynet.v_stats_charts AS
 WITH ranked AS (
         SELECT stats_blocks.chain_id,
            stats_blocks.number,
            stats_blocks.hash,
            stats_blocks.miner,
            stats_blocks.difficulty,
            stats_blocks.tx_count,
            stats_blocks.gas_used,
            stats_blocks.block_ts,
            stats_blocks.first_seen_at,
            row_number() OVER (PARTITION BY stats_blocks.chain_id ORDER BY stats_blocks.number DESC, stats_blocks.hash) AS rn,
            lag(stats_blocks.block_ts) OVER (PARTITION BY stats_blocks.chain_id ORDER BY stats_blocks.number, stats_blocks.hash) AS prev_ts
           FROM skynet.stats_blocks
          WHERE ((stats_blocks.number > 0) AND (stats_blocks.block_ts > '2001-01-01 00:00:00+00'::timestamp with time zone) AND (stats_blocks.first_seen_at >= (now() - '01:00:00'::interval)) AND (stats_blocks.block_ts >= (now() - '1 day'::interval)) AND (stats_blocks.block_ts >= (stats_blocks.first_seen_at - '00:10:00'::interval)))
        )
 SELECT chain_id,
    number,
    hash,
    miner,
        CASE
            WHEN ((rn < 40) AND (prev_ts IS NOT NULL) AND (block_ts > prev_ts) AND ((block_ts - prev_ts) <= '00:02:00'::interval)) THEN (EXTRACT(epoch FROM (block_ts - prev_ts)) * (1000)::numeric)
            ELSE NULL::numeric
        END AS block_time_ms,
    difficulty,
    tx_count,
    gas_used,
    block_ts,
    first_seen_at
   FROM ranked
  WHERE (rn <= 40);


--
-- Name: v_stats_nodes; Type: VIEW; Schema: skynet; Owner: -
--

CREATE VIEW skynet.v_stats_nodes AS
 SELECT DISTINCT ON (chain_id, name) name,
    chain_id,
    network,
    node_ip,
    coinbase,
    client_type,
    client_version,
    block_height,
    block_hash,
    peer_count,
    pending_tx,
    gas_price,
    gas_used,
    gas_limit,
    rpc_latency_ms,
    is_syncing,
    is_active,
    mining,
    uptime_percent,
    last_committed_number,
    last_committed_round,
    last_committed_hash,
    propagation_ms,
    location_lat,
    location_lng,
    location_country,
    last_seen,
    tx_pool_queued,
    sync_mode,
    gc_mode,
    state_scheme,
    datadir_bytes,
    datadir_measured_at,
    db_chaindata_size,
    last_heartbeat,
    sync_percent,
    sync_start_block,
    sync_target_block
   FROM ( SELECT n.name,
            n.chain_id,
            n.network,
            COALESCE(NULLIF((n.node_ip)::text, ''::text), host(n.ipv4)) AS node_ip,
            n.coinbase,
            n.client_type,
            n.client_version,
            NULLIF(
                CASE
                    WHEN ((lm.block_height IS NULL) OR (n.block_height >= lm.block_height)) THEN n.block_height
                    ELSE lm.block_height
                END, 0) AS block_height,
                CASE
                    WHEN ((lm.block_height IS NULL) OR (n.block_height >= lm.block_height)) THEN COALESCE(n.block_hash, lm.block_hash)
                    ELSE lm.block_hash
                END AS block_hash,
            COALESCE(lm.peer_count, n.peer_count) AS peer_count,
            COALESCE(lm.tx_pool_pending, n.pending_tx) AS pending_tx,
            lm.gas_price,
            lm.gas_used,
            lm.gas_limit,
            lm.rpc_latency_ms,
            COALESCE(lm.is_syncing, n.is_syncing) AS is_syncing,
            (n.is_active AND (n.last_seen >= (now() - '00:05:00'::interval))) AS is_active,
            n.mining,
            n.uptime_percent,
            n.last_committed_number,
            n.last_committed_round,
            n.last_committed_hash,
                CASE
                    WHEN ((sb.first_seen_at IS NOT NULL) AND (lm.block_received_at IS NOT NULL) AND (n.last_seen >= (now() - '00:05:00'::interval))) THEN GREATEST((0)::numeric, (EXTRACT(epoch FROM (lm.block_received_at - sb.first_seen_at)) * (1000)::numeric))
                    ELSE NULL::numeric
                END AS propagation_ms,
            n.location_lat,
            n.location_lng,
            n.location_country,
            n.last_seen,
            lm.tx_pool_queued,
            n.sync_mode,
            n.gc_mode,
            n.state_scheme,
            n.datadir_bytes,
            n.datadir_measured_at,
            n.db_chaindata_size,
            n.last_heartbeat,
            n.sync_percent,
            n.sync_start_block,
            n.sync_target_block
           FROM ((skynet.nodes n
             LEFT JOIN LATERAL ( SELECT m.block_height,
                    m.block_hash,
                    m.peer_count,
                    m.tx_pool_pending,
                    m.gas_price,
                    m.gas_used,
                    m.gas_limit,
                    m.rpc_latency_ms,
                    m.is_syncing,
                    m.block_received_at,
                    m.tx_pool_queued
                   FROM skynet.node_metrics m
                  WHERE (m.node_id = n.id)
                  ORDER BY m.collected_at DESC
                 LIMIT 1) lm ON (true))
             LEFT JOIN skynet.stats_blocks sb ON (((sb.chain_id = n.chain_id) AND ((sb.hash)::text = (lm.block_hash)::text))))) dedup_base
  ORDER BY chain_id, name, (block_height IS NULL), block_height DESC NULLS LAST, last_seen DESC NULLS LAST;


--
-- Name: v_stats_network; Type: VIEW; Schema: skynet; Owner: -
--

CREATE VIEW skynet.v_stats_network AS
 WITH recent_blocks AS (
         SELECT stats_blocks.chain_id,
            stats_blocks.number,
            stats_blocks.hash,
            stats_blocks.miner,
            stats_blocks.block_ts,
            lag(stats_blocks.block_ts) OVER (PARTITION BY stats_blocks.chain_id ORDER BY stats_blocks.number, stats_blocks.hash) AS prev_ts,
            row_number() OVER (PARTITION BY stats_blocks.chain_id ORDER BY stats_blocks.number DESC, stats_blocks.hash) AS rn
           FROM skynet.stats_blocks
          WHERE ((stats_blocks.number > 0) AND (stats_blocks.block_ts > '2001-01-01 00:00:00+00'::timestamp with time zone) AND (stats_blocks.first_seen_at >= (now() - '01:00:00'::interval)) AND (stats_blocks.block_ts >= (now() - '1 day'::interval)) AND (stats_blocks.block_ts >= (stats_blocks.first_seen_at - '00:10:00'::interval)))
        ), fresh_chains AS (
         SELECT DISTINCT recent_blocks.chain_id
           FROM recent_blocks
        ), block_times AS (
         SELECT recent_blocks.chain_id,
            avg((EXTRACT(epoch FROM (recent_blocks.block_ts - recent_blocks.prev_ts)) * (1000)::numeric)) AS avg_block_time_ms
           FROM recent_blocks
          WHERE ((recent_blocks.prev_ts IS NOT NULL) AND (recent_blocks.block_ts > recent_blocks.prev_ts) AND ((recent_blocks.block_ts - recent_blocks.prev_ts) <= '00:02:00'::interval))
          GROUP BY recent_blocks.chain_id
        ), miner_counts AS (
         SELECT m.chain_id,
            jsonb_agg(jsonb_build_object('miner', m.miner, 'blocks', m.blocks) ORDER BY m.blocks DESC, m.miner) AS top_miners
           FROM ( SELECT stats_blocks.chain_id,
                    stats_blocks.miner,
                    count(*) AS blocks,
                    row_number() OVER (PARTITION BY stats_blocks.chain_id ORDER BY (count(*)) DESC, stats_blocks.miner) AS rn
                   FROM skynet.stats_blocks
                  WHERE ((stats_blocks.miner IS NOT NULL) AND (stats_blocks.number > 0) AND (stats_blocks.first_seen_at >= (now() - '01:00:00'::interval)) AND (stats_blocks.block_ts >= (now() - '1 day'::interval)) AND (stats_blocks.block_ts >= (stats_blocks.first_seen_at - '00:10:00'::interval)))
                  GROUP BY stats_blocks.chain_id, stats_blocks.miner) m
          WHERE (m.rn <= 5)
          GROUP BY m.chain_id
        )
 SELECT v.chain_id,
    count(*) AS node_count,
    count(*) FILTER (WHERE (v.is_active AND (v.last_seen >= (now() - '00:05:00'::interval)))) AS active_count,
    count(*) FILTER (WHERE (v.is_syncing AND (v.last_seen >= (now() - '00:05:00'::interval)))) AS syncing_count,
    count(*) FILTER (WHERE ((v.last_seen IS NULL) OR (v.last_seen < (now() - '00:05:00'::interval)))) AS offline_count,
    max(v.block_height) FILTER (WHERE (v.last_seen >= (now() - '00:05:00'::interval))) AS best_block,
    (array_agg(v.block_hash ORDER BY v.block_height DESC NULLS LAST) FILTER (WHERE (v.last_seen >= (now() - '00:05:00'::interval))))[1] AS best_block_hash,
    COALESCE(bt.avg_block_time_ms, (ct.block_period_ms)::numeric) AS avg_block_time_ms,
    avg(v.propagation_ms) FILTER (WHERE ((v.propagation_ms >= (0)::numeric) AND (v.propagation_ms <= (60000)::numeric))) AS avg_propagation_ms,
    mc.top_miners,
    ((fc.chain_id IS NOT NULL) OR (ct.updated_at >= (now() - '01:00:00'::interval))) AS blocks_fresh
   FROM ((((skynet.v_stats_nodes v
     LEFT JOIN block_times bt ON ((bt.chain_id = v.chain_id)))
     LEFT JOIN miner_counts mc ON ((mc.chain_id = v.chain_id)))
     LEFT JOIN fresh_chains fc ON ((fc.chain_id = v.chain_id)))
     LEFT JOIN skynet.chain_tip ct ON ((ct.chain_id = v.chain_id)))
  WHERE (v.chain_id IS NOT NULL)
  GROUP BY v.chain_id, bt.avg_block_time_ms, mc.top_miners, fc.chain_id, ct.block_period_ms, ct.updated_at;


--
-- Name: validator_performance; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.validator_performance (
    id bigint NOT NULL,
    address character varying(42) NOT NULL,
    epoch_number integer NOT NULL,
    uptime_percent real,
    blocks_produced integer DEFAULT 0,
    blocks_expected integer DEFAULT 0,
    block_production_rate real,
    votes_participated integer DEFAULT 0,
    votes_expected integer DEFAULT 0,
    vote_participation_percent real,
    qc_contributions integer DEFAULT 0,
    qc_contribution_percent real,
    missed_blocks integer DEFAULT 0,
    gap_blocks_created integer DEFAULT 0,
    overall_score integer,
    calculated_at timestamp with time zone DEFAULT now(),
    CONSTRAINT validator_performance_overall_score_check CHECK (((overall_score >= 0) AND (overall_score <= 100)))
);


--
-- Name: validator_performance_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.validator_performance_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: validator_performance_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.validator_performance_id_seq OWNED BY skynet.validator_performance.id;


--
-- Name: validator_slo_configs; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.validator_slo_configs (
    scope text NOT NULL,
    target_pct numeric(5,2) DEFAULT 99.50 NOT NULL,
    window_days integer DEFAULT 30 NOT NULL,
    fast_burn_threshold numeric(8,2) DEFAULT 10 NOT NULL,
    slow_burn_threshold numeric(8,2) DEFAULT 2 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT validator_slo_configs_fast_burn_threshold_check CHECK ((fast_burn_threshold > (0)::numeric)),
    CONSTRAINT validator_slo_configs_slow_burn_threshold_check CHECK ((slow_burn_threshold > (0)::numeric)),
    CONSTRAINT validator_slo_configs_target_pct_check CHECK (((target_pct > (0)::numeric) AND (target_pct < (100)::numeric))),
    CONSTRAINT validator_slo_configs_window_days_check CHECK (((window_days >= 1) AND (window_days <= 90)))
);


--
-- Name: watchdog_jobs; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.watchdog_jobs (
    id bigint NOT NULL,
    name text NOT NULL,
    description text,
    expected_interval_seconds integer DEFAULT 300 NOT NULL,
    last_run_at timestamp with time zone
);


--
-- Name: TABLE watchdog_jobs; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.watchdog_jobs IS 'Heartbeat registry for background/cron jobs; overdue jobs are flagged by /api/v2/watchdog';


--
-- Name: watchdog_jobs_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.watchdog_jobs_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: watchdog_jobs_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.watchdog_jobs_id_seq OWNED BY skynet.watchdog_jobs.id;


--
-- Name: watchlist; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.watchlist (
    id bigint NOT NULL,
    operator_id bigint NOT NULL,
    address text NOT NULL,
    on_penalty boolean DEFAULT true NOT NULL,
    on_resign boolean DEFAULT true NOT NULL,
    on_reward_shortfall boolean DEFAULT true NOT NULL,
    on_missed_seal boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT watchlist_address_check CHECK ((address ~ '^0x[0-9a-f]{40}$'::text))
);


--
-- Name: watchlist_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.watchlist_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: watchlist_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.watchlist_id_seq OWNED BY skynet.watchlist.id;


--
-- Name: webhook_deliveries; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.webhook_deliveries (
    id uuid DEFAULT gen_random_uuid() NOT NULL,
    channel_id uuid,
    url text NOT NULL,
    payload text NOT NULL,
    signature text,
    status character varying(10) DEFAULT 'pending'::character varying NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    max_attempts integer DEFAULT 8 NOT NULL,
    next_attempt_at timestamp with time zone DEFAULT now() NOT NULL,
    last_attempt_at timestamp with time zone,
    response_status integer,
    response_body text,
    error text,
    duration_ms integer,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    delivered_at timestamp with time zone,
    subscription_id uuid,
    CONSTRAINT webhook_deliveries_status_check CHECK (((status)::text = ANY ((ARRAY['pending'::character varying, 'delivered'::character varying, 'failed'::character varying])::text[])))
);


--
-- Name: whale_flow_events; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.whale_flow_events (
    id bigint NOT NULL,
    chain_id integer NOT NULL,
    tx_hash character varying(66) NOT NULL,
    block_number bigint NOT NULL,
    from_address character varying(42) NOT NULL,
    to_address character varying(42),
    amount_wei numeric(78,0) NOT NULL,
    flow_type character varying(20) NOT NULL,
    exchange_wallet_id bigint,
    detected_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT whale_flow_events_amount_check CHECK ((amount_wei > (0)::numeric)),
    CONSTRAINT whale_flow_events_flow_type_check CHECK (((flow_type)::text = ANY ((ARRAY['exchange_inflow'::character varying, 'exchange_outflow'::character varying, 'whale_transfer'::character varying])::text[]))),
    CONSTRAINT whale_flow_events_tx_hash_check CHECK (((tx_hash)::text ~ '^0x[0-9a-fA-F]{64}$'::text))
);


--
-- Name: TABLE whale_flow_events; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.whale_flow_events IS 'Large native-XDC transfers detected by the ExchangeFlowsPoller block scan; deduped on (chain_id, tx_hash, flow_type) so a re-scan never double-alerts (#676)';


--
-- Name: whale_flow_events_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.whale_flow_events_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: whale_flow_events_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.whale_flow_events_id_seq OWNED BY skynet.whale_flow_events.id;


--
-- Name: xdc_price_daily; Type: TABLE; Schema: skynet; Owner: -
--

CREATE TABLE skynet.xdc_price_daily (
    id bigint NOT NULL,
    price_day date NOT NULL,
    price_usd numeric(20,8) NOT NULL,
    market_cap_usd numeric(24,2),
    volume_24h_usd numeric(24,2),
    source text DEFAULT 'coingecko'::text NOT NULL,
    snapshot_at timestamp with time zone DEFAULT now() NOT NULL
);


--
-- Name: TABLE xdc_price_daily; Type: COMMENT; Schema: skynet; Owner: -
--

COMMENT ON TABLE skynet.xdc_price_daily IS 'Daily XDC/USD market snapshots ingested from CoinGecko by /api/cron/network-economics (#674); backs USD valuation and the health-chart price overlay';


--
-- Name: xdc_price_daily_id_seq; Type: SEQUENCE; Schema: skynet; Owner: -
--

CREATE SEQUENCE skynet.xdc_price_daily_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;


--
-- Name: xdc_price_daily_id_seq; Type: SEQUENCE OWNED BY; Schema: skynet; Owner: -
--

ALTER SEQUENCE skynet.xdc_price_daily_id_seq OWNED BY skynet.xdc_price_daily.id;


--
-- Name: admin_audit_log id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.admin_audit_log ALTER COLUMN id SET DEFAULT nextval('skynet.admin_audit_log_id_seq'::regclass);


--
-- Name: alert_cluster_members id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_cluster_members ALTER COLUMN id SET DEFAULT nextval('skynet.alert_cluster_members_id_seq'::regclass);


--
-- Name: alert_clusters id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_clusters ALTER COLUMN id SET DEFAULT nextval('skynet.alert_clusters_id_seq'::regclass);


--
-- Name: alert_escalations id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_escalations ALTER COLUMN id SET DEFAULT nextval('skynet.alert_escalations_id_seq'::regclass);


--
-- Name: alert_history id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_history ALTER COLUMN id SET DEFAULT nextval('skynet.alert_history_id_seq'::regclass);


--
-- Name: alert_investigations id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_investigations ALTER COLUMN id SET DEFAULT nextval('skynet.alert_investigations_id_seq'::regclass);


--
-- Name: alert_rules id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_rules ALTER COLUMN id SET DEFAULT nextval('skynet.alert_rules_id_seq'::regclass);


--
-- Name: alert_silences id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_silences ALTER COLUMN id SET DEFAULT nextval('skynet.alert_silences_id_seq'::regclass);


--
-- Name: alert_tx_simulations id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_tx_simulations ALTER COLUMN id SET DEFAULT nextval('skynet.alert_tx_simulations_id_seq'::regclass);


--
-- Name: alerts id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alerts ALTER COLUMN id SET DEFAULT nextval('skynet.alerts_id_seq'::regclass);


--
-- Name: api_keys id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.api_keys ALTER COLUMN id SET DEFAULT nextval('skynet.api_keys_id_seq'::regclass);


--
-- Name: api_usage_events id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.api_usage_events ALTER COLUMN id SET DEFAULT nextval('skynet.api_usage_events_id_seq'::regclass);


--
-- Name: audit_log id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.audit_log ALTER COLUMN id SET DEFAULT nextval('skynet.audit_log_id_seq'::regclass);


--
-- Name: banned_peers id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.banned_peers ALTER COLUMN id SET DEFAULT nextval('skynet.banned_peers_id_seq'::regclass);


--
-- Name: block_divergence_events id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.block_divergence_events ALTER COLUMN id SET DEFAULT nextval('skynet.block_divergence_events_id_seq'::regclass);


--
-- Name: bootnodes id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.bootnodes ALTER COLUMN id SET DEFAULT nextval('skynet.bootnodes_id_seq'::regclass);


--
-- Name: bridge_watches id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.bridge_watches ALTER COLUMN id SET DEFAULT nextval('skynet.bridge_watches_id_seq'::regclass);


--
-- Name: broadcast_deliveries id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.broadcast_deliveries ALTER COLUMN id SET DEFAULT nextval('skynet.broadcast_deliveries_id_seq'::regclass);


--
-- Name: broadcasts id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.broadcasts ALTER COLUMN id SET DEFAULT nextval('skynet.broadcasts_id_seq'::regclass);


--
-- Name: censorship_events id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.censorship_events ALTER COLUMN id SET DEFAULT nextval('skynet.censorship_events_id_seq'::regclass);


--
-- Name: chain_indexer_contracts id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.chain_indexer_contracts ALTER COLUMN id SET DEFAULT nextval('skynet.chain_indexer_contracts_id_seq'::regclass);


--
-- Name: chain_reorg_events id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.chain_reorg_events ALTER COLUMN id SET DEFAULT nextval('skynet.chain_reorg_events_id_seq'::regclass);


--
-- Name: client_version_snapshots id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.client_version_snapshots ALTER COLUMN id SET DEFAULT nextval('skynet.client_version_snapshots_id_seq'::regclass);


--
-- Name: cold_tier_exports id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.cold_tier_exports ALTER COLUMN id SET DEFAULT nextval('skynet.cold_tier_exports_id_seq'::regclass);


--
-- Name: command_queue id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.command_queue ALTER COLUMN id SET DEFAULT nextval('skynet.command_queue_id_seq'::regclass);


--
-- Name: community_nodes id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.community_nodes ALTER COLUMN id SET DEFAULT nextval('skynet.community_nodes_id_seq'::regclass);


--
-- Name: compliance_log id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.compliance_log ALTER COLUMN id SET DEFAULT nextval('skynet.compliance_log_id_seq'::regclass);


--
-- Name: consensus_health id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.consensus_health ALTER COLUMN id SET DEFAULT nextval('skynet.consensus_health_id_seq'::regclass);


--
-- Name: consensus_health_scores id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.consensus_health_scores ALTER COLUMN id SET DEFAULT nextval('skynet.consensus_health_scores_id_seq'::regclass);


--
-- Name: contract_watches id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.contract_watches ALTER COLUMN id SET DEFAULT nextval('skynet.contract_watches_id_seq'::regclass);


--
-- Name: db_size_history id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.db_size_history ALTER COLUMN id SET DEFAULT nextval('skynet.db_size_history_id_seq'::regclass);


--
-- Name: decentralization_snapshots id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.decentralization_snapshots ALTER COLUMN id SET DEFAULT nextval('skynet.decentralization_snapshots_id_seq'::regclass);


--
-- Name: developer_activity_snapshots id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.developer_activity_snapshots ALTER COLUMN id SET DEFAULT nextval('skynet.developer_activity_snapshots_id_seq'::regclass);


--
-- Name: dormancy_watches id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.dormancy_watches ALTER COLUMN id SET DEFAULT nextval('skynet.dormancy_watches_id_seq'::regclass);


--
-- Name: equivocation_events id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.equivocation_events ALTER COLUMN id SET DEFAULT nextval('skynet.equivocation_events_id_seq'::regclass);


--
-- Name: error_events id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.error_events ALTER COLUMN id SET DEFAULT nextval('skynet.error_events_id_seq'::regclass);


--
-- Name: error_groups id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.error_groups ALTER COLUMN id SET DEFAULT nextval('skynet.error_groups_id_seq'::regclass);


--
-- Name: event_annotations id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.event_annotations ALTER COLUMN id SET DEFAULT nextval('skynet.event_annotations_id_seq'::regclass);


--
-- Name: exchange_reserve_snapshots id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.exchange_reserve_snapshots ALTER COLUMN id SET DEFAULT nextval('skynet.exchange_reserve_snapshots_id_seq'::regclass);


--
-- Name: exchange_wallets id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.exchange_wallets ALTER COLUMN id SET DEFAULT nextval('skynet.exchange_wallets_id_seq'::regclass);


--
-- Name: expiry_monitors id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.expiry_monitors ALTER COLUMN id SET DEFAULT nextval('skynet.expiry_monitors_id_seq'::regclass);


--
-- Name: exploit_bot_findings id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.exploit_bot_findings ALTER COLUMN id SET DEFAULT nextval('skynet.exploit_bot_findings_id_seq'::regclass);


--
-- Name: explorer_integrity_runs id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.explorer_integrity_runs ALTER COLUMN id SET DEFAULT nextval('skynet.explorer_integrity_runs_id_seq'::regclass);


--
-- Name: explorer_watchdog_history id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.explorer_watchdog_history ALTER COLUMN id SET DEFAULT nextval('skynet.explorer_watchdog_history_id_seq'::regclass);


--
-- Name: failover_events id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.failover_events ALTER COLUMN id SET DEFAULT nextval('skynet.failover_events_id_seq'::regclass);


--
-- Name: failover_pairs id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.failover_pairs ALTER COLUMN id SET DEFAULT nextval('skynet.failover_pairs_id_seq'::regclass);


--
-- Name: frontend_integrity_monitors id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.frontend_integrity_monitors ALTER COLUMN id SET DEFAULT nextval('skynet.frontend_integrity_monitors_id_seq'::regclass);


--
-- Name: gap_blocks id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.gap_blocks ALTER COLUMN id SET DEFAULT nextval('skynet.gap_blocks_id_seq'::regclass);


--
-- Name: heartbeat_monitors id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.heartbeat_monitors ALTER COLUMN id SET DEFAULT nextval('skynet.heartbeat_monitors_id_seq'::regclass);


--
-- Name: incident_knowledge id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.incident_knowledge ALTER COLUMN id SET DEFAULT nextval('skynet.incident_knowledge_id_seq'::regclass);


--
-- Name: incident_summaries id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.incident_summaries ALTER COLUMN id SET DEFAULT nextval('skynet.incident_summaries_id_seq'::regclass);


--
-- Name: incident_timeline id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.incident_timeline ALTER COLUMN id SET DEFAULT nextval('skynet.incident_timeline_id_seq'::regclass);


--
-- Name: incidents id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.incidents ALTER COLUMN id SET DEFAULT nextval('skynet.incidents_id_seq'::regclass);


--
-- Name: indexer_backfill_jobs id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.indexer_backfill_jobs ALTER COLUMN id SET DEFAULT nextval('skynet.indexer_backfill_jobs_id_seq'::regclass);


--
-- Name: ingest_audit_findings id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.ingest_audit_findings ALTER COLUMN id SET DEFAULT nextval('skynet.ingest_audit_findings_id_seq'::regclass);


--
-- Name: ingest_denylist id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.ingest_denylist ALTER COLUMN id SET DEFAULT nextval('skynet.ingest_denylist_id_seq'::regclass);


--
-- Name: ingest_traces id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.ingest_traces ALTER COLUMN id SET DEFAULT nextval('skynet.ingest_traces_id_seq'::regclass);


--
-- Name: issues id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.issues ALTER COLUMN id SET DEFAULT nextval('skynet.issues_id_seq'::regclass);


--
-- Name: maintenance_log id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.maintenance_log ALTER COLUMN id SET DEFAULT nextval('skynet.maintenance_log_id_seq'::regclass);


--
-- Name: marketplace_listings id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.marketplace_listings ALTER COLUMN id SET DEFAULT nextval('skynet.marketplace_listings_id_seq'::regclass);


--
-- Name: masternode_history id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.masternode_history ALTER COLUMN id SET DEFAULT nextval('skynet.masternode_history_id_seq'::regclass);


--
-- Name: masternode_lifecycle id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.masternode_lifecycle ALTER COLUMN id SET DEFAULT nextval('skynet.masternode_lifecycle_id_seq'::regclass);


--
-- Name: masternode_scores id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.masternode_scores ALTER COLUMN id SET DEFAULT nextval('skynet.masternode_scores_id_seq'::regclass);


--
-- Name: masternode_snapshots id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.masternode_snapshots ALTER COLUMN id SET DEFAULT nextval('skynet.masternode_snapshots_id_seq'::regclass);


--
-- Name: masternode_stake_history id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.masternode_stake_history ALTER COLUMN id SET DEFAULT nextval('skynet.masternode_stake_history_id_seq'::regclass);


--
-- Name: mempool_txs id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.mempool_txs ALTER COLUMN id SET DEFAULT nextval('skynet.mempool_txs_id_seq'::regclass);


--
-- Name: metrics_history id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.metrics_history ALTER COLUMN id SET DEFAULT nextval('skynet.metrics_history_id_seq'::regclass);


--
-- Name: monitoring_checks id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.monitoring_checks ALTER COLUMN id SET DEFAULT nextval('skynet.monitoring_checks_id_seq'::regclass);


--
-- Name: multisig_queued_txs id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.multisig_queued_txs ALTER COLUMN id SET DEFAULT nextval('skynet.multisig_queued_txs_id_seq'::regclass);


--
-- Name: multisig_signers id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.multisig_signers ALTER COLUMN id SET DEFAULT nextval('skynet.multisig_signers_id_seq'::regclass);


--
-- Name: multisig_watches id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.multisig_watches ALTER COLUMN id SET DEFAULT nextval('skynet.multisig_watches_id_seq'::regclass);


--
-- Name: network_economics_daily id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.network_economics_daily ALTER COLUMN id SET DEFAULT nextval('skynet.network_economics_daily_id_seq'::regclass);


--
-- Name: network_health id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.network_health ALTER COLUMN id SET DEFAULT nextval('skynet.network_health_id_seq'::regclass);


--
-- Name: network_security_posture id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.network_security_posture ALTER COLUMN id SET DEFAULT nextval('skynet.network_security_posture_id_seq'::regclass);


--
-- Name: node_actions id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.node_actions ALTER COLUMN id SET DEFAULT nextval('skynet.node_actions_id_seq'::regclass);


--
-- Name: node_config_drift_history id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.node_config_drift_history ALTER COLUMN id SET DEFAULT nextval('skynet.node_config_drift_history_id_seq'::regclass);


--
-- Name: node_errors id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.node_errors ALTER COLUMN id SET DEFAULT nextval('skynet.node_errors_id_seq'::regclass);


--
-- Name: node_exec_metrics id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.node_exec_metrics ALTER COLUMN id SET DEFAULT nextval('skynet.node_exec_metrics_id_seq'::regclass);


--
-- Name: node_host_health id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.node_host_health ALTER COLUMN id SET DEFAULT nextval('skynet.node_host_health_id_seq'::regclass);


--
-- Name: node_logs id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.node_logs ALTER COLUMN id SET DEFAULT nextval('skynet.node_logs_id_seq'::regclass);


--
-- Name: node_metrics id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.node_metrics ALTER COLUMN id SET DEFAULT nextval('skynet.node_metrics_id_seq'::regclass);


--
-- Name: notifications id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.notifications ALTER COLUMN id SET DEFAULT nextval('skynet.notifications_id_seq'::regclass);


--
-- Name: oncall_layers id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.oncall_layers ALTER COLUMN id SET DEFAULT nextval('skynet.oncall_layers_id_seq'::regclass);


--
-- Name: oncall_overrides id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.oncall_overrides ALTER COLUMN id SET DEFAULT nextval('skynet.oncall_overrides_id_seq'::regclass);


--
-- Name: oncall_schedules id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.oncall_schedules ALTER COLUMN id SET DEFAULT nextval('skynet.oncall_schedules_id_seq'::regclass);


--
-- Name: operator_report_subscriptions id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.operator_report_subscriptions ALTER COLUMN id SET DEFAULT nextval('skynet.operator_report_subscriptions_id_seq'::regclass);


--
-- Name: operator_reports id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.operator_reports ALTER COLUMN id SET DEFAULT nextval('skynet.operator_reports_id_seq'::regclass);


--
-- Name: operator_security_assessments id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.operator_security_assessments ALTER COLUMN id SET DEFAULT nextval('skynet.operator_security_assessments_id_seq'::regclass);


--
-- Name: operators id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.operators ALTER COLUMN id SET DEFAULT nextval('skynet.operators_id_seq'::regclass);


--
-- Name: optimization_history id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.optimization_history ALTER COLUMN id SET DEFAULT nextval('skynet.optimization_history_id_seq'::regclass);


--
-- Name: p2p_peers id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.p2p_peers ALTER COLUMN id SET DEFAULT nextval('skynet.p2p_peers_id_seq'::regclass);


--
-- Name: peer_chain_fundamentals id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.peer_chain_fundamentals ALTER COLUMN id SET DEFAULT nextval('skynet.peer_chain_fundamentals_id_seq'::regclass);


--
-- Name: peer_injection_log id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.peer_injection_log ALTER COLUMN id SET DEFAULT nextval('skynet.peer_injection_log_id_seq'::regclass);


--
-- Name: peer_snapshots id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.peer_snapshots ALTER COLUMN id SET DEFAULT nextval('skynet.peer_snapshots_id_seq'::regclass);


--
-- Name: peers id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.peers ALTER COLUMN id SET DEFAULT nextval('skynet.peers_id_seq'::regclass);


--
-- Name: penalty_events id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.penalty_events ALTER COLUMN id SET DEFAULT nextval('skynet.penalty_events_id_seq'::regclass);


--
-- Name: price_deviation_history id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.price_deviation_history ALTER COLUMN id SET DEFAULT nextval('skynet.price_deviation_history_id_seq'::regclass);


--
-- Name: privileged_op_watches id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.privileged_op_watches ALTER COLUMN id SET DEFAULT nextval('skynet.privileged_op_watches_id_seq'::regclass);


--
-- Name: protocol_upgrades id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.protocol_upgrades ALTER COLUMN id SET DEFAULT nextval('skynet.protocol_upgrades_id_seq'::regclass);


--
-- Name: push_devices id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.push_devices ALTER COLUMN id SET DEFAULT nextval('skynet.push_devices_id_seq'::regclass);


--
-- Name: qc_metrics id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.qc_metrics ALTER COLUMN id SET DEFAULT nextval('skynet.qc_metrics_id_seq'::regclass);


--
-- Name: registration_attempts id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.registration_attempts ALTER COLUMN id SET DEFAULT nextval('skynet.registration_attempts_id_seq'::regclass);


--
-- Name: relayer_workflow_executions id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.relayer_workflow_executions ALTER COLUMN id SET DEFAULT nextval('skynet.relayer_workflow_executions_id_seq'::regclass);


--
-- Name: relayer_workflows id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.relayer_workflows ALTER COLUMN id SET DEFAULT nextval('skynet.relayer_workflows_id_seq'::regclass);


--
-- Name: reward_ledger id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.reward_ledger ALTER COLUMN id SET DEFAULT nextval('skynet.reward_ledger_id_seq'::regclass);


--
-- Name: reward_payout_audits id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.reward_payout_audits ALTER COLUMN id SET DEFAULT nextval('skynet.reward_payout_audits_id_seq'::regclass);


--
-- Name: reward_shortfalls id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.reward_shortfalls ALTER COLUMN id SET DEFAULT nextval('skynet.reward_shortfalls_id_seq'::regclass);


--
-- Name: rollout_health_gates id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.rollout_health_gates ALTER COLUMN id SET DEFAULT nextval('skynet.rollout_health_gates_id_seq'::regclass);


--
-- Name: rpc_loadtest_runs id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.rpc_loadtest_runs ALTER COLUMN id SET DEFAULT nextval('skynet.rpc_loadtest_runs_id_seq'::regclass);


--
-- Name: rpc_meter_events id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.rpc_meter_events ALTER COLUMN id SET DEFAULT nextval('skynet.rpc_meter_events_id_seq'::regclass);


--
-- Name: rpc_probe_results id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.rpc_probe_results ALTER COLUMN id SET DEFAULT nextval('skynet.rpc_probe_results_id_seq'::regclass);


--
-- Name: rum_events id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.rum_events ALTER COLUMN id SET DEFAULT nextval('skynet.rum_events_id_seq'::regclass);


--
-- Name: sanctions_screening_matches id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.sanctions_screening_matches ALTER COLUMN id SET DEFAULT nextval('skynet.sanctions_screening_matches_id_seq'::regclass);


--
-- Name: sanctions_screening_runs id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.sanctions_screening_runs ALTER COLUMN id SET DEFAULT nextval('skynet.sanctions_screening_runs_id_seq'::regclass);


--
-- Name: sandwich_attacks id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.sandwich_attacks ALTER COLUMN id SET DEFAULT nextval('skynet.sandwich_attacks_id_seq'::regclass);


--
-- Name: schema_migrations id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.schema_migrations ALTER COLUMN id SET DEFAULT nextval('skynet.schema_migrations_id_seq'::regclass);


--
-- Name: security_audits id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.security_audits ALTER COLUMN id SET DEFAULT nextval('skynet.security_audits_id_seq'::regclass);


--
-- Name: security_disclosures id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.security_disclosures ALTER COLUMN id SET DEFAULT nextval('skynet.security_disclosures_id_seq'::regclass);


--
-- Name: security_response_drills id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.security_response_drills ALTER COLUMN id SET DEFAULT nextval('skynet.security_response_drills_id_seq'::regclass);


--
-- Name: sla_breaches id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.sla_breaches ALTER COLUMN id SET DEFAULT nextval('skynet.sla_breaches_id_seq'::regclass);


--
-- Name: sla_definitions id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.sla_definitions ALTER COLUMN id SET DEFAULT nextval('skynet.sla_definitions_id_seq'::regclass);


--
-- Name: sla_reports id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.sla_reports ALTER COLUMN id SET DEFAULT nextval('skynet.sla_reports_id_seq'::regclass);


--
-- Name: stall_predictions id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.stall_predictions ALTER COLUMN id SET DEFAULT nextval('skynet.stall_predictions_id_seq'::regclass);


--
-- Name: status_page_updates id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.status_page_updates ALTER COLUMN id SET DEFAULT nextval('skynet.status_page_updates_id_seq'::regclass);


--
-- Name: threat_intel_matches id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.threat_intel_matches ALTER COLUMN id SET DEFAULT nextval('skynet.threat_intel_matches_id_seq'::regclass);


--
-- Name: token_vesting_schedules id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.token_vesting_schedules ALTER COLUMN id SET DEFAULT nextval('skynet.token_vesting_schedules_id_seq'::regclass);


--
-- Name: treasury_wallets id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.treasury_wallets ALTER COLUMN id SET DEFAULT nextval('skynet.treasury_wallets_id_seq'::regclass);


--
-- Name: upgrade_plan_audit_log id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.upgrade_plan_audit_log ALTER COLUMN id SET DEFAULT nextval('skynet.upgrade_plan_audit_log_id_seq'::regclass);


--
-- Name: upgrade_plan_node_progress id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.upgrade_plan_node_progress ALTER COLUMN id SET DEFAULT nextval('skynet.upgrade_plan_node_progress_id_seq'::regclass);


--
-- Name: upgrade_plans id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.upgrade_plans ALTER COLUMN id SET DEFAULT nextval('skynet.upgrade_plans_id_seq'::regclass);


--
-- Name: validator_performance id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.validator_performance ALTER COLUMN id SET DEFAULT nextval('skynet.validator_performance_id_seq'::regclass);


--
-- Name: watchdog_jobs id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.watchdog_jobs ALTER COLUMN id SET DEFAULT nextval('skynet.watchdog_jobs_id_seq'::regclass);


--
-- Name: watchlist id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.watchlist ALTER COLUMN id SET DEFAULT nextval('skynet.watchlist_id_seq'::regclass);


--
-- Name: whale_flow_events id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.whale_flow_events ALTER COLUMN id SET DEFAULT nextval('skynet.whale_flow_events_id_seq'::regclass);


--
-- Name: xdc_price_daily id; Type: DEFAULT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.xdc_price_daily ALTER COLUMN id SET DEFAULT nextval('skynet.xdc_price_daily_id_seq'::regclass);


--
-- Name: admin_audit_log admin_audit_log_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.admin_audit_log
    ADD CONSTRAINT admin_audit_log_pkey PRIMARY KEY (id);


--
-- Name: alert_channels alert_channels_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_channels
    ADD CONSTRAINT alert_channels_pkey PRIMARY KEY (id);


--
-- Name: alert_cluster_members alert_cluster_members_alert_unique; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_cluster_members
    ADD CONSTRAINT alert_cluster_members_alert_unique UNIQUE (alert_id);


--
-- Name: alert_cluster_members alert_cluster_members_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_cluster_members
    ADD CONSTRAINT alert_cluster_members_pkey PRIMARY KEY (id);


--
-- Name: alert_clusters alert_clusters_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_clusters
    ADD CONSTRAINT alert_clusters_pkey PRIMARY KEY (id);


--
-- Name: alert_condition_states alert_condition_states_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_condition_states
    ADD CONSTRAINT alert_condition_states_pkey PRIMARY KEY (fingerprint);


--
-- Name: alert_escalations alert_escalations_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_escalations
    ADD CONSTRAINT alert_escalations_pkey PRIMARY KEY (id);


--
-- Name: alert_escalations alert_escalations_severity_key; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_escalations
    ADD CONSTRAINT alert_escalations_severity_key UNIQUE (severity);


--
-- Name: alert_history alert_history_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_history
    ADD CONSTRAINT alert_history_pkey PRIMARY KEY (id);


--
-- Name: alert_investigations alert_investigations_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_investigations
    ADD CONSTRAINT alert_investigations_pkey PRIMARY KEY (id);


--
-- Name: alert_rule_channels alert_rule_channels_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_rule_channels
    ADD CONSTRAINT alert_rule_channels_pkey PRIMARY KEY (rule_id, channel_id);


--
-- Name: alert_rules alert_rules_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_rules
    ADD CONSTRAINT alert_rules_pkey PRIMARY KEY (id);


--
-- Name: alert_silences alert_silences_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_silences
    ADD CONSTRAINT alert_silences_pkey PRIMARY KEY (id);


--
-- Name: alert_templates alert_templates_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_templates
    ADD CONSTRAINT alert_templates_pkey PRIMARY KEY (id);


--
-- Name: alert_tx_simulations alert_tx_simulations_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_tx_simulations
    ADD CONSTRAINT alert_tx_simulations_pkey PRIMARY KEY (id);


--
-- Name: alerts alerts_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alerts
    ADD CONSTRAINT alerts_pkey PRIMARY KEY (id);


--
-- Name: api_keys api_keys_key_key; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.api_keys
    ADD CONSTRAINT api_keys_key_key UNIQUE (key);


--
-- Name: api_keys api_keys_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.api_keys
    ADD CONSTRAINT api_keys_pkey PRIMARY KEY (id);


--
-- Name: api_usage_events api_usage_events_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.api_usage_events
    ADD CONSTRAINT api_usage_events_pkey PRIMARY KEY (id);


--
-- Name: audit_log audit_log_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.audit_log
    ADD CONSTRAINT audit_log_pkey PRIMARY KEY (id);


--
-- Name: banned_peers banned_peers_enode_key; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.banned_peers
    ADD CONSTRAINT banned_peers_enode_key UNIQUE (enode);


--
-- Name: banned_peers banned_peers_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.banned_peers
    ADD CONSTRAINT banned_peers_pkey PRIMARY KEY (id);


--
-- Name: block_bal_presence block_bal_presence_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.block_bal_presence
    ADD CONSTRAINT block_bal_presence_pkey PRIMARY KEY (chain_id, block_number);


--
-- Name: block_divergence_events block_divergence_events_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.block_divergence_events
    ADD CONSTRAINT block_divergence_events_pkey PRIMARY KEY (id);


--
-- Name: block_propagation block_propagation_node_id_chain_id_block_number_key; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.block_propagation
    ADD CONSTRAINT block_propagation_node_id_chain_id_block_number_key UNIQUE (node_id, chain_id, block_number);


--
-- Name: block_propagation block_propagation_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.block_propagation
    ADD CONSTRAINT block_propagation_pkey PRIMARY KEY (id);


--
-- Name: bootnodes bootnodes_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.bootnodes
    ADD CONSTRAINT bootnodes_pkey PRIMARY KEY (id);


--
-- Name: bridge_watches bridge_watches_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.bridge_watches
    ADD CONSTRAINT bridge_watches_pkey PRIMARY KEY (id);


--
-- Name: broadcast_deliveries broadcast_deliveries_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.broadcast_deliveries
    ADD CONSTRAINT broadcast_deliveries_pkey PRIMARY KEY (id);


--
-- Name: broadcast_deliveries broadcast_deliveries_unique; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.broadcast_deliveries
    ADD CONSTRAINT broadcast_deliveries_unique UNIQUE (broadcast_id, node_id, channel_type);


--
-- Name: broadcasts broadcasts_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.broadcasts
    ADD CONSTRAINT broadcasts_pkey PRIMARY KEY (id);


--
-- Name: censorship_events censorship_events_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.censorship_events
    ADD CONSTRAINT censorship_events_pkey PRIMARY KEY (id);


--
-- Name: censorship_events censorship_events_unique; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.censorship_events
    ADD CONSTRAINT censorship_events_unique UNIQUE (masternode, block_number, event_type, tx_hash);


--
-- Name: chain_blocks chain_blocks_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.chain_blocks
    ADD CONSTRAINT chain_blocks_pkey PRIMARY KEY (chain_id, number);


--
-- Name: chain_indexer_contracts chain_indexer_contracts_chain_id_address_key; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.chain_indexer_contracts
    ADD CONSTRAINT chain_indexer_contracts_chain_id_address_key UNIQUE (chain_id, address);


--
-- Name: chain_indexer_contracts chain_indexer_contracts_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.chain_indexer_contracts
    ADD CONSTRAINT chain_indexer_contracts_pkey PRIMARY KEY (id);


--
-- Name: chain_indexer_state chain_indexer_state_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.chain_indexer_state
    ADD CONSTRAINT chain_indexer_state_pkey PRIMARY KEY (chain_id);


--
-- Name: chain_logs chain_logs_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.chain_logs
    ADD CONSTRAINT chain_logs_pkey PRIMARY KEY (chain_id, tx_hash, log_index);


--
-- Name: chain_reorg_events chain_reorg_events_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.chain_reorg_events
    ADD CONSTRAINT chain_reorg_events_pkey PRIMARY KEY (id);


--
-- Name: chain_tip chain_tip_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.chain_tip
    ADD CONSTRAINT chain_tip_pkey PRIMARY KEY (chain_id);


--
-- Name: chain_transactions chain_transactions_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.chain_transactions
    ADD CONSTRAINT chain_transactions_pkey PRIMARY KEY (chain_id, hash);


--
-- Name: chain_usage_rollups chain_usage_rollups_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.chain_usage_rollups
    ADD CONSTRAINT chain_usage_rollups_pkey PRIMARY KEY (chain_id, period, period_start);


--
-- Name: client_diversity_snapshots client_diversity_snapshots_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.client_diversity_snapshots
    ADD CONSTRAINT client_diversity_snapshots_pkey PRIMARY KEY (snapshot_date, chain_id, client_key);


--
-- Name: client_releases client_releases_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.client_releases
    ADD CONSTRAINT client_releases_pkey PRIMARY KEY (client);


--
-- Name: client_version_snapshots client_version_snapshots_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.client_version_snapshots
    ADD CONSTRAINT client_version_snapshots_pkey PRIMARY KEY (id);


--
-- Name: client_version_snapshots client_version_snapshots_snapshot_day_chain_id_client_key_v_key; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.client_version_snapshots
    ADD CONSTRAINT client_version_snapshots_snapshot_day_chain_id_client_key_v_key UNIQUE (snapshot_day, chain_id, client_key, version, source);


--
-- Name: cold_tier_exports cold_tier_exports_object_key_key; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.cold_tier_exports
    ADD CONSTRAINT cold_tier_exports_object_key_key UNIQUE (object_key);


--
-- Name: cold_tier_exports cold_tier_exports_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.cold_tier_exports
    ADD CONSTRAINT cold_tier_exports_pkey PRIMARY KEY (id);


--
-- Name: command_queue command_queue_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.command_queue
    ADD CONSTRAINT command_queue_pkey PRIMARY KEY (id);


--
-- Name: community_nodes community_nodes_ip_chain_id_key; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.community_nodes
    ADD CONSTRAINT community_nodes_ip_chain_id_key UNIQUE (ip, chain_id);


--
-- Name: community_nodes community_nodes_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.community_nodes
    ADD CONSTRAINT community_nodes_pkey PRIMARY KEY (id);


--
-- Name: compliance_log compliance_log_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.compliance_log
    ADD CONSTRAINT compliance_log_pkey PRIMARY KEY (id);


--
-- Name: consensus_health consensus_health_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.consensus_health
    ADD CONSTRAINT consensus_health_pkey PRIMARY KEY (id);


--
-- Name: consensus_health_scores consensus_health_scores_network_id_recorded_at_key; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.consensus_health_scores
    ADD CONSTRAINT consensus_health_scores_network_id_recorded_at_key UNIQUE (network_id, recorded_at);


--
-- Name: consensus_health_scores consensus_health_scores_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.consensus_health_scores
    ADD CONSTRAINT consensus_health_scores_pkey PRIMARY KEY (id);


--
-- Name: consensus_metrics consensus_metrics_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.consensus_metrics
    ADD CONSTRAINT consensus_metrics_pkey PRIMARY KEY (id);


--
-- Name: container_health container_health_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.container_health
    ADD CONSTRAINT container_health_pkey PRIMARY KEY (node_id);


--
-- Name: contract_watches contract_watches_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.contract_watches
    ADD CONSTRAINT contract_watches_pkey PRIMARY KEY (id);


--
-- Name: db_size_history db_size_history_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.db_size_history
    ADD CONSTRAINT db_size_history_pkey PRIMARY KEY (id);


--
-- Name: decentralization_snapshots decentralization_snapshots_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.decentralization_snapshots
    ADD CONSTRAINT decentralization_snapshots_pkey PRIMARY KEY (id);


--
-- Name: decentralization_snapshots decentralization_snapshots_snapshot_day_key; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.decentralization_snapshots
    ADD CONSTRAINT decentralization_snapshots_snapshot_day_key UNIQUE (snapshot_day);


--
-- Name: developer_activity_snapshots developer_activity_snapshots_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.developer_activity_snapshots
    ADD CONSTRAINT developer_activity_snapshots_pkey PRIMARY KEY (id);


--
-- Name: developer_activity_snapshots developer_activity_snapshots_snapshot_day_key; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.developer_activity_snapshots
    ADD CONSTRAINT developer_activity_snapshots_snapshot_day_key UNIQUE (snapshot_day);


--
-- Name: divergence_events divergence_events_block_detected_unique; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.divergence_events
    ADD CONSTRAINT divergence_events_block_detected_unique UNIQUE (block_number, detected_at);


--
-- Name: divergence_events divergence_events_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.divergence_events
    ADD CONSTRAINT divergence_events_pkey PRIMARY KEY (id);


--
-- Name: dormancy_watches dormancy_watches_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.dormancy_watches
    ADD CONSTRAINT dormancy_watches_pkey PRIMARY KEY (id);


--
-- Name: equivocation_events equivocation_events_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.equivocation_events
    ADD CONSTRAINT equivocation_events_pkey PRIMARY KEY (id);


--
-- Name: equivocation_events equivocation_events_unique; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.equivocation_events
    ADD CONSTRAINT equivocation_events_unique UNIQUE (masternode, block_number, block_hash_a, block_hash_b);


--
-- Name: error_events error_events_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.error_events
    ADD CONSTRAINT error_events_pkey PRIMARY KEY (id);


--
-- Name: error_groups error_groups_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.error_groups
    ADD CONSTRAINT error_groups_pkey PRIMARY KEY (id);


--
-- Name: event_annotations event_annotations_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.event_annotations
    ADD CONSTRAINT event_annotations_pkey PRIMARY KEY (id);


--
-- Name: event_subscriptions event_subscriptions_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.event_subscriptions
    ADD CONSTRAINT event_subscriptions_pkey PRIMARY KEY (id);


--
-- Name: exchange_flow_state exchange_flow_state_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.exchange_flow_state
    ADD CONSTRAINT exchange_flow_state_pkey PRIMARY KEY (chain_id);


--
-- Name: exchange_reserve_snapshots exchange_reserve_snapshots_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.exchange_reserve_snapshots
    ADD CONSTRAINT exchange_reserve_snapshots_pkey PRIMARY KEY (id);


--
-- Name: exchange_wallets exchange_wallets_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.exchange_wallets
    ADD CONSTRAINT exchange_wallets_pkey PRIMARY KEY (id);


--
-- Name: expiry_monitors expiry_monitors_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.expiry_monitors
    ADD CONSTRAINT expiry_monitors_pkey PRIMARY KEY (id);


--
-- Name: exploit_bot_findings exploit_bot_findings_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.exploit_bot_findings
    ADD CONSTRAINT exploit_bot_findings_pkey PRIMARY KEY (id);


--
-- Name: exploit_bot_findings exploit_bot_findings_unique; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.exploit_bot_findings
    ADD CONSTRAINT exploit_bot_findings_unique UNIQUE (bot_id, subject, window_end_block);


--
-- Name: exploit_bot_states exploit_bot_states_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.exploit_bot_states
    ADD CONSTRAINT exploit_bot_states_pkey PRIMARY KEY (bot_id, subject);


--
-- Name: explorer_head_checks explorer_head_checks_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.explorer_head_checks
    ADD CONSTRAINT explorer_head_checks_pkey PRIMARY KEY (explorer);


--
-- Name: explorer_integrity_runs explorer_integrity_runs_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.explorer_integrity_runs
    ADD CONSTRAINT explorer_integrity_runs_pkey PRIMARY KEY (id);


--
-- Name: explorer_watchdog_history explorer_watchdog_history_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.explorer_watchdog_history
    ADD CONSTRAINT explorer_watchdog_history_pkey PRIMARY KEY (id);


--
-- Name: explorer_watchdog explorer_watchdog_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.explorer_watchdog
    ADD CONSTRAINT explorer_watchdog_pkey PRIMARY KEY (explorer);


--
-- Name: export_snapshots export_snapshots_dataset_snapshot_date_format_key; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.export_snapshots
    ADD CONSTRAINT export_snapshots_dataset_snapshot_date_format_key UNIQUE (dataset, snapshot_date, format);


--
-- Name: export_snapshots export_snapshots_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.export_snapshots
    ADD CONSTRAINT export_snapshots_pkey PRIMARY KEY (id);


--
-- Name: failover_events failover_events_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.failover_events
    ADD CONSTRAINT failover_events_pkey PRIMARY KEY (id);


--
-- Name: failover_pairs failover_pairs_masternode_key; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.failover_pairs
    ADD CONSTRAINT failover_pairs_masternode_key UNIQUE (masternode);


--
-- Name: failover_pairs failover_pairs_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.failover_pairs
    ADD CONSTRAINT failover_pairs_pkey PRIMARY KEY (id);


--
-- Name: fleet_archive_settings fleet_archive_settings_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.fleet_archive_settings
    ADD CONSTRAINT fleet_archive_settings_pkey PRIMARY KEY (id);


--
-- Name: frontend_integrity_monitors frontend_integrity_monitors_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.frontend_integrity_monitors
    ADD CONSTRAINT frontend_integrity_monitors_pkey PRIMARY KEY (id);


--
-- Name: gap_blocks gap_blocks_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.gap_blocks
    ADD CONSTRAINT gap_blocks_pkey PRIMARY KEY (id);


--
-- Name: health_probe health_probe_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.health_probe
    ADD CONSTRAINT health_probe_pkey PRIMARY KEY (id);


--
-- Name: heartbeat_monitors heartbeat_monitors_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.heartbeat_monitors
    ADD CONSTRAINT heartbeat_monitors_pkey PRIMARY KEY (id);


--
-- Name: incident_knowledge incident_knowledge_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.incident_knowledge
    ADD CONSTRAINT incident_knowledge_pkey PRIMARY KEY (id);


--
-- Name: incident_summaries incident_summaries_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.incident_summaries
    ADD CONSTRAINT incident_summaries_pkey PRIMARY KEY (id);


--
-- Name: incident_timeline incident_timeline_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.incident_timeline
    ADD CONSTRAINT incident_timeline_pkey PRIMARY KEY (id);


--
-- Name: incidents incidents_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.incidents
    ADD CONSTRAINT incidents_pkey PRIMARY KEY (id);


--
-- Name: indexer_backfill_jobs indexer_backfill_jobs_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.indexer_backfill_jobs
    ADD CONSTRAINT indexer_backfill_jobs_pkey PRIMARY KEY (id);


--
-- Name: ingest_audit_findings ingest_audit_findings_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.ingest_audit_findings
    ADD CONSTRAINT ingest_audit_findings_pkey PRIMARY KEY (id);


--
-- Name: ingest_denylist ingest_denylist_kind_value_key; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.ingest_denylist
    ADD CONSTRAINT ingest_denylist_kind_value_key UNIQUE (kind, value);


--
-- Name: ingest_denylist ingest_denylist_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.ingest_denylist
    ADD CONSTRAINT ingest_denylist_pkey PRIMARY KEY (id);


--
-- Name: ingest_traces ingest_traces_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.ingest_traces
    ADD CONSTRAINT ingest_traces_pkey PRIMARY KEY (id);


--
-- Name: ingestion_idempotency ingestion_idempotency_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.ingestion_idempotency
    ADD CONSTRAINT ingestion_idempotency_pkey PRIMARY KEY (idempotency_key);


--
-- Name: issues issues_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.issues
    ADD CONSTRAINT issues_pkey PRIMARY KEY (id);


--
-- Name: maintenance_log maintenance_log_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.maintenance_log
    ADD CONSTRAINT maintenance_log_pkey PRIMARY KEY (id);


--
-- Name: marketplace_listings marketplace_listings_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.marketplace_listings
    ADD CONSTRAINT marketplace_listings_pkey PRIMARY KEY (id);


--
-- Name: marketplace_listings marketplace_listings_slug_unique; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.marketplace_listings
    ADD CONSTRAINT marketplace_listings_slug_unique UNIQUE (slug);


--
-- Name: masternode_claim_challenges masternode_claim_challenges_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.masternode_claim_challenges
    ADD CONSTRAINT masternode_claim_challenges_pkey PRIMARY KEY (nonce);


--
-- Name: masternode_claims masternode_claims_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.masternode_claims
    ADD CONSTRAINT masternode_claims_pkey PRIMARY KEY (address);


--
-- Name: masternode_history masternode_history_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.masternode_history
    ADD CONSTRAINT masternode_history_pkey PRIMARY KEY (id);


--
-- Name: masternode_identities masternode_identities_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.masternode_identities
    ADD CONSTRAINT masternode_identities_pkey PRIMARY KEY (address);


--
-- Name: masternode_lifecycle masternode_lifecycle_address_key; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.masternode_lifecycle
    ADD CONSTRAINT masternode_lifecycle_address_key UNIQUE (address);


--
-- Name: masternode_lifecycle masternode_lifecycle_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.masternode_lifecycle
    ADD CONSTRAINT masternode_lifecycle_pkey PRIMARY KEY (id);


--
-- Name: masternode_metrics masternode_metrics_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.masternode_metrics
    ADD CONSTRAINT masternode_metrics_pkey PRIMARY KEY (id);


--
-- Name: masternode_scores masternode_scores_address_epoch_network_id_key; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.masternode_scores
    ADD CONSTRAINT masternode_scores_address_epoch_network_id_key UNIQUE (address, epoch, network_id);


--
-- Name: masternode_scores masternode_scores_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.masternode_scores
    ADD CONSTRAINT masternode_scores_pkey PRIMARY KEY (id);


--
-- Name: masternode_snapshots masternode_snapshots_chain_address_epoch_key; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.masternode_snapshots
    ADD CONSTRAINT masternode_snapshots_chain_address_epoch_key UNIQUE (chain_id, address, epoch);


--
-- Name: masternode_snapshots masternode_snapshots_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.masternode_snapshots
    ADD CONSTRAINT masternode_snapshots_pkey PRIMARY KEY (id);


--
-- Name: masternode_stake_history masternode_stake_history_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.masternode_stake_history
    ADD CONSTRAINT masternode_stake_history_pkey PRIMARY KEY (id);


--
-- Name: masternode_stake_history masternode_stake_history_unique; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.masternode_stake_history
    ADD CONSTRAINT masternode_stake_history_unique UNIQUE (address, epoch);


--
-- Name: mempool_txs mempool_txs_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.mempool_txs
    ADD CONSTRAINT mempool_txs_pkey PRIMARY KEY (id);


--
-- Name: mempool_txs mempool_txs_tx_hash_chain_id_key; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.mempool_txs
    ADD CONSTRAINT mempool_txs_tx_hash_chain_id_key UNIQUE (tx_hash, chain_id);


--
-- Name: metrics_history metrics_history_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.metrics_history
    ADD CONSTRAINT metrics_history_pkey PRIMARY KEY (id);


--
-- Name: monitoring_checks monitoring_checks_config_slug_key; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.monitoring_checks
    ADD CONSTRAINT monitoring_checks_config_slug_key UNIQUE (config_slug);


--
-- Name: monitoring_checks monitoring_checks_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.monitoring_checks
    ADD CONSTRAINT monitoring_checks_pkey PRIMARY KEY (id);


--
-- Name: multisig_queued_txs multisig_queued_txs_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.multisig_queued_txs
    ADD CONSTRAINT multisig_queued_txs_pkey PRIMARY KEY (id);


--
-- Name: multisig_signers multisig_signers_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.multisig_signers
    ADD CONSTRAINT multisig_signers_pkey PRIMARY KEY (id);


--
-- Name: multisig_watches multisig_watches_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.multisig_watches
    ADD CONSTRAINT multisig_watches_pkey PRIMARY KEY (id);


--
-- Name: network_economics_daily network_economics_daily_day_key; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.network_economics_daily
    ADD CONSTRAINT network_economics_daily_day_key UNIQUE (day);


--
-- Name: network_economics_daily network_economics_daily_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.network_economics_daily
    ADD CONSTRAINT network_economics_daily_pkey PRIMARY KEY (id);


--
-- Name: network_health network_health_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.network_health
    ADD CONSTRAINT network_health_pkey PRIMARY KEY (id);


--
-- Name: network_security_posture network_security_posture_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.network_security_posture
    ADD CONSTRAINT network_security_posture_pkey PRIMARY KEY (id);


--
-- Name: node_actions node_actions_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.node_actions
    ADD CONSTRAINT node_actions_pkey PRIMARY KEY (id);


--
-- Name: node_client_heads node_client_heads_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.node_client_heads
    ADD CONSTRAINT node_client_heads_pkey PRIMARY KEY (node_id, client_type);


--
-- Name: node_config_drift_history node_config_drift_history_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.node_config_drift_history
    ADD CONSTRAINT node_config_drift_history_pkey PRIMARY KEY (id);


--
-- Name: node_config_drift node_config_drift_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.node_config_drift
    ADD CONSTRAINT node_config_drift_pkey PRIMARY KEY (node_id);


--
-- Name: node_cve_status node_cve_status_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.node_cve_status
    ADD CONSTRAINT node_cve_status_pkey PRIMARY KEY (node_id, cve_id);


--
-- Name: node_errors node_errors_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.node_errors
    ADD CONSTRAINT node_errors_pkey PRIMARY KEY (id);


--
-- Name: node_exec_metrics node_exec_metrics_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.node_exec_metrics
    ADD CONSTRAINT node_exec_metrics_pkey PRIMARY KEY (id);


--
-- Name: node_host_health node_host_health_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.node_host_health
    ADD CONSTRAINT node_host_health_pkey PRIMARY KEY (id);


--
-- Name: node_logs node_logs_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.node_logs
    ADD CONSTRAINT node_logs_pkey PRIMARY KEY (id);


--
-- Name: node_metrics_hourly node_metrics_hourly_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.node_metrics_hourly
    ADD CONSTRAINT node_metrics_hourly_pkey PRIMARY KEY (node_id, bucket);


--
-- Name: node_metrics node_metrics_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.node_metrics
    ADD CONSTRAINT node_metrics_pkey PRIMARY KEY (id);


--
-- Name: nodes nodes_name_chain_key; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.nodes
    ADD CONSTRAINT nodes_name_chain_key UNIQUE (name, chain_id);


--
-- Name: nodes nodes_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.nodes
    ADD CONSTRAINT nodes_pkey PRIMARY KEY (id);


--
-- Name: notifications notifications_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.notifications
    ADD CONSTRAINT notifications_pkey PRIMARY KEY (id);


--
-- Name: oncall_layers oncall_layers_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.oncall_layers
    ADD CONSTRAINT oncall_layers_pkey PRIMARY KEY (id);


--
-- Name: oncall_overrides oncall_overrides_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.oncall_overrides
    ADD CONSTRAINT oncall_overrides_pkey PRIMARY KEY (id);


--
-- Name: oncall_schedules oncall_schedules_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.oncall_schedules
    ADD CONSTRAINT oncall_schedules_pkey PRIMARY KEY (id);


--
-- Name: operator_attributions operator_attributions_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.operator_attributions
    ADD CONSTRAINT operator_attributions_pkey PRIMARY KEY (node_key);


--
-- Name: operator_report_subscriptions operator_report_subscriptions_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.operator_report_subscriptions
    ADD CONSTRAINT operator_report_subscriptions_pkey PRIMARY KEY (id);


--
-- Name: operator_report_subscriptions operator_report_subscriptions_unique; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.operator_report_subscriptions
    ADD CONSTRAINT operator_report_subscriptions_unique UNIQUE (operator_id, email);


--
-- Name: operator_reports operator_reports_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.operator_reports
    ADD CONSTRAINT operator_reports_pkey PRIMARY KEY (id);


--
-- Name: operator_reports operator_reports_unique; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.operator_reports
    ADD CONSTRAINT operator_reports_unique UNIQUE (subscription_id, period_start, period_end);


--
-- Name: operator_security_assessments operator_security_assessments_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.operator_security_assessments
    ADD CONSTRAINT operator_security_assessments_pkey PRIMARY KEY (id);


--
-- Name: operators operators_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.operators
    ADD CONSTRAINT operators_pkey PRIMARY KEY (id);


--
-- Name: operators operators_slug_key; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.operators
    ADD CONSTRAINT operators_slug_key UNIQUE (slug);


--
-- Name: optimization_history optimization_history_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.optimization_history
    ADD CONSTRAINT optimization_history_pkey PRIMARY KEY (id);


--
-- Name: organizations organizations_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.organizations
    ADD CONSTRAINT organizations_pkey PRIMARY KEY (id);


--
-- Name: organizations organizations_slug_unique; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.organizations
    ADD CONSTRAINT organizations_slug_unique UNIQUE (slug);


--
-- Name: p2p_peers p2p_peers_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.p2p_peers
    ADD CONSTRAINT p2p_peers_pkey PRIMARY KEY (id);


--
-- Name: peer_chain_fundamentals peer_chain_fundamentals_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.peer_chain_fundamentals
    ADD CONSTRAINT peer_chain_fundamentals_pkey PRIMARY KEY (id);


--
-- Name: peer_chain_fundamentals peer_chain_fundamentals_snapshot_day_chain_key; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.peer_chain_fundamentals
    ADD CONSTRAINT peer_chain_fundamentals_snapshot_day_chain_key UNIQUE (snapshot_day, chain);


--
-- Name: peer_injection_log peer_injection_log_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.peer_injection_log
    ADD CONSTRAINT peer_injection_log_pkey PRIMARY KEY (id);


--
-- Name: peer_snapshots peer_snapshots_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.peer_snapshots
    ADD CONSTRAINT peer_snapshots_pkey PRIMARY KEY (id);


--
-- Name: peers peers_node_peer_unique; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.peers
    ADD CONSTRAINT peers_node_peer_unique UNIQUE (node_id, peer_id);


--
-- Name: peers peers_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.peers
    ADD CONSTRAINT peers_pkey PRIMARY KEY (id);


--
-- Name: penalty_events penalty_events_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.penalty_events
    ADD CONSTRAINT penalty_events_pkey PRIMARY KEY (id);


--
-- Name: penalty_events penalty_events_unique; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.penalty_events
    ADD CONSTRAINT penalty_events_unique UNIQUE (address, epoch, event_type);


--
-- Name: price_deviation_history price_deviation_history_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.price_deviation_history
    ADD CONSTRAINT price_deviation_history_pkey PRIMARY KEY (id);


--
-- Name: price_feed_sources price_feed_sources_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.price_feed_sources
    ADD CONSTRAINT price_feed_sources_pkey PRIMARY KEY (asset, source);


--
-- Name: privileged_op_watches privileged_op_watches_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.privileged_op_watches
    ADD CONSTRAINT privileged_op_watches_pkey PRIMARY KEY (id);


--
-- Name: protocol_upgrades protocol_upgrades_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.protocol_upgrades
    ADD CONSTRAINT protocol_upgrades_pkey PRIMARY KEY (id);


--
-- Name: push_devices push_devices_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.push_devices
    ADD CONSTRAINT push_devices_pkey PRIMARY KEY (id);


--
-- Name: push_devices push_devices_token_key; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.push_devices
    ADD CONSTRAINT push_devices_token_key UNIQUE (token);


--
-- Name: push_tickets push_tickets_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.push_tickets
    ADD CONSTRAINT push_tickets_pkey PRIMARY KEY (ticket_id);


--
-- Name: qc_metrics qc_metrics_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.qc_metrics
    ADD CONSTRAINT qc_metrics_pkey PRIMARY KEY (id);


--
-- Name: rbac_roles rbac_roles_org_name_unique; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.rbac_roles
    ADD CONSTRAINT rbac_roles_org_name_unique UNIQUE (org_id, name);


--
-- Name: rbac_roles rbac_roles_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.rbac_roles
    ADD CONSTRAINT rbac_roles_pkey PRIMARY KEY (id);


--
-- Name: rbac_user_roles rbac_user_roles_pk; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.rbac_user_roles
    ADD CONSTRAINT rbac_user_roles_pk PRIMARY KEY (user_id, role_id);


--
-- Name: rbac_users rbac_users_org_email_unique; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.rbac_users
    ADD CONSTRAINT rbac_users_org_email_unique UNIQUE (org_id, email);


--
-- Name: rbac_users rbac_users_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.rbac_users
    ADD CONSTRAINT rbac_users_pkey PRIMARY KEY (id);


--
-- Name: registration_attempts registration_attempts_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.registration_attempts
    ADD CONSTRAINT registration_attempts_pkey PRIMARY KEY (id);


--
-- Name: relayer_workflow_executions relayer_workflow_executions_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.relayer_workflow_executions
    ADD CONSTRAINT relayer_workflow_executions_pkey PRIMARY KEY (id);


--
-- Name: relayer_workflows relayer_workflows_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.relayer_workflows
    ADD CONSTRAINT relayer_workflows_pkey PRIMARY KEY (id);


--
-- Name: replication_sinks replication_sinks_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.replication_sinks
    ADD CONSTRAINT replication_sinks_pkey PRIMARY KEY (id);


--
-- Name: restart_history restart_history_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.restart_history
    ADD CONSTRAINT restart_history_pkey PRIMARY KEY (id);


--
-- Name: reward_ledger reward_ledger_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.reward_ledger
    ADD CONSTRAINT reward_ledger_pkey PRIMARY KEY (id);


--
-- Name: reward_ledger reward_ledger_unique; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.reward_ledger
    ADD CONSTRAINT reward_ledger_unique UNIQUE (address, epoch);


--
-- Name: reward_payout_audits reward_payout_audits_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.reward_payout_audits
    ADD CONSTRAINT reward_payout_audits_pkey PRIMARY KEY (id);


--
-- Name: reward_payout_audits reward_payout_audits_unique; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.reward_payout_audits
    ADD CONSTRAINT reward_payout_audits_unique UNIQUE (address, epoch);


--
-- Name: reward_shortfalls reward_shortfalls_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.reward_shortfalls
    ADD CONSTRAINT reward_shortfalls_pkey PRIMARY KEY (id);


--
-- Name: reward_shortfalls reward_shortfalls_unique; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.reward_shortfalls
    ADD CONSTRAINT reward_shortfalls_unique UNIQUE (address, epoch);


--
-- Name: rollout_health_gates rollout_health_gates_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.rollout_health_gates
    ADD CONSTRAINT rollout_health_gates_pkey PRIMARY KEY (id);


--
-- Name: rpc_loadtest_runs rpc_loadtest_runs_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.rpc_loadtest_runs
    ADD CONSTRAINT rpc_loadtest_runs_pkey PRIMARY KEY (id);


--
-- Name: rpc_meter_events rpc_meter_events_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.rpc_meter_events
    ADD CONSTRAINT rpc_meter_events_pkey PRIMARY KEY (id);


--
-- Name: rpc_probe_results rpc_probe_results_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.rpc_probe_results
    ADD CONSTRAINT rpc_probe_results_pkey PRIMARY KEY (id);


--
-- Name: rum_events rum_events_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.rum_events
    ADD CONSTRAINT rum_events_pkey PRIMARY KEY (id);


--
-- Name: runbook_runs runbook_runs_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.runbook_runs
    ADD CONSTRAINT runbook_runs_pkey PRIMARY KEY (id);


--
-- Name: runbooks runbooks_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.runbooks
    ADD CONSTRAINT runbooks_pkey PRIMARY KEY (id);


--
-- Name: runbooks runbooks_slug_key; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.runbooks
    ADD CONSTRAINT runbooks_slug_key UNIQUE (slug);


--
-- Name: sanctions_screening_matches sanctions_screening_matches_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.sanctions_screening_matches
    ADD CONSTRAINT sanctions_screening_matches_pkey PRIMARY KEY (id);


--
-- Name: sanctions_screening_matches sanctions_screening_matches_unique; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.sanctions_screening_matches
    ADD CONSTRAINT sanctions_screening_matches_unique UNIQUE (address, observation_kind, node_id);


--
-- Name: sanctions_screening_runs sanctions_screening_runs_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.sanctions_screening_runs
    ADD CONSTRAINT sanctions_screening_runs_pkey PRIMARY KEY (id);


--
-- Name: sandwich_attacks sandwich_attacks_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.sandwich_attacks
    ADD CONSTRAINT sandwich_attacks_pkey PRIMARY KEY (id);


--
-- Name: sandwich_attacks sandwich_attacks_unique; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.sandwich_attacks
    ADD CONSTRAINT sandwich_attacks_unique UNIQUE (block_number, frontrun_tx_hash, victim_tx_hash, backrun_tx_hash);


--
-- Name: saved_queries saved_queries_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.saved_queries
    ADD CONSTRAINT saved_queries_pkey PRIMARY KEY (id);


--
-- Name: saved_queries saved_queries_share_token_key; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.saved_queries
    ADD CONSTRAINT saved_queries_share_token_key UNIQUE (share_token);


--
-- Name: schema_migrations schema_migrations_name_key; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.schema_migrations
    ADD CONSTRAINT schema_migrations_name_key UNIQUE (name);


--
-- Name: schema_migrations schema_migrations_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.schema_migrations
    ADD CONSTRAINT schema_migrations_pkey PRIMARY KEY (id);


--
-- Name: sealing_stats sealing_stats_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.sealing_stats
    ADD CONSTRAINT sealing_stats_pkey PRIMARY KEY (epoch, masternode);


--
-- Name: security_audits security_audits_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.security_audits
    ADD CONSTRAINT security_audits_pkey PRIMARY KEY (id);


--
-- Name: security_audits security_audits_unique; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.security_audits
    ADD CONSTRAINT security_audits_unique UNIQUE (audit_id);


--
-- Name: security_disclosures security_disclosures_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.security_disclosures
    ADD CONSTRAINT security_disclosures_pkey PRIMARY KEY (id);


--
-- Name: security_disclosures security_disclosures_unique; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.security_disclosures
    ADD CONSTRAINT security_disclosures_unique UNIQUE (advisory_id, source);


--
-- Name: security_response_drills security_response_drills_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.security_response_drills
    ADD CONSTRAINT security_response_drills_pkey PRIMARY KEY (id);


--
-- Name: self_metrics self_metrics_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.self_metrics
    ADD CONSTRAINT self_metrics_pkey PRIMARY KEY (metric);


--
-- Name: share_links share_links_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.share_links
    ADD CONSTRAINT share_links_pkey PRIMARY KEY (id);


--
-- Name: sla_breaches sla_breaches_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.sla_breaches
    ADD CONSTRAINT sla_breaches_pkey PRIMARY KEY (id);


--
-- Name: sla_breaches sla_breaches_unique; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.sla_breaches
    ADD CONSTRAINT sla_breaches_unique UNIQUE (sla_id, window_end);


--
-- Name: sla_definitions sla_definitions_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.sla_definitions
    ADD CONSTRAINT sla_definitions_pkey PRIMARY KEY (id);


--
-- Name: sla_reports sla_reports_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.sla_reports
    ADD CONSTRAINT sla_reports_pkey PRIMARY KEY (id);


--
-- Name: snapshot_watchdog snapshot_watchdog_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.snapshot_watchdog
    ADD CONSTRAINT snapshot_watchdog_pkey PRIMARY KEY (endpoint);


--
-- Name: sso_providers sso_providers_org_name_unique; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.sso_providers
    ADD CONSTRAINT sso_providers_org_name_unique UNIQUE (org_id, name);


--
-- Name: sso_providers sso_providers_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.sso_providers
    ADD CONSTRAINT sso_providers_pkey PRIMARY KEY (id);


--
-- Name: stall_predictions stall_predictions_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.stall_predictions
    ADD CONSTRAINT stall_predictions_pkey PRIMARY KEY (id);


--
-- Name: stats_blocks stats_blocks_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.stats_blocks
    ADD CONSTRAINT stats_blocks_pkey PRIMARY KEY (chain_id, hash);


--
-- Name: status_page_updates status_page_updates_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.status_page_updates
    ADD CONSTRAINT status_page_updates_pkey PRIMARY KEY (id);


--
-- Name: status_subscribers status_subscribers_channel_target_key; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.status_subscribers
    ADD CONSTRAINT status_subscribers_channel_target_key UNIQUE (channel, target);


--
-- Name: status_subscribers status_subscribers_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.status_subscribers
    ADD CONSTRAINT status_subscribers_pkey PRIMARY KEY (id);


--
-- Name: threat_intel_matches threat_intel_matches_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.threat_intel_matches
    ADD CONSTRAINT threat_intel_matches_pkey PRIMARY KEY (id);


--
-- Name: threat_intel_matches threat_intel_matches_unique; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.threat_intel_matches
    ADD CONSTRAINT threat_intel_matches_unique UNIQUE (ioc_type, ioc_value, observation_kind, node_id);


--
-- Name: token_vesting_schedules token_vesting_schedules_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.token_vesting_schedules
    ADD CONSTRAINT token_vesting_schedules_pkey PRIMARY KEY (id);


--
-- Name: tps_records tps_records_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.tps_records
    ADD CONSTRAINT tps_records_pkey PRIMARY KEY (chain_id, kind);


--
-- Name: treasury_wallets treasury_wallets_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.treasury_wallets
    ADD CONSTRAINT treasury_wallets_pkey PRIMARY KEY (id);


--
-- Name: upgrade_alert_sent upgrade_alert_sent_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.upgrade_alert_sent
    ADD CONSTRAINT upgrade_alert_sent_pkey PRIMARY KEY (chain_id, upgrade_id, offset_hours);


--
-- Name: upgrade_plan_audit_log upgrade_plan_audit_log_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.upgrade_plan_audit_log
    ADD CONSTRAINT upgrade_plan_audit_log_pkey PRIMARY KEY (id);


--
-- Name: upgrade_plan_node_progress upgrade_plan_node_progress_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.upgrade_plan_node_progress
    ADD CONSTRAINT upgrade_plan_node_progress_pkey PRIMARY KEY (id);


--
-- Name: upgrade_plan_node_progress upgrade_plan_node_progress_plan_id_node_id_key; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.upgrade_plan_node_progress
    ADD CONSTRAINT upgrade_plan_node_progress_plan_id_node_id_key UNIQUE (plan_id, node_id);


--
-- Name: upgrade_plans upgrade_plans_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.upgrade_plans
    ADD CONSTRAINT upgrade_plans_pkey PRIMARY KEY (id);


--
-- Name: bootnodes uq_bootnodes_enode_network; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.bootnodes
    ADD CONSTRAINT uq_bootnodes_enode_network UNIQUE (enode, network);


--
-- Name: validator_performance validator_performance_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.validator_performance
    ADD CONSTRAINT validator_performance_pkey PRIMARY KEY (id);


--
-- Name: validator_slo_configs validator_slo_configs_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.validator_slo_configs
    ADD CONSTRAINT validator_slo_configs_pkey PRIMARY KEY (scope);


--
-- Name: watchdog_jobs watchdog_jobs_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.watchdog_jobs
    ADD CONSTRAINT watchdog_jobs_pkey PRIMARY KEY (id);


--
-- Name: watchlist watchlist_operator_id_address_key; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.watchlist
    ADD CONSTRAINT watchlist_operator_id_address_key UNIQUE (operator_id, address);


--
-- Name: watchlist watchlist_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.watchlist
    ADD CONSTRAINT watchlist_pkey PRIMARY KEY (id);


--
-- Name: webhook_deliveries webhook_deliveries_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.webhook_deliveries
    ADD CONSTRAINT webhook_deliveries_pkey PRIMARY KEY (id);


--
-- Name: whale_flow_events whale_flow_events_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.whale_flow_events
    ADD CONSTRAINT whale_flow_events_pkey PRIMARY KEY (id);


--
-- Name: xdc_price_daily xdc_price_daily_pkey; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.xdc_price_daily
    ADD CONSTRAINT xdc_price_daily_pkey PRIMARY KEY (id);


--
-- Name: xdc_price_daily xdc_price_daily_price_day_key; Type: CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.xdc_price_daily
    ADD CONSTRAINT xdc_price_daily_price_day_key UNIQUE (price_day);


--
-- Name: failover_events_concurrent_unique; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX failover_events_concurrent_unique ON skynet.failover_events USING btree (pair_id, overlap_started_at) WHERE ((event_type)::text = 'concurrent_signing'::text);


--
-- Name: failover_events_failover_unique; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX failover_events_failover_unique ON skynet.failover_events USING btree (pair_id, from_node, to_node, to_first_signed_at) WHERE ((event_type)::text = 'failover'::text);


--
-- Name: idx_admin_audit_log_created; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_admin_audit_log_created ON skynet.admin_audit_log USING btree (created_at DESC);


--
-- Name: idx_admin_audit_log_org_created; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_admin_audit_log_org_created ON skynet.admin_audit_log USING btree (org_id, created_at DESC);


--
-- Name: idx_alert_cluster_members_cluster; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_alert_cluster_members_cluster ON skynet.alert_cluster_members USING btree (cluster_id, origin_score DESC NULLS LAST);


--
-- Name: idx_alert_clusters_active; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_alert_clusters_active ON skynet.alert_clusters USING btree (status, last_alert_at DESC);


--
-- Name: idx_alert_clusters_key; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX idx_alert_clusters_key ON skynet.alert_clusters USING btree (cluster_key);


--
-- Name: idx_alert_condition_states_rule; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_alert_condition_states_rule ON skynet.alert_condition_states USING btree (rule_id);


--
-- Name: idx_alert_history_node_id; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_alert_history_node_id ON skynet.alert_history USING btree (node_id);


--
-- Name: idx_alert_history_rule_id; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_alert_history_rule_id ON skynet.alert_history USING btree (rule_id);


--
-- Name: idx_alert_history_sent_at; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_alert_history_sent_at ON skynet.alert_history USING btree (sent_at DESC);


--
-- Name: idx_alert_investigations_alert; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_alert_investigations_alert ON skynet.alert_investigations USING btree (alert_id, created_at DESC);


--
-- Name: idx_alert_investigations_created; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_alert_investigations_created ON skynet.alert_investigations USING btree (created_at DESC);


--
-- Name: idx_alert_rule_channels_channel; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_alert_rule_channels_channel ON skynet.alert_rule_channels USING btree (channel_id);


--
-- Name: idx_alert_rules_active; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_alert_rules_active ON skynet.alert_rules USING btree (is_active);


--
-- Name: idx_alert_rules_config_slug; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX idx_alert_rules_config_slug ON skynet.alert_rules USING btree (config_slug);


--
-- Name: idx_alert_rules_node_id; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_alert_rules_node_id ON skynet.alert_rules USING btree (node_id);


--
-- Name: idx_alert_rules_type; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_alert_rules_type ON skynet.alert_rules USING btree (type);


--
-- Name: idx_alert_silences_ends_at; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_alert_silences_ends_at ON skynet.alert_silences USING btree (ends_at);


--
-- Name: idx_alert_silences_starts_at; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_alert_silences_starts_at ON skynet.alert_silences USING btree (starts_at);


--
-- Name: idx_alert_tx_simulations_alert; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_alert_tx_simulations_alert ON skynet.alert_tx_simulations USING btree (alert_id, created_at DESC);


--
-- Name: idx_alert_tx_simulations_tx; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_alert_tx_simulations_tx ON skynet.alert_tx_simulations USING btree (tx_hash);


--
-- Name: idx_alerts_created_at; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_alerts_created_at ON skynet.alerts USING btree (created_at DESC);


--
-- Name: idx_alerts_fingerprint_active; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX idx_alerts_fingerprint_active ON skynet.alerts USING btree (fingerprint) WHERE (((status)::text = 'active'::text) AND (fingerprint IS NOT NULL));


--
-- Name: idx_alerts_node_created; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_alerts_node_created ON skynet.alerts USING btree (node_id, created_at DESC);


--
-- Name: idx_alerts_rule_type_node; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_alerts_rule_type_node ON skynet.alerts USING btree (rule_type, node_id, triggered_at DESC) WHERE (rule_type IS NOT NULL);


--
-- Name: idx_alerts_unacked_escalation; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_alerts_unacked_escalation ON skynet.alerts USING btree (severity, triggered_at) WHERE (((status)::text = 'active'::text) AND (acknowledged_at IS NULL));


--
-- Name: idx_api_keys_key; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_api_keys_key ON skynet.api_keys USING btree (key);


--
-- Name: idx_api_keys_key_hash; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX idx_api_keys_key_hash ON skynet.api_keys USING btree (key_hash);


--
-- Name: idx_api_keys_node; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_api_keys_node ON skynet.api_keys USING btree (node_id);


--
-- Name: idx_api_usage_events_key_ts; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_api_usage_events_key_ts ON skynet.api_usage_events USING btree (key_label, ts DESC);


--
-- Name: idx_api_usage_events_ts; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_api_usage_events_ts ON skynet.api_usage_events USING btree (ts DESC);


--
-- Name: idx_audit_log_action; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_audit_log_action ON skynet.audit_log USING btree (action, created_at DESC);


--
-- Name: idx_audit_log_actor; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_audit_log_actor ON skynet.audit_log USING btree (actor, created_at DESC);


--
-- Name: idx_audit_log_created_at; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_audit_log_created_at ON skynet.audit_log USING btree (created_at DESC);


--
-- Name: idx_audit_log_target; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_audit_log_target ON skynet.audit_log USING btree (target_type, target_id, created_at DESC);


--
-- Name: idx_block_propagation_chain_block; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_block_propagation_chain_block ON skynet.block_propagation USING btree (chain_id, block_number DESC);


--
-- Name: idx_block_propagation_received; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_block_propagation_received ON skynet.block_propagation USING btree (received_at DESC);


--
-- Name: idx_bootnodes_network_active_seen; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_bootnodes_network_active_seen ON skynet.bootnodes USING btree (network, is_active, last_seen DESC);


--
-- Name: idx_bootnodes_network_client_active_seen; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_bootnodes_network_client_active_seen ON skynet.bootnodes USING btree (network, client_type, is_active, last_seen DESC);


--
-- Name: idx_bridge_watches_active; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_bridge_watches_active ON skynet.bridge_watches USING btree (is_active) WHERE is_active;


--
-- Name: idx_bridge_watches_dedup; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX idx_bridge_watches_dedup ON skynet.bridge_watches USING btree (lock_chain_id, lower((lock_address)::text), mint_chain_id, lower((mint_address)::text));


--
-- Name: idx_broadcast_deliveries_broadcast; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_broadcast_deliveries_broadcast ON skynet.broadcast_deliveries USING btree (broadcast_id, status);


--
-- Name: idx_broadcast_deliveries_retry; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_broadcast_deliveries_retry ON skynet.broadcast_deliveries USING btree (status, updated_at) WHERE ((status)::text = 'failed'::text);


--
-- Name: idx_broadcasts_window; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_broadcasts_window ON skynet.broadcasts USING btree (starts_at, ends_at);


--
-- Name: idx_censorship_events_block; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_censorship_events_block ON skynet.censorship_events USING btree (block_number);


--
-- Name: idx_censorship_events_detected; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_censorship_events_detected ON skynet.censorship_events USING btree (detected_at DESC);


--
-- Name: idx_censorship_events_masternode; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_censorship_events_masternode ON skynet.censorship_events USING btree (masternode, detected_at DESC);


--
-- Name: idx_chain_blocks_hash; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_chain_blocks_hash ON skynet.chain_blocks USING btree (chain_id, hash);


--
-- Name: idx_chain_logs_address_block; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_chain_logs_address_block ON skynet.chain_logs USING btree (chain_id, address, block_number DESC);


--
-- Name: idx_chain_logs_event; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_chain_logs_event ON skynet.chain_logs USING btree (chain_id, event_name, block_number DESC);


--
-- Name: idx_chain_reorg_events_chain_time; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_chain_reorg_events_chain_time ON skynet.chain_reorg_events USING btree (chain_id, detected_at DESC);


--
-- Name: idx_chain_transactions_block; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_chain_transactions_block ON skynet.chain_transactions USING btree (chain_id, block_number);


--
-- Name: idx_chain_usage_rollups_period; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_chain_usage_rollups_period ON skynet.chain_usage_rollups USING btree (period, period_start DESC);


--
-- Name: idx_client_diversity_snapshots_lookup; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_client_diversity_snapshots_lookup ON skynet.client_diversity_snapshots USING btree (chain_id, snapshot_date);


--
-- Name: idx_client_version_snapshots_trend; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_client_version_snapshots_trend ON skynet.client_version_snapshots USING btree (chain_id, client_key, snapshot_day);


--
-- Name: idx_cold_tier_exports_range; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_cold_tier_exports_range ON skynet.cold_tier_exports USING btree (range_start, range_end);


--
-- Name: idx_command_queue_created_at; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_command_queue_created_at ON skynet.command_queue USING btree (created_at DESC);


--
-- Name: idx_command_queue_node_created; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_command_queue_node_created ON skynet.command_queue USING btree (node_id, created_at DESC);


--
-- Name: idx_command_queue_upgrade_plan; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_command_queue_upgrade_plan ON skynet.command_queue USING btree (upgrade_plan_id);


--
-- Name: idx_commands_node_status; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_commands_node_status ON skynet.command_queue USING btree (node_id, status);


--
-- Name: idx_commands_pending; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_commands_pending ON skynet.command_queue USING btree (status, created_at) WHERE ((status)::text = 'pending'::text);


--
-- Name: idx_community_chain; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_community_chain ON skynet.community_nodes USING btree (chain_id, last_report DESC);


--
-- Name: idx_compliance_log_action_time; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_compliance_log_action_time ON skynet.compliance_log USING btree (action, logged_at DESC);


--
-- Name: idx_compliance_log_actor_time; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_compliance_log_actor_time ON skynet.compliance_log USING btree (actor, logged_at DESC);


--
-- Name: idx_config_drift_history_node; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_config_drift_history_node ON skynet.node_config_drift_history USING btree (node_id, recorded_at DESC);


--
-- Name: idx_config_drift_not_ok; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_config_drift_not_ok ON skynet.node_config_drift USING btree (node_id) WHERE (ok = false);


--
-- Name: idx_consensus_health_epoch; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_consensus_health_epoch ON skynet.consensus_health USING btree (epoch_number);


--
-- Name: idx_consensus_health_network_time; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_consensus_health_network_time ON skynet.consensus_health_scores USING btree (network_id, recorded_at DESC);


--
-- Name: idx_consensus_health_time; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_consensus_health_time ON skynet.consensus_health USING btree (calculated_at DESC);


--
-- Name: idx_consensus_metrics_network_epoch; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_consensus_metrics_network_epoch ON skynet.consensus_metrics USING btree (network_id, epoch);


--
-- Name: idx_container_health_status; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_container_health_status ON skynet.container_health USING btree (health_status) WHERE ((health_status)::text <> 'healthy'::text);


--
-- Name: idx_contract_watches_active; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_contract_watches_active ON skynet.contract_watches USING btree (is_active) WHERE is_active;


--
-- Name: idx_contract_watches_dedup; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX idx_contract_watches_dedup ON skynet.contract_watches USING btree (chain_id, lower((address)::text), lower((topic0)::text));


--
-- Name: idx_db_size_history_node_time; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_db_size_history_node_time ON skynet.db_size_history USING btree (node_id, recorded_at DESC);


--
-- Name: idx_decentralization_snapshots_day; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_decentralization_snapshots_day ON skynet.decentralization_snapshots USING btree (snapshot_day DESC);


--
-- Name: idx_developer_activity_snapshots_day; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_developer_activity_snapshots_day ON skynet.developer_activity_snapshots USING btree (snapshot_day DESC);


--
-- Name: idx_divergence_block_height; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_divergence_block_height ON skynet.block_divergence_events USING btree (block_height DESC);


--
-- Name: idx_divergence_detected_at; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_divergence_detected_at ON skynet.block_divergence_events USING btree (detected_at DESC);


--
-- Name: idx_divergence_events_block; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_divergence_events_block ON skynet.divergence_events USING btree (block_number);


--
-- Name: idx_divergence_events_detected; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_divergence_events_detected ON skynet.divergence_events USING btree (detected_at DESC);


--
-- Name: idx_divergence_events_severity; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_divergence_events_severity ON skynet.divergence_events USING btree (severity);


--
-- Name: idx_divergence_events_unresolved; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_divergence_events_unresolved ON skynet.divergence_events USING btree (resolved_at) WHERE (resolved_at IS NULL);


--
-- Name: idx_divergence_unresolved; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_divergence_unresolved ON skynet.block_divergence_events USING btree (detected_at DESC) WHERE (resolved_at IS NULL);


--
-- Name: idx_dormancy_watches_active; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_dormancy_watches_active ON skynet.dormancy_watches USING btree (is_active) WHERE is_active;


--
-- Name: idx_dormancy_watches_dedup; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX idx_dormancy_watches_dedup ON skynet.dormancy_watches USING btree (chain_id, lower((address)::text));


--
-- Name: idx_equivocation_events_block; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_equivocation_events_block ON skynet.equivocation_events USING btree (block_number);


--
-- Name: idx_equivocation_events_detected; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_equivocation_events_detected ON skynet.equivocation_events USING btree (detected_at DESC);


--
-- Name: idx_equivocation_events_masternode; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_equivocation_events_masternode ON skynet.equivocation_events USING btree (masternode, detected_at DESC);


--
-- Name: idx_error_events_group; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_error_events_group ON skynet.error_events USING btree (group_id, occurred_at DESC);


--
-- Name: idx_error_groups_fingerprint; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX idx_error_groups_fingerprint ON skynet.error_groups USING btree (fingerprint);


--
-- Name: idx_error_groups_status_seen; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_error_groups_status_seen ON skynet.error_groups USING btree (status, last_seen_at DESC);


--
-- Name: idx_event_annotations_time; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_event_annotations_time ON skynet.event_annotations USING btree (network, occurred_at);


--
-- Name: idx_event_subscriptions_active; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_event_subscriptions_active ON skynet.event_subscriptions USING btree (is_active) WHERE is_active;


--
-- Name: idx_exchange_reserve_snapshots_wallet_time; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_exchange_reserve_snapshots_wallet_time ON skynet.exchange_reserve_snapshots USING btree (wallet_id, taken_at DESC);


--
-- Name: idx_exchange_wallets_active; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_exchange_wallets_active ON skynet.exchange_wallets USING btree (is_active) WHERE is_active;


--
-- Name: idx_exchange_wallets_dedup; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX idx_exchange_wallets_dedup ON skynet.exchange_wallets USING btree (chain_id, lower((address)::text));


--
-- Name: idx_expiry_monitors_active; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_expiry_monitors_active ON skynet.expiry_monitors USING btree (kind, id) WHERE (is_active = true);


--
-- Name: idx_expiry_monitors_target; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX idx_expiry_monitors_target ON skynet.expiry_monitors USING btree (kind, lower(target), port);


--
-- Name: idx_exploit_bot_findings_bot; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_exploit_bot_findings_bot ON skynet.exploit_bot_findings USING btree (bot_id, detected_at DESC);


--
-- Name: idx_exploit_bot_findings_detected; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_exploit_bot_findings_detected ON skynet.exploit_bot_findings USING btree (detected_at DESC);


--
-- Name: idx_exploit_bot_findings_subject; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_exploit_bot_findings_subject ON skynet.exploit_bot_findings USING btree (subject, detected_at DESC);


--
-- Name: idx_exploit_bot_states_updated; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_exploit_bot_states_updated ON skynet.exploit_bot_states USING btree (updated_at DESC);


--
-- Name: idx_explorer_integrity_runs_explorer_time; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_explorer_integrity_runs_explorer_time ON skynet.explorer_integrity_runs USING btree (explorer, checked_at DESC);


--
-- Name: idx_explorer_watchdog_history_explorer_time; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_explorer_watchdog_history_explorer_time ON skynet.explorer_watchdog_history USING btree (explorer, checked_at DESC);


--
-- Name: idx_failover_events_masternode; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_failover_events_masternode ON skynet.failover_events USING btree (masternode, detected_at DESC);


--
-- Name: idx_failover_events_pair; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_failover_events_pair ON skynet.failover_events USING btree (pair_id, detected_at DESC);


--
-- Name: idx_frontend_integrity_active; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_frontend_integrity_active ON skynet.frontend_integrity_monitors USING btree (id) WHERE (is_active = true);


--
-- Name: idx_frontend_integrity_url; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX idx_frontend_integrity_url ON skynet.frontend_integrity_monitors USING btree (lower(url));


--
-- Name: idx_gap_blocks_block; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_gap_blocks_block ON skynet.gap_blocks USING btree (block_number);


--
-- Name: idx_gap_blocks_detected; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_gap_blocks_detected ON skynet.gap_blocks USING btree (detected_at DESC);


--
-- Name: idx_gap_blocks_epoch; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_gap_blocks_epoch ON skynet.gap_blocks USING btree (epoch_number);


--
-- Name: idx_gap_blocks_producer; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_gap_blocks_producer ON skynet.gap_blocks USING btree (expected_producer);


--
-- Name: idx_health_time; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_health_time ON skynet.network_health USING btree (collected_at DESC);


--
-- Name: idx_heartbeat_monitors_name; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX idx_heartbeat_monitors_name ON skynet.heartbeat_monitors USING btree (name);


--
-- Name: idx_heartbeat_monitors_token_hash; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX idx_heartbeat_monitors_token_hash ON skynet.heartbeat_monitors USING btree (token_hash);


--
-- Name: idx_incident_knowledge_incident; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX idx_incident_knowledge_incident ON skynet.incident_knowledge USING btree (incident_id) WHERE (incident_id IS NOT NULL);


--
-- Name: idx_incident_knowledge_search; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_incident_knowledge_search ON skynet.incident_knowledge USING gin (search);


--
-- Name: idx_incident_knowledge_tags; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_incident_knowledge_tags ON skynet.incident_knowledge USING gin (tags);


--
-- Name: idx_incident_knowledge_type; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_incident_knowledge_type ON skynet.incident_knowledge USING btree (incident_type, updated_at DESC);


--
-- Name: idx_incident_summaries_incident; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_incident_summaries_incident ON skynet.incident_summaries USING btree (incident_id, created_at DESC);


--
-- Name: idx_incident_timeline_alert_dedup; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX idx_incident_timeline_alert_dedup ON skynet.incident_timeline USING btree (incident_id, ((metadata ->> 'alert_id'::text))) WHERE (metadata ? 'alert_id'::text);


--
-- Name: idx_incident_timeline_incident_time; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_incident_timeline_incident_time ON skynet.incident_timeline USING btree (incident_id, occurred_at);


--
-- Name: idx_incidents_detected_at; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_incidents_detected_at ON skynet.incidents USING btree (detected_at DESC);


--
-- Name: idx_incidents_fingerprint_unique; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX idx_incidents_fingerprint_unique ON skynet.incidents USING btree (fingerprint) WHERE (fingerprint IS NOT NULL);


--
-- Name: idx_incidents_node; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_incidents_node ON skynet.incidents USING btree (node_id);


--
-- Name: idx_incidents_node_detected; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_incidents_node_detected ON skynet.incidents USING btree (node_id, detected_at DESC);


--
-- Name: idx_incidents_node_status_time; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_incidents_node_status_time ON skynet.incidents USING btree (node_id, status, detected_at DESC);


--
-- Name: idx_incidents_status; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_incidents_status ON skynet.incidents USING btree (status, detected_at DESC);


--
-- Name: idx_incidents_type; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_incidents_type ON skynet.incidents USING btree (type);


--
-- Name: idx_incidents_type_detected; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_incidents_type_detected ON skynet.incidents USING btree (type, detected_at DESC);


--
-- Name: idx_indexer_backfill_jobs_status; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_indexer_backfill_jobs_status ON skynet.indexer_backfill_jobs USING btree (status, id);


--
-- Name: idx_ingest_audit_findings_detected; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_ingest_audit_findings_detected ON skynet.ingest_audit_findings USING btree (detected_at DESC);


--
-- Name: idx_ingest_audit_findings_kind_detected; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_ingest_audit_findings_kind_detected ON skynet.ingest_audit_findings USING btree (kind, detected_at DESC);


--
-- Name: idx_ingest_traces_node_started; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_ingest_traces_node_started ON skynet.ingest_traces USING btree (node_name, started_at DESC);


--
-- Name: idx_ingest_traces_started; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_ingest_traces_started ON skynet.ingest_traces USING btree (started_at DESC);


--
-- Name: idx_ingestion_idempotency_first_seen; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_ingestion_idempotency_first_seen ON skynet.ingestion_idempotency USING btree (first_seen);


--
-- Name: idx_ingestion_idempotency_key_fingerprint; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_ingestion_idempotency_key_fingerprint ON skynet.ingestion_idempotency USING btree (key_fingerprint);


--
-- Name: idx_issues_duplicate_of; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_issues_duplicate_of ON skynet.issues USING btree (duplicate_of) WHERE (duplicate_of IS NOT NULL);


--
-- Name: idx_issues_last_seen; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_issues_last_seen ON skynet.issues USING btree (last_seen DESC);


--
-- Name: idx_issues_node_id; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_issues_node_id ON skynet.issues USING btree (node_id);


--
-- Name: idx_issues_severity; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_issues_severity ON skynet.issues USING btree (severity);


--
-- Name: idx_issues_status; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_issues_status ON skynet.issues USING btree (status, last_seen DESC);


--
-- Name: idx_issues_type; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_issues_type ON skynet.issues USING btree (type);


--
-- Name: idx_marketplace_listings_category; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_marketplace_listings_category ON skynet.marketplace_listings USING btree (status, category, created_at DESC);


--
-- Name: idx_masternode_claim_challenges_address; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_masternode_claim_challenges_address ON skynet.masternode_claim_challenges USING btree (address, created_at DESC);


--
-- Name: idx_masternode_history_network_epoch; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_masternode_history_network_epoch ON skynet.masternode_history USING btree (network_id, epoch);


--
-- Name: idx_masternode_identities_moniker; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_masternode_identities_moniker ON skynet.masternode_identities USING btree (moniker);


--
-- Name: idx_masternode_lifecycle_operator; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_masternode_lifecycle_operator ON skynet.masternode_lifecycle USING btree (operator_slug) WHERE (operator_slug IS NOT NULL);


--
-- Name: idx_masternode_lifecycle_status_unlock; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_masternode_lifecycle_status_unlock ON skynet.masternode_lifecycle USING btree (status, unlock_at);


--
-- Name: idx_masternode_metrics_address_epoch; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_masternode_metrics_address_epoch ON skynet.masternode_metrics USING btree (address, epoch);


--
-- Name: idx_masternode_scores_address; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_masternode_scores_address ON skynet.masternode_scores USING btree (address);


--
-- Name: idx_masternode_scores_epoch; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_masternode_scores_epoch ON skynet.masternode_scores USING btree (epoch);


--
-- Name: idx_masternode_scores_tier; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_masternode_scores_tier ON skynet.masternode_scores USING btree (tier);


--
-- Name: idx_masternode_snapshots_chain_epoch; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_masternode_snapshots_chain_epoch ON skynet.masternode_snapshots USING btree (chain_id, epoch DESC);


--
-- Name: idx_masternode_stake_history_address_epoch; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_masternode_stake_history_address_epoch ON skynet.masternode_stake_history USING btree (address, epoch DESC);


--
-- Name: idx_masternode_stake_history_epoch; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_masternode_stake_history_epoch ON skynet.masternode_stake_history USING btree (epoch DESC);


--
-- Name: idx_mempool_txs_open; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_mempool_txs_open ON skynet.mempool_txs USING btree (chain_id, status);


--
-- Name: idx_mempool_txs_status_updated; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_mempool_txs_status_updated ON skynet.mempool_txs USING btree (status_updated_at);


--
-- Name: idx_metrics_block_hash; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_metrics_block_hash ON skynet.node_metrics USING btree (block_hash) WHERE (block_hash IS NOT NULL);


--
-- Name: idx_metrics_client_time; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_metrics_client_time ON skynet.node_metrics USING btree (client_type, collected_at DESC);


--
-- Name: idx_metrics_collected_at; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_metrics_collected_at ON skynet.node_metrics USING btree (collected_at DESC);


--
-- Name: idx_metrics_height_hash; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_metrics_height_hash ON skynet.node_metrics USING btree (block_height, block_hash) WHERE (block_hash IS NOT NULL);


--
-- Name: idx_metrics_history_node_recorded; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_metrics_history_node_recorded ON skynet.metrics_history USING btree (node_id, recorded_at DESC);


--
-- Name: idx_metrics_history_recorded; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_metrics_history_recorded ON skynet.metrics_history USING btree (recorded_at DESC);


--
-- Name: idx_metrics_node_time; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_metrics_node_time ON skynet.node_metrics USING btree (node_id, collected_at DESC);


--
-- Name: idx_metrics_stall; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_metrics_stall ON skynet.node_metrics USING btree (node_id, stall_hours DESC) WHERE (stall_hours > (0)::double precision);


--
-- Name: idx_mn_addr_time; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_mn_addr_time ON skynet.masternode_snapshots USING btree (address, collected_at DESC);


--
-- Name: idx_mn_epoch; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_mn_epoch ON skynet.masternode_snapshots USING btree (epoch);


--
-- Name: idx_monitoring_checks_enabled; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_monitoring_checks_enabled ON skynet.monitoring_checks USING btree (enabled);


--
-- Name: idx_multisig_queued_txs_dedup; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX idx_multisig_queued_txs_dedup ON skynet.multisig_queued_txs USING btree (watch_id, lower((safe_tx_hash)::text));


--
-- Name: idx_multisig_queued_txs_open; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_multisig_queued_txs_open ON skynet.multisig_queued_txs USING btree (watch_id, first_seen_at) WHERE (executed_at IS NULL);


--
-- Name: idx_multisig_signers_dedup; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX idx_multisig_signers_dedup ON skynet.multisig_signers USING btree (watch_id, lower((signer_address)::text));


--
-- Name: idx_multisig_watches_active; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_multisig_watches_active ON skynet.multisig_watches USING btree (is_active) WHERE is_active;


--
-- Name: idx_multisig_watches_dedup; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX idx_multisig_watches_dedup ON skynet.multisig_watches USING btree (chain_id, lower((safe_address)::text));


--
-- Name: idx_network_economics_daily_day; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_network_economics_daily_day ON skynet.network_economics_daily USING btree (day DESC);


--
-- Name: idx_network_security_posture_computed; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_network_security_posture_computed ON skynet.network_security_posture USING btree (computed_at DESC);


--
-- Name: idx_node_actions_node_time; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_node_actions_node_time ON skynet.node_actions USING btree (node_id, performed_at DESC);


--
-- Name: idx_node_client_heads_height; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_node_client_heads_height ON skynet.node_client_heads USING btree (block_height DESC);


--
-- Name: idx_node_client_heads_reported; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_node_client_heads_reported ON skynet.node_client_heads USING btree (reported_at DESC);


--
-- Name: idx_node_errors_node_time; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_node_errors_node_time ON skynet.node_errors USING btree (node_id, created_at DESC);


--
-- Name: idx_node_errors_node_type_time; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_node_errors_node_type_time ON skynet.node_errors USING btree (node_id, error_type, created_at DESC);


--
-- Name: idx_node_exec_metrics_node_ts; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_node_exec_metrics_node_ts ON skynet.node_exec_metrics USING btree (node_id, ts DESC);


--
-- Name: idx_node_exec_metrics_ts; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_node_exec_metrics_ts ON skynet.node_exec_metrics USING btree (ts DESC);


--
-- Name: idx_node_host_health_node_time; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_node_host_health_node_time ON skynet.node_host_health USING btree (node_id, collected_at DESC);


--
-- Name: idx_node_host_health_time; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_node_host_health_time ON skynet.node_host_health USING btree (collected_at DESC);


--
-- Name: idx_node_logs_collected_at; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_node_logs_collected_at ON skynet.node_logs USING btree (collected_at DESC);


--
-- Name: idx_node_logs_level_collected; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_node_logs_level_collected ON skynet.node_logs USING btree (level, collected_at DESC);


--
-- Name: idx_node_logs_node_collected; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_node_logs_node_collected ON skynet.node_logs USING btree (node_id, collected_at DESC);


--
-- Name: idx_node_metrics_hourly_bucket; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_node_metrics_hourly_bucket ON skynet.node_metrics_hourly USING btree (bucket);


--
-- Name: idx_nodes_active; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_nodes_active ON skynet.nodes USING btree (is_active);


--
-- Name: idx_nodes_archived_at; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_nodes_archived_at ON skynet.nodes USING btree (archived_at) WHERE (archived_at IS NOT NULL);


--
-- Name: idx_nodes_block_hash; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_nodes_block_hash ON skynet.nodes USING btree (block_hash) WHERE (block_hash IS NOT NULL);


--
-- Name: idx_nodes_hosting_provider; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_nodes_hosting_provider ON skynet.nodes USING btree (hosting_provider) WHERE (hosting_provider IS NOT NULL);


--
-- Name: idx_nodes_registration_pending; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_nodes_registration_pending ON skynet.nodes USING btree (created_at) WHERE ((registration_status)::text = 'pending'::text);


--
-- Name: idx_nodes_role; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_nodes_role ON skynet.nodes USING btree (role);


--
-- Name: idx_notifications_created; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_notifications_created ON skynet.notifications USING btree (created_at);


--
-- Name: idx_notifications_reference; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_notifications_reference ON skynet.notifications USING btree (reference_type, reference_id);


--
-- Name: idx_notifications_status; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_notifications_status ON skynet.notifications USING btree (status);


--
-- Name: idx_oncall_layers_schedule_index; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX idx_oncall_layers_schedule_index ON skynet.oncall_layers USING btree (schedule_id, layer_index);


--
-- Name: idx_oncall_overrides_schedule_window; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_oncall_overrides_schedule_window ON skynet.oncall_overrides USING btree (schedule_id, ends_at DESC);


--
-- Name: idx_oncall_schedules_active; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_oncall_schedules_active ON skynet.oncall_schedules USING btree (is_active) WHERE is_active;


--
-- Name: idx_oncall_schedules_name; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX idx_oncall_schedules_name ON skynet.oncall_schedules USING btree (lower((name)::text));


--
-- Name: idx_operator_attributions_operator; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_operator_attributions_operator ON skynet.operator_attributions USING btree (operator_id);


--
-- Name: idx_operator_report_subscriptions_operator; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_operator_report_subscriptions_operator ON skynet.operator_report_subscriptions USING btree (operator_id);


--
-- Name: idx_operator_reports_retry; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_operator_reports_retry ON skynet.operator_reports USING btree (status, attempts);


--
-- Name: idx_operator_reports_subscription; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_operator_reports_subscription ON skynet.operator_reports USING btree (subscription_id, period_start DESC);


--
-- Name: idx_operator_security_assessments_submitted; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_operator_security_assessments_submitted ON skynet.operator_security_assessments USING btree (submitted_at DESC);


--
-- Name: idx_operators_name; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_operators_name ON skynet.operators USING btree (name);


--
-- Name: idx_opt_node; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_opt_node ON skynet.optimization_history USING btree (node_id, created_at DESC);


--
-- Name: idx_p2p_peers_alive_seen; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_p2p_peers_alive_seen ON skynet.p2p_peers USING btree (alive, last_seen DESC);


--
-- Name: idx_p2p_peers_identity; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX idx_p2p_peers_identity ON skynet.p2p_peers USING btree (node_id, ip, udp_port);


--
-- Name: idx_p2p_peers_probed; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_p2p_peers_probed ON skynet.p2p_peers USING btree (last_probed NULLS FIRST);


--
-- Name: idx_peer_chain_fundamentals_day; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_peer_chain_fundamentals_day ON skynet.peer_chain_fundamentals USING btree (snapshot_day DESC);


--
-- Name: idx_peer_injection_log_node_time; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_peer_injection_log_node_time ON skynet.peer_injection_log USING btree (node_id, injected_at DESC);


--
-- Name: idx_peers_node_active; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_peers_node_active ON skynet.peers USING btree (node_id, is_active);


--
-- Name: idx_peers_node_last_seen; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_peers_node_last_seen ON skynet.peers USING btree (node_id, last_seen);


--
-- Name: idx_peers_node_time; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_peers_node_time ON skynet.peer_snapshots USING btree (node_id, collected_at DESC);


--
-- Name: idx_penalty_events_address_epoch; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_penalty_events_address_epoch ON skynet.penalty_events USING btree (address, epoch DESC);


--
-- Name: idx_penalty_events_detected_at; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_penalty_events_detected_at ON skynet.penalty_events USING btree (detected_at DESC);


--
-- Name: idx_penalty_events_type; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_penalty_events_type ON skynet.penalty_events USING btree (event_type, detected_at DESC);


--
-- Name: idx_price_deviation_history_asset_time; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_price_deviation_history_asset_time ON skynet.price_deviation_history USING btree (asset, checked_at DESC);


--
-- Name: idx_privileged_op_watches_active; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_privileged_op_watches_active ON skynet.privileged_op_watches USING btree (is_active) WHERE is_active;


--
-- Name: idx_privileged_op_watches_dedup; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX idx_privileged_op_watches_dedup ON skynet.privileged_op_watches USING btree (chain_id, lower((address)::text), op_type, COALESCE(lower((topic0)::text), ''::text));


--
-- Name: idx_protocol_upgrades_status; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_protocol_upgrades_status ON skynet.protocol_upgrades USING btree (status, target_block);


--
-- Name: idx_push_devices_owner; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_push_devices_owner ON skynet.push_devices USING btree (owner);


--
-- Name: idx_push_tickets_created; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_push_tickets_created ON skynet.push_tickets USING btree (created_at);


--
-- Name: idx_qc_metrics_block; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_qc_metrics_block ON skynet.qc_metrics USING btree (block_number);


--
-- Name: idx_qc_metrics_block_valid; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_qc_metrics_block_valid ON skynet.qc_metrics USING btree (block_number DESC, qc_valid);


--
-- Name: idx_qc_metrics_collected; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_qc_metrics_collected ON skynet.qc_metrics USING btree (collected_at DESC);


--
-- Name: idx_qc_metrics_epoch; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_qc_metrics_epoch ON skynet.qc_metrics USING btree (epoch_number);


--
-- Name: idx_rb_active_run; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX idx_rb_active_run ON skynet.runbook_runs USING btree (node_id, trigger_type) WHERE ((status)::text = ANY ((ARRAY['running'::character varying, 'awaiting_approval'::character varying])::text[]));


--
-- Name: idx_rb_runs_node; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_rb_runs_node ON skynet.runbook_runs USING btree (node_id, started_at DESC);


--
-- Name: idx_rb_runs_status; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_rb_runs_status ON skynet.runbook_runs USING btree (status, started_at DESC);


--
-- Name: idx_rb_runs_wake; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_rb_runs_wake ON skynet.runbook_runs USING btree (next_wake_at) WHERE (((status)::text = 'running'::text) AND (next_wake_at IS NOT NULL));


--
-- Name: idx_rbac_user_roles_role; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_rbac_user_roles_role ON skynet.rbac_user_roles USING btree (role_id);


--
-- Name: idx_registration_attempts_email; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_registration_attempts_email ON skynet.registration_attempts USING btree (email, created_at DESC) WHERE (email IS NOT NULL);


--
-- Name: idx_registration_attempts_ip; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_registration_attempts_ip ON skynet.registration_attempts USING btree (ip, created_at DESC);


--
-- Name: idx_relayer_workflow_executions_alert; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_relayer_workflow_executions_alert ON skynet.relayer_workflow_executions USING btree (alert_id);


--
-- Name: idx_relayer_workflow_executions_workflow; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_relayer_workflow_executions_workflow ON skynet.relayer_workflow_executions USING btree (workflow_id, created_at DESC);


--
-- Name: idx_relayer_workflows_enabled; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_relayer_workflows_enabled ON skynet.relayer_workflows USING btree (enabled) WHERE enabled;


--
-- Name: idx_replication_sinks_active; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_replication_sinks_active ON skynet.replication_sinks USING btree (is_active) WHERE is_active;


--
-- Name: idx_restart_history_node_time; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_restart_history_node_time ON skynet.restart_history USING btree (node_id, restarted_at DESC);


--
-- Name: idx_reward_ledger_address_epoch; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_reward_ledger_address_epoch ON skynet.reward_ledger USING btree (address, epoch DESC);


--
-- Name: idx_reward_ledger_epoch; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_reward_ledger_epoch ON skynet.reward_ledger USING btree (epoch DESC);


--
-- Name: idx_reward_ledger_recorded_at; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_reward_ledger_recorded_at ON skynet.reward_ledger USING btree (recorded_at DESC);


--
-- Name: idx_reward_payout_audits_address_epoch; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_reward_payout_audits_address_epoch ON skynet.reward_payout_audits USING btree (address, epoch DESC);


--
-- Name: idx_reward_payout_audits_audited_at; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_reward_payout_audits_audited_at ON skynet.reward_payout_audits USING btree (audited_at DESC);


--
-- Name: idx_reward_payout_audits_status; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_reward_payout_audits_status ON skynet.reward_payout_audits USING btree (status) WHERE (status <> 'matched'::text);


--
-- Name: idx_reward_shortfalls_address_epoch; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_reward_shortfalls_address_epoch ON skynet.reward_shortfalls USING btree (address, epoch DESC);


--
-- Name: idx_reward_shortfalls_detected_at; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_reward_shortfalls_detected_at ON skynet.reward_shortfalls USING btree (detected_at DESC);


--
-- Name: idx_rollout_health_gates_plan; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_rollout_health_gates_plan ON skynet.rollout_health_gates USING btree (plan_id, created_at DESC);


--
-- Name: idx_rollout_health_gates_status; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_rollout_health_gates_status ON skynet.rollout_health_gates USING btree (status);


--
-- Name: idx_rpc_loadtest_runs_endpoint; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_rpc_loadtest_runs_endpoint ON skynet.rpc_loadtest_runs USING btree (endpoint_url, started_at DESC);


--
-- Name: idx_rpc_loadtest_runs_scenario; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_rpc_loadtest_runs_scenario ON skynet.rpc_loadtest_runs USING btree (scenario_id, scenario_version, started_at DESC);


--
-- Name: idx_rpc_meter_events_consumer_ts; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_rpc_meter_events_consumer_ts ON skynet.rpc_meter_events USING btree (consumer, ts DESC);


--
-- Name: idx_rpc_meter_events_ts; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_rpc_meter_events_ts ON skynet.rpc_meter_events USING btree (ts DESC);


--
-- Name: idx_rpc_probe_results_endpoint_ts; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_rpc_probe_results_endpoint_ts ON skynet.rpc_probe_results USING btree (endpoint_url, ts DESC);


--
-- Name: idx_rpc_probe_results_ts; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_rpc_probe_results_ts ON skynet.rpc_probe_results USING btree (ts DESC);


--
-- Name: idx_rum_events_page_metric; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_rum_events_page_metric ON skynet.rum_events USING btree (page, metric, occurred_at DESC);


--
-- Name: idx_sanctions_screening_matches_active; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_sanctions_screening_matches_active ON skynet.sanctions_screening_matches USING btree (last_seen_at DESC) WHERE (resolved_at IS NULL);


--
-- Name: idx_sanctions_screening_runs_recent; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_sanctions_screening_runs_recent ON skynet.sanctions_screening_runs USING btree (screened_at DESC);


--
-- Name: idx_sandwich_attacks_attacker; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_sandwich_attacks_attacker ON skynet.sandwich_attacks USING btree (attacker, detected_at DESC);


--
-- Name: idx_sandwich_attacks_block; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_sandwich_attacks_block ON skynet.sandwich_attacks USING btree (block_number);


--
-- Name: idx_sandwich_attacks_detected; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_sandwich_attacks_detected ON skynet.sandwich_attacks USING btree (detected_at DESC);


--
-- Name: idx_saved_queries_name; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX idx_saved_queries_name ON skynet.saved_queries USING btree (lower((name)::text));


--
-- Name: idx_sealing_stats_epoch; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_sealing_stats_epoch ON skynet.sealing_stats USING btree (epoch DESC);


--
-- Name: idx_sealing_stats_masternode; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_sealing_stats_masternode ON skynet.sealing_stats USING btree (masternode, epoch DESC);


--
-- Name: idx_security_audits_date; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_security_audits_date ON skynet.security_audits USING btree (audit_date DESC NULLS LAST);


--
-- Name: idx_security_disclosures_seen; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_security_disclosures_seen ON skynet.security_disclosures USING btree (last_seen_at DESC);


--
-- Name: idx_security_disclosures_severity; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_security_disclosures_severity ON skynet.security_disclosures USING btree (severity, last_seen_at DESC);


--
-- Name: idx_security_response_drills_status; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_security_response_drills_status ON skynet.security_response_drills USING btree (status);


--
-- Name: idx_share_links_created_at; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_share_links_created_at ON skynet.share_links USING btree (created_at);


--
-- Name: idx_share_links_token; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX idx_share_links_token ON skynet.share_links USING btree (token);


--
-- Name: idx_sla_breaches_sla_status; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_sla_breaches_sla_status ON skynet.sla_breaches USING btree (sla_id, status);


--
-- Name: idx_sla_definitions_name; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX idx_sla_definitions_name ON skynet.sla_definitions USING btree (name);


--
-- Name: idx_sla_reports_sla_period; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_sla_reports_sla_period ON skynet.sla_reports USING btree (sla_id, period_end DESC);


--
-- Name: idx_stall_predictions_node_time; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_stall_predictions_node_time ON skynet.stall_predictions USING btree (node_id, predicted_at DESC);


--
-- Name: idx_stall_predictions_open; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_stall_predictions_open ON skynet.stall_predictions USING btree (node_id, predicted_at DESC) WHERE (outcome_recorded_at IS NULL);


--
-- Name: idx_stats_blocks_chain_number; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_stats_blocks_chain_number ON skynet.stats_blocks USING btree (chain_id, number DESC);


--
-- Name: idx_stats_blocks_first_seen; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_stats_blocks_first_seen ON skynet.stats_blocks USING btree (first_seen_at DESC);


--
-- Name: idx_status_page_updates_published_at; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_status_page_updates_published_at ON skynet.status_page_updates USING btree (published_at DESC);


--
-- Name: idx_status_subscribers_active; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_status_subscribers_active ON skynet.status_subscribers USING btree (status) WHERE ((status)::text = 'active'::text);


--
-- Name: idx_status_subscribers_pending_expiry; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_status_subscribers_pending_expiry ON skynet.status_subscribers USING btree (expires_at) WHERE ((status)::text = 'pending'::text);


--
-- Name: idx_threat_intel_matches_active; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_threat_intel_matches_active ON skynet.threat_intel_matches USING btree (last_seen_at DESC) WHERE (resolved_at IS NULL);


--
-- Name: idx_token_vesting_schedules_active; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_token_vesting_schedules_active ON skynet.token_vesting_schedules USING btree (is_active) WHERE is_active;


--
-- Name: idx_treasury_wallets_active; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_treasury_wallets_active ON skynet.treasury_wallets USING btree (is_active) WHERE is_active;


--
-- Name: idx_treasury_wallets_dedup; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX idx_treasury_wallets_dedup ON skynet.treasury_wallets USING btree (chain_id, lower((address)::text));


--
-- Name: idx_upgrade_audit_created; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_upgrade_audit_created ON skynet.upgrade_plan_audit_log USING btree (created_at);


--
-- Name: idx_upgrade_audit_plan; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_upgrade_audit_plan ON skynet.upgrade_plan_audit_log USING btree (plan_id);


--
-- Name: idx_upgrade_progress_node; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_upgrade_progress_node ON skynet.upgrade_plan_node_progress USING btree (node_id);


--
-- Name: idx_upgrade_progress_plan; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_upgrade_progress_plan ON skynet.upgrade_plan_node_progress USING btree (plan_id);


--
-- Name: idx_validator_perf_addr; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_validator_perf_addr ON skynet.validator_performance USING btree (address, calculated_at DESC);


--
-- Name: idx_validator_perf_addr_epoch; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_validator_perf_addr_epoch ON skynet.validator_performance USING btree (address, epoch_number);


--
-- Name: idx_validator_perf_epoch; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_validator_perf_epoch ON skynet.validator_performance USING btree (epoch_number);


--
-- Name: idx_validator_perf_epoch_score; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_validator_perf_epoch_score ON skynet.validator_performance USING btree (epoch_number, overall_score DESC);


--
-- Name: idx_watchdog_jobs_name; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX idx_watchdog_jobs_name ON skynet.watchdog_jobs USING btree (name);


--
-- Name: idx_watchlist_address; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_watchlist_address ON skynet.watchlist USING btree (address);


--
-- Name: idx_webhook_deliveries_created; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_webhook_deliveries_created ON skynet.webhook_deliveries USING btree (created_at DESC);


--
-- Name: idx_webhook_deliveries_due; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_webhook_deliveries_due ON skynet.webhook_deliveries USING btree (next_attempt_at) WHERE ((status)::text = 'pending'::text);


--
-- Name: idx_whale_flow_events_block; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_whale_flow_events_block ON skynet.whale_flow_events USING btree (chain_id, block_number DESC);


--
-- Name: idx_whale_flow_events_dedup; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX idx_whale_flow_events_dedup ON skynet.whale_flow_events USING btree (chain_id, tx_hash, flow_type);


--
-- Name: idx_xdc_price_daily_day; Type: INDEX; Schema: skynet; Owner: -
--

CREATE INDEX idx_xdc_price_daily_day ON skynet.xdc_price_daily USING btree (price_day DESC);


--
-- Name: nodes_name_nullchain_key; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX nodes_name_nullchain_key ON skynet.nodes USING btree (name) WHERE (chain_id IS NULL);


--
-- Name: uq_alert_templates_channel; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX uq_alert_templates_channel ON skynet.alert_templates USING btree (channel_id) WHERE (rule_id IS NULL);


--
-- Name: uq_alert_templates_channel_rule; Type: INDEX; Schema: skynet; Owner: -
--

CREATE UNIQUE INDEX uq_alert_templates_channel_rule ON skynet.alert_templates USING btree (channel_id, rule_id) WHERE (rule_id IS NOT NULL);


--
-- Name: nodes update_nodes_updated_at; Type: TRIGGER; Schema: skynet; Owner: -
--

CREATE TRIGGER update_nodes_updated_at BEFORE UPDATE ON skynet.nodes FOR EACH ROW EXECUTE FUNCTION skynet.update_updated_at_column();


--
-- Name: protocol_upgrades update_protocol_upgrades_updated_at; Type: TRIGGER; Schema: skynet; Owner: -
--

CREATE TRIGGER update_protocol_upgrades_updated_at BEFORE UPDATE ON skynet.protocol_upgrades FOR EACH ROW EXECUTE FUNCTION skynet.update_updated_at_column();


--
-- Name: admin_audit_log admin_audit_log_org_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.admin_audit_log
    ADD CONSTRAINT admin_audit_log_org_id_fkey FOREIGN KEY (org_id) REFERENCES skynet.organizations(id) ON DELETE SET NULL;


--
-- Name: alert_cluster_members alert_cluster_members_alert_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_cluster_members
    ADD CONSTRAINT alert_cluster_members_alert_id_fkey FOREIGN KEY (alert_id) REFERENCES skynet.alerts(id) ON DELETE CASCADE;


--
-- Name: alert_cluster_members alert_cluster_members_cluster_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_cluster_members
    ADD CONSTRAINT alert_cluster_members_cluster_id_fkey FOREIGN KEY (cluster_id) REFERENCES skynet.alert_clusters(id) ON DELETE CASCADE;


--
-- Name: alert_history alert_history_incident_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_history
    ADD CONSTRAINT alert_history_incident_id_fkey FOREIGN KEY (incident_id) REFERENCES skynet.incidents(id) ON DELETE SET NULL;


--
-- Name: alert_history alert_history_node_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_history
    ADD CONSTRAINT alert_history_node_id_fkey FOREIGN KEY (node_id) REFERENCES skynet.nodes(id) ON DELETE SET NULL;


--
-- Name: alert_history alert_history_rule_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_history
    ADD CONSTRAINT alert_history_rule_id_fkey FOREIGN KEY (rule_id) REFERENCES skynet.alert_rules(id) ON DELETE SET NULL;


--
-- Name: alert_investigations alert_investigations_alert_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_investigations
    ADD CONSTRAINT alert_investigations_alert_id_fkey FOREIGN KEY (alert_id) REFERENCES skynet.alerts(id) ON DELETE CASCADE;


--
-- Name: alert_rule_channels alert_rule_channels_channel_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_rule_channels
    ADD CONSTRAINT alert_rule_channels_channel_id_fkey FOREIGN KEY (channel_id) REFERENCES skynet.alert_channels(id) ON DELETE CASCADE;


--
-- Name: alert_rule_channels alert_rule_channels_rule_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_rule_channels
    ADD CONSTRAINT alert_rule_channels_rule_id_fkey FOREIGN KEY (rule_id) REFERENCES skynet.alert_rules(id) ON DELETE CASCADE;


--
-- Name: alert_rules alert_rules_node_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_rules
    ADD CONSTRAINT alert_rules_node_id_fkey FOREIGN KEY (node_id) REFERENCES skynet.nodes(id) ON DELETE CASCADE;


--
-- Name: alert_templates alert_templates_channel_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_templates
    ADD CONSTRAINT alert_templates_channel_id_fkey FOREIGN KEY (channel_id) REFERENCES skynet.alert_channels(id) ON DELETE CASCADE;


--
-- Name: alert_templates alert_templates_rule_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_templates
    ADD CONSTRAINT alert_templates_rule_id_fkey FOREIGN KEY (rule_id) REFERENCES skynet.alert_rules(id) ON DELETE CASCADE;


--
-- Name: alert_tx_simulations alert_tx_simulations_alert_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.alert_tx_simulations
    ADD CONSTRAINT alert_tx_simulations_alert_id_fkey FOREIGN KEY (alert_id) REFERENCES skynet.alerts(id) ON DELETE CASCADE;


--
-- Name: api_keys api_keys_node_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.api_keys
    ADD CONSTRAINT api_keys_node_id_fkey FOREIGN KEY (node_id) REFERENCES skynet.nodes(id);


--
-- Name: block_divergence_events block_divergence_events_node_a_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.block_divergence_events
    ADD CONSTRAINT block_divergence_events_node_a_id_fkey FOREIGN KEY (node_a_id) REFERENCES skynet.nodes(id) ON DELETE CASCADE;


--
-- Name: block_divergence_events block_divergence_events_node_b_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.block_divergence_events
    ADD CONSTRAINT block_divergence_events_node_b_id_fkey FOREIGN KEY (node_b_id) REFERENCES skynet.nodes(id) ON DELETE CASCADE;


--
-- Name: block_propagation block_propagation_node_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.block_propagation
    ADD CONSTRAINT block_propagation_node_id_fkey FOREIGN KEY (node_id) REFERENCES skynet.nodes(id) ON DELETE CASCADE;


--
-- Name: bootnodes bootnodes_source_node_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.bootnodes
    ADD CONSTRAINT bootnodes_source_node_id_fkey FOREIGN KEY (source_node_id) REFERENCES skynet.nodes(id) ON DELETE SET NULL;


--
-- Name: broadcast_deliveries broadcast_deliveries_broadcast_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.broadcast_deliveries
    ADD CONSTRAINT broadcast_deliveries_broadcast_id_fkey FOREIGN KEY (broadcast_id) REFERENCES skynet.broadcasts(id) ON DELETE CASCADE;


--
-- Name: broadcast_deliveries broadcast_deliveries_node_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.broadcast_deliveries
    ADD CONSTRAINT broadcast_deliveries_node_id_fkey FOREIGN KEY (node_id) REFERENCES skynet.nodes(id) ON DELETE CASCADE;


--
-- Name: command_queue command_queue_node_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.command_queue
    ADD CONSTRAINT command_queue_node_id_fkey FOREIGN KEY (node_id) REFERENCES skynet.nodes(id) ON DELETE CASCADE;


--
-- Name: command_queue command_queue_upgrade_plan_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.command_queue
    ADD CONSTRAINT command_queue_upgrade_plan_id_fkey FOREIGN KEY (upgrade_plan_id) REFERENCES skynet.upgrade_plans(id) ON DELETE SET NULL;


--
-- Name: container_health container_health_node_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.container_health
    ADD CONSTRAINT container_health_node_id_fkey FOREIGN KEY (node_id) REFERENCES skynet.nodes(id) ON DELETE CASCADE;


--
-- Name: db_size_history db_size_history_node_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.db_size_history
    ADD CONSTRAINT db_size_history_node_id_fkey FOREIGN KEY (node_id) REFERENCES skynet.nodes(id) ON DELETE CASCADE;


--
-- Name: error_events error_events_group_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.error_events
    ADD CONSTRAINT error_events_group_id_fkey FOREIGN KEY (group_id) REFERENCES skynet.error_groups(id) ON DELETE CASCADE;


--
-- Name: exchange_reserve_snapshots exchange_reserve_snapshots_wallet_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.exchange_reserve_snapshots
    ADD CONSTRAINT exchange_reserve_snapshots_wallet_id_fkey FOREIGN KEY (wallet_id) REFERENCES skynet.exchange_wallets(id) ON DELETE CASCADE;


--
-- Name: failover_events failover_events_pair_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.failover_events
    ADD CONSTRAINT failover_events_pair_id_fkey FOREIGN KEY (pair_id) REFERENCES skynet.failover_pairs(id) ON DELETE CASCADE;


--
-- Name: incident_knowledge incident_knowledge_incident_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.incident_knowledge
    ADD CONSTRAINT incident_knowledge_incident_id_fkey FOREIGN KEY (incident_id) REFERENCES skynet.incidents(id) ON DELETE SET NULL;


--
-- Name: incident_summaries incident_summaries_incident_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.incident_summaries
    ADD CONSTRAINT incident_summaries_incident_id_fkey FOREIGN KEY (incident_id) REFERENCES skynet.incidents(id) ON DELETE CASCADE;


--
-- Name: incident_timeline incident_timeline_incident_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.incident_timeline
    ADD CONSTRAINT incident_timeline_incident_id_fkey FOREIGN KEY (incident_id) REFERENCES skynet.incidents(id) ON DELETE CASCADE;


--
-- Name: incidents incidents_node_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.incidents
    ADD CONSTRAINT incidents_node_id_fkey FOREIGN KEY (node_id) REFERENCES skynet.nodes(id) ON DELETE CASCADE;


--
-- Name: issues issues_duplicate_of_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.issues
    ADD CONSTRAINT issues_duplicate_of_fkey FOREIGN KEY (duplicate_of) REFERENCES skynet.issues(id) ON DELETE SET NULL;


--
-- Name: issues issues_node_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.issues
    ADD CONSTRAINT issues_node_id_fkey FOREIGN KEY (node_id) REFERENCES skynet.nodes(id) ON DELETE CASCADE;


--
-- Name: metrics_history metrics_history_node_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.metrics_history
    ADD CONSTRAINT metrics_history_node_id_fkey FOREIGN KEY (node_id) REFERENCES skynet.nodes(id) ON DELETE CASCADE;


--
-- Name: multisig_queued_txs multisig_queued_txs_watch_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.multisig_queued_txs
    ADD CONSTRAINT multisig_queued_txs_watch_id_fkey FOREIGN KEY (watch_id) REFERENCES skynet.multisig_watches(id) ON DELETE CASCADE;


--
-- Name: multisig_signers multisig_signers_watch_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.multisig_signers
    ADD CONSTRAINT multisig_signers_watch_id_fkey FOREIGN KEY (watch_id) REFERENCES skynet.multisig_watches(id) ON DELETE CASCADE;


--
-- Name: node_actions node_actions_node_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.node_actions
    ADD CONSTRAINT node_actions_node_id_fkey FOREIGN KEY (node_id) REFERENCES skynet.nodes(id) ON DELETE CASCADE;


--
-- Name: node_client_heads node_client_heads_node_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.node_client_heads
    ADD CONSTRAINT node_client_heads_node_id_fkey FOREIGN KEY (node_id) REFERENCES skynet.nodes(id) ON DELETE CASCADE;


--
-- Name: node_config_drift_history node_config_drift_history_node_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.node_config_drift_history
    ADD CONSTRAINT node_config_drift_history_node_id_fkey FOREIGN KEY (node_id) REFERENCES skynet.nodes(id) ON DELETE CASCADE;


--
-- Name: node_config_drift node_config_drift_node_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.node_config_drift
    ADD CONSTRAINT node_config_drift_node_id_fkey FOREIGN KEY (node_id) REFERENCES skynet.nodes(id) ON DELETE CASCADE;


--
-- Name: node_cve_status node_cve_status_node_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.node_cve_status
    ADD CONSTRAINT node_cve_status_node_id_fkey FOREIGN KEY (node_id) REFERENCES skynet.nodes(id) ON DELETE CASCADE;


--
-- Name: node_errors node_errors_node_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.node_errors
    ADD CONSTRAINT node_errors_node_id_fkey FOREIGN KEY (node_id) REFERENCES skynet.nodes(id) ON DELETE CASCADE;


--
-- Name: node_exec_metrics node_exec_metrics_node_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.node_exec_metrics
    ADD CONSTRAINT node_exec_metrics_node_id_fkey FOREIGN KEY (node_id) REFERENCES skynet.nodes(id) ON DELETE CASCADE;


--
-- Name: node_host_health node_host_health_node_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.node_host_health
    ADD CONSTRAINT node_host_health_node_id_fkey FOREIGN KEY (node_id) REFERENCES skynet.nodes(id) ON DELETE CASCADE;


--
-- Name: node_logs node_logs_node_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.node_logs
    ADD CONSTRAINT node_logs_node_id_fkey FOREIGN KEY (node_id) REFERENCES skynet.nodes(id) ON DELETE CASCADE;


--
-- Name: node_metrics_hourly node_metrics_hourly_node_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.node_metrics_hourly
    ADD CONSTRAINT node_metrics_hourly_node_id_fkey FOREIGN KEY (node_id) REFERENCES skynet.nodes(id) ON DELETE CASCADE;


--
-- Name: node_metrics node_metrics_node_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.node_metrics
    ADD CONSTRAINT node_metrics_node_id_fkey FOREIGN KEY (node_id) REFERENCES skynet.nodes(id) ON DELETE CASCADE;


--
-- Name: oncall_layers oncall_layers_schedule_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.oncall_layers
    ADD CONSTRAINT oncall_layers_schedule_id_fkey FOREIGN KEY (schedule_id) REFERENCES skynet.oncall_schedules(id) ON DELETE CASCADE;


--
-- Name: oncall_overrides oncall_overrides_schedule_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.oncall_overrides
    ADD CONSTRAINT oncall_overrides_schedule_id_fkey FOREIGN KEY (schedule_id) REFERENCES skynet.oncall_schedules(id) ON DELETE CASCADE;


--
-- Name: operator_attributions operator_attributions_operator_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.operator_attributions
    ADD CONSTRAINT operator_attributions_operator_id_fkey FOREIGN KEY (operator_id) REFERENCES skynet.operators(id) ON DELETE CASCADE;


--
-- Name: operator_report_subscriptions operator_report_subscriptions_operator_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.operator_report_subscriptions
    ADD CONSTRAINT operator_report_subscriptions_operator_id_fkey FOREIGN KEY (operator_id) REFERENCES skynet.operators(id) ON DELETE CASCADE;


--
-- Name: operator_reports operator_reports_subscription_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.operator_reports
    ADD CONSTRAINT operator_reports_subscription_id_fkey FOREIGN KEY (subscription_id) REFERENCES skynet.operator_report_subscriptions(id) ON DELETE CASCADE;


--
-- Name: peer_injection_log peer_injection_log_node_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.peer_injection_log
    ADD CONSTRAINT peer_injection_log_node_id_fkey FOREIGN KEY (node_id) REFERENCES skynet.nodes(id) ON DELETE CASCADE;


--
-- Name: peer_snapshots peer_snapshots_node_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.peer_snapshots
    ADD CONSTRAINT peer_snapshots_node_id_fkey FOREIGN KEY (node_id) REFERENCES skynet.nodes(id) ON DELETE CASCADE;


--
-- Name: peers peers_node_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.peers
    ADD CONSTRAINT peers_node_id_fkey FOREIGN KEY (node_id) REFERENCES skynet.nodes(id) ON DELETE CASCADE;


--
-- Name: rbac_roles rbac_roles_org_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.rbac_roles
    ADD CONSTRAINT rbac_roles_org_id_fkey FOREIGN KEY (org_id) REFERENCES skynet.organizations(id) ON DELETE CASCADE;


--
-- Name: rbac_user_roles rbac_user_roles_role_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.rbac_user_roles
    ADD CONSTRAINT rbac_user_roles_role_id_fkey FOREIGN KEY (role_id) REFERENCES skynet.rbac_roles(id) ON DELETE CASCADE;


--
-- Name: rbac_user_roles rbac_user_roles_user_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.rbac_user_roles
    ADD CONSTRAINT rbac_user_roles_user_id_fkey FOREIGN KEY (user_id) REFERENCES skynet.rbac_users(id) ON DELETE CASCADE;


--
-- Name: rbac_users rbac_users_org_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.rbac_users
    ADD CONSTRAINT rbac_users_org_id_fkey FOREIGN KEY (org_id) REFERENCES skynet.organizations(id) ON DELETE CASCADE;


--
-- Name: relayer_workflow_executions relayer_workflow_executions_workflow_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.relayer_workflow_executions
    ADD CONSTRAINT relayer_workflow_executions_workflow_id_fkey FOREIGN KEY (workflow_id) REFERENCES skynet.relayer_workflows(id) ON DELETE CASCADE;


--
-- Name: restart_history restart_history_node_fk; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.restart_history
    ADD CONSTRAINT restart_history_node_fk FOREIGN KEY (node_id) REFERENCES skynet.nodes(id) ON DELETE CASCADE;


--
-- Name: rollout_health_gates rollout_health_gates_plan_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.rollout_health_gates
    ADD CONSTRAINT rollout_health_gates_plan_id_fkey FOREIGN KEY (plan_id) REFERENCES skynet.upgrade_plans(id) ON DELETE CASCADE;


--
-- Name: runbook_runs runbook_runs_node_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.runbook_runs
    ADD CONSTRAINT runbook_runs_node_id_fkey FOREIGN KEY (node_id) REFERENCES skynet.nodes(id) ON DELETE CASCADE;


--
-- Name: runbook_runs runbook_runs_runbook_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.runbook_runs
    ADD CONSTRAINT runbook_runs_runbook_id_fkey FOREIGN KEY (runbook_id) REFERENCES skynet.runbooks(id) ON DELETE CASCADE;


--
-- Name: sla_breaches sla_breaches_sla_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.sla_breaches
    ADD CONSTRAINT sla_breaches_sla_id_fkey FOREIGN KEY (sla_id) REFERENCES skynet.sla_definitions(id) ON DELETE CASCADE;


--
-- Name: sla_definitions sla_definitions_node_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.sla_definitions
    ADD CONSTRAINT sla_definitions_node_id_fkey FOREIGN KEY (node_id) REFERENCES skynet.nodes(id) ON DELETE CASCADE;


--
-- Name: sla_reports sla_reports_sla_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.sla_reports
    ADD CONSTRAINT sla_reports_sla_id_fkey FOREIGN KEY (sla_id) REFERENCES skynet.sla_definitions(id) ON DELETE CASCADE;


--
-- Name: sso_providers sso_providers_org_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.sso_providers
    ADD CONSTRAINT sso_providers_org_id_fkey FOREIGN KEY (org_id) REFERENCES skynet.organizations(id) ON DELETE CASCADE;


--
-- Name: stall_predictions stall_predictions_node_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.stall_predictions
    ADD CONSTRAINT stall_predictions_node_id_fkey FOREIGN KEY (node_id) REFERENCES skynet.nodes(id) ON DELETE CASCADE;


--
-- Name: status_page_updates status_page_updates_incident_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.status_page_updates
    ADD CONSTRAINT status_page_updates_incident_id_fkey FOREIGN KEY (incident_id) REFERENCES skynet.incidents(id) ON DELETE SET NULL;


--
-- Name: status_page_updates status_page_updates_summary_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.status_page_updates
    ADD CONSTRAINT status_page_updates_summary_id_fkey FOREIGN KEY (summary_id) REFERENCES skynet.incident_summaries(id) ON DELETE SET NULL;


--
-- Name: upgrade_plan_audit_log upgrade_plan_audit_log_plan_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.upgrade_plan_audit_log
    ADD CONSTRAINT upgrade_plan_audit_log_plan_id_fkey FOREIGN KEY (plan_id) REFERENCES skynet.upgrade_plans(id) ON DELETE CASCADE;


--
-- Name: upgrade_plan_node_progress upgrade_plan_node_progress_node_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.upgrade_plan_node_progress
    ADD CONSTRAINT upgrade_plan_node_progress_node_id_fkey FOREIGN KEY (node_id) REFERENCES skynet.nodes(id) ON DELETE CASCADE;


--
-- Name: upgrade_plan_node_progress upgrade_plan_node_progress_plan_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.upgrade_plan_node_progress
    ADD CONSTRAINT upgrade_plan_node_progress_plan_id_fkey FOREIGN KEY (plan_id) REFERENCES skynet.upgrade_plans(id) ON DELETE CASCADE;


--
-- Name: watchlist watchlist_operator_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.watchlist
    ADD CONSTRAINT watchlist_operator_id_fkey FOREIGN KEY (operator_id) REFERENCES skynet.operators(id) ON DELETE CASCADE;


--
-- Name: whale_flow_events whale_flow_events_exchange_wallet_id_fkey; Type: FK CONSTRAINT; Schema: skynet; Owner: -
--

ALTER TABLE ONLY skynet.whale_flow_events
    ADD CONSTRAINT whale_flow_events_exchange_wallet_id_fkey FOREIGN KEY (exchange_wallet_id) REFERENCES skynet.exchange_wallets(id) ON DELETE SET NULL;


--
-- PostgreSQL database dump complete
--
