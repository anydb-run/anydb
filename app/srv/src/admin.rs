//! Admin HTTP endpoint: Prometheus metrics, liveness and readiness.
//!
//! `/v1/usage` reports the node-local in-memory mirror of the worker that owns
//! the admin listener; the cluster-wide durable bills are persisted per node
//! under `<prefix>_<engine>` and `<prefix>_sys` tables, so a restarted node
//! loses only its own in-memory snapshot, never the accounting data.

use core::fmt::Write as _;
use std::io::Write as _;

use anydb::RuntimeMetric;
use anydb_net::CoreStat as ServerStat;
use anydb_usage::{UsageFilter, UsageRollup};

pub(crate) mod http;

/// Empty usage report returned when no rollup is attached.
const EMPTY_USAGE_JSON: &str = "{\"hourly\":[],\"daily\":[]}";

/// Periodic metrics and readiness sample published by one SQL worker core.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct CoreStatReport {
  /// Dense worker core index (`1..=worker_core_cnt` in topology mode).
  pub core_idx: usize,
  /// Whether this worker's PostgreSQL listeners are still accepting traffic.
  pub ready: bool,
  /// Connections currently executing a statement on this core.
  pub active_conn: u64,
  /// Connections parked in the idle set on this core.
  pub idle_conn: u64,
  /// Billed requests executed on this core.
  pub billing_request_cnt: u64,
  /// Usage slices flushed from this core.
  pub usage_flush_cnt: u64,
  /// Latest TSO round-trip time in microseconds observed on this core.
  pub tso_us: u64,
  /// Latest TiKV slow score observed on this core.
  pub tikv_slow_score: f64,
  /// Latest CDC lag in milliseconds observed on this core.
  pub cdc_lag_ms: u64,
  /// Coprocessor paging splits observed on this core.
  pub paging_split_cnt: u64,
  /// Bucket-skip scans observed on this core.
  pub skip_bucket_cnt: u64,
  /// Lock resolutions observed on this core.
  pub lock_resolve_cnt: u64,
  /// Region retries observed on this core.
  pub region_retry_cnt: u64,
  /// Replication lag in milliseconds observed on this core.
  pub replication_lag_ms: u64,
  /// Worker uptime in seconds.
  pub uptime_s: u64,
}

impl CoreStatReport {
  /// Snapshots one SQL worker core's live runtime metrics and connection counters.
  #[must_use]
  pub fn from_worker(
    core_idx: usize,
    ready: bool,
    metrics: &RuntimeMetric,
    stat_li: &[ServerStat],
  ) -> Self {
    let (active_conn, idle_conn) = if stat_li.is_empty() {
      (metrics.active_conn(), metrics.idle_conn())
    } else {
      (
        stat_li.iter().map(ServerStat::active).sum(),
        stat_li.iter().map(ServerStat::idle).sum(),
      )
    };
    Self {
      core_idx,
      ready,
      active_conn,
      idle_conn,
      billing_request_cnt: metrics.request_cnt(),
      usage_flush_cnt: metrics.usage_flush_cnt(),
      tso_us: metrics.tso_us(),
      tikv_slow_score: metrics.tikv_slow_score(),
      cdc_lag_ms: metrics.cdc_lag_ms(),
      paging_split_cnt: metrics.paging_split_cnt(),
      skip_bucket_cnt: metrics.skip_bucket_cnt(),
      lock_resolve_cnt: metrics.lock_resolve_cnt(),
      region_retry_cnt: metrics.region_retry_cnt(),
      replication_lag_ms: metrics.replication_lag_ms(),
      uptime_s: metrics.uptime_s(),
    }
  }
}

/// Point-in-time values exported by `/metrics`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct MetricsSnapshot {
  /// Node identifier.
  pub node_id: u32,
  /// Dedicated Infra core count, normally one.
  pub infra_core_cnt: usize,
  /// SQL worker core count.
  pub worker_core_cnt: usize,
  /// Connections parked in the idle set.
  pub idle_conn: u64,
  /// Connections currently running a statement.
  pub active_conn: u64,
  /// Mean TSO round trip in microseconds.
  pub tso_us: u64,
  /// TiKV `slow_score` of the busiest store.
  pub tikv_slow_score: f64,
  /// CDC resolved-timestamp lag in milliseconds.
  pub cdc_lag_ms: u64,
  /// Usage slices flushed to the Infra core.
  pub usage_flush_cnt: u64,
  /// Billed requests observed by the Infra core.
  pub billing_request_cnt: u64,
  /// Coprocessor paging splits.
  pub paging_split_cnt: u64,
  /// Scans that fell back from region buckets to a range scan.
  pub skip_bucket_cnt: u64,
  /// Resolved lock transactions.
  pub lock_resolve_cnt: u64,
  /// Region retries after `NotLeader` or `EpochNotMatch`.
  pub region_retry_cnt: u64,
  /// Replication lag in milliseconds.
  pub replication_lag_ms: u64,
  /// Creation-time tenant timeout template, if configured.
  pub default_tenant_timeout_ms: Option<u64>,
  /// Seconds since the process started.
  pub uptime_s: u64,
}

impl MetricsSnapshot {
  /// Folds live worker counters into this snapshot.
  pub fn apply_runtime(&mut self, metrics: &RuntimeMetric) {
    self.active_conn = metrics.active_conn();
    self.idle_conn = metrics.idle_conn();
    self.billing_request_cnt = metrics.request_cnt();
    self.usage_flush_cnt = metrics.usage_flush_cnt();
    self.tso_us = metrics.tso_us();
    self.tikv_slow_score = metrics.tikv_slow_score();
    self.cdc_lag_ms = metrics.cdc_lag_ms();
    self.paging_split_cnt = metrics.paging_split_cnt();
    self.skip_bucket_cnt = metrics.skip_bucket_cnt();
    self.lock_resolve_cnt = metrics.lock_resolve_cnt();
    self.region_retry_cnt = metrics.region_retry_cnt();
    self.replication_lag_ms = metrics.replication_lag_ms();
    self.uptime_s = metrics.uptime_s();
  }

  /// Replaces the connection gauges with live per-core server counters.
  pub fn apply_stat(&mut self, stat_li: &[ServerStat]) {
    if stat_li.is_empty() {
      return;
    }
    self.active_conn = stat_li.iter().map(ServerStat::active).sum();
    self.idle_conn = stat_li.iter().map(ServerStat::idle).sum();
  }

  /// Aggregates counters and gauges reported by all active SQL worker cores.
  pub fn apply_core_report_li(&mut self, report_li: &[CoreStatReport]) {
    let slot_li: Vec<Option<CoreStatReport>> = report_li.iter().copied().map(Some).collect();
    self.apply_report_slot_li(&slot_li);
  }

  /// Aggregates the latest per-core report slots and returns whether every
  /// reporting core is still ready.
  pub fn apply_report_slot_li(&mut self, slot_li: &[Option<CoreStatReport>]) -> bool {
    let mut active_conn = 0_u64;
    let mut idle_conn = 0_u64;
    let mut billing_request_cnt = 0_u64;
    let mut usage_flush_cnt = 0_u64;
    let mut paging_split_cnt = 0_u64;
    let mut skip_bucket_cnt = 0_u64;
    let mut lock_resolve_cnt = 0_u64;
    let mut region_retry_cnt = 0_u64;
    let mut tso_us = 0_u64;
    let mut tikv_slow_score = 0.0_f64;
    let mut cdc_lag_ms = 0_u64;
    let mut replication_lag_ms = 0_u64;
    let mut uptime_s = 0_u64;
    let mut ready = true;
    let mut reporting = false;
    for report in slot_li.iter().flatten() {
      reporting = true;
      ready &= report.ready;
      active_conn = active_conn.saturating_add(report.active_conn);
      idle_conn = idle_conn.saturating_add(report.idle_conn);
      billing_request_cnt = billing_request_cnt.saturating_add(report.billing_request_cnt);
      usage_flush_cnt = usage_flush_cnt.saturating_add(report.usage_flush_cnt);
      paging_split_cnt = paging_split_cnt.saturating_add(report.paging_split_cnt);
      skip_bucket_cnt = skip_bucket_cnt.saturating_add(report.skip_bucket_cnt);
      lock_resolve_cnt = lock_resolve_cnt.saturating_add(report.lock_resolve_cnt);
      region_retry_cnt = region_retry_cnt.saturating_add(report.region_retry_cnt);
      tso_us = tso_us.max(report.tso_us);
      tikv_slow_score = tikv_slow_score.max(report.tikv_slow_score);
      cdc_lag_ms = cdc_lag_ms.max(report.cdc_lag_ms);
      replication_lag_ms = replication_lag_ms.max(report.replication_lag_ms);
      uptime_s = uptime_s.max(report.uptime_s);
    }
    self.active_conn = active_conn;
    self.idle_conn = idle_conn;
    self.billing_request_cnt = billing_request_cnt;
    self.usage_flush_cnt = usage_flush_cnt;
    self.paging_split_cnt = paging_split_cnt;
    self.skip_bucket_cnt = skip_bucket_cnt;
    self.lock_resolve_cnt = lock_resolve_cnt;
    self.region_retry_cnt = region_retry_cnt;
    self.tso_us = tso_us;
    self.tikv_slow_score = tikv_slow_score;
    self.cdc_lag_ms = cdc_lag_ms;
    self.replication_lag_ms = replication_lag_ms;
    self.uptime_s = uptime_s;
    !reporting || ready
  }

  /// Renders the Prometheus text exposition.
  #[must_use]
  pub fn render(&self) -> String {
    // One pre-sized buffer, no per-family `format!` allocation.
    let mut out = String::with_capacity(1024);
    out.push_str("# HELP anydb_up Whether the daemon is serving.\n");
    out.push_str("# TYPE anydb_up gauge\nanydb_up 1\n");
    out.push_str("# TYPE anydb_node_info gauge\n");
    let _ = writeln!(out, "anydb_node_info{{node_id=\"{}\"}} 1", self.node_id);
    out.push_str("# TYPE anydb_core_cnt gauge\n");
    let _ = writeln!(
      out,
      "anydb_core_cnt{{role=\"infra\"}} {}",
      self.infra_core_cnt
    );
    let _ = writeln!(
      out,
      "anydb_core_cnt{{role=\"worker\"}} {}",
      self.worker_core_cnt
    );
    out.push_str("# TYPE anydb_conn gauge\n");
    let _ = writeln!(out, "anydb_conn{{state=\"idle\"}} {}", self.idle_conn);
    let _ = writeln!(out, "anydb_conn{{state=\"active\"}} {}", self.active_conn);
    out.push_str("# TYPE anydb_tso_rtt_us gauge\n");
    let _ = writeln!(out, "anydb_tso_rtt_us {}", self.tso_us);
    out.push_str("# TYPE anydb_tikv_slow_score gauge\n");
    let _ = writeln!(out, "anydb_tikv_slow_score {:.4}", self.tikv_slow_score);
    out.push_str("# TYPE anydb_cdc_lag_ms gauge\n");
    let _ = writeln!(out, "anydb_cdc_lag_ms {}", self.cdc_lag_ms);
    out.push_str("# TYPE anydb_billing_flush_total counter\n");
    let _ = writeln!(out, "anydb_billing_flush_total {}", self.usage_flush_cnt);
    out.push_str("# TYPE anydb_billing_request_total counter\n");
    let _ = writeln!(
      out,
      "anydb_billing_request_total {}",
      self.billing_request_cnt
    );
    out.push_str("# TYPE anydb_paging_split_total counter\n");
    let _ = writeln!(out, "anydb_paging_split_total {}", self.paging_split_cnt);
    out.push_str("# TYPE anydb_skip_bucket_total counter\n");
    let _ = writeln!(out, "anydb_skip_bucket_total {}", self.skip_bucket_cnt);
    out.push_str("# TYPE anydb_lock_resolve_total counter\n");
    let _ = writeln!(out, "anydb_lock_resolve_total {}", self.lock_resolve_cnt);
    out.push_str("# TYPE anydb_region_retry_total counter\n");
    let _ = writeln!(out, "anydb_region_retry_total {}", self.region_retry_cnt);
    out.push_str("# TYPE anydb_replication_lag_ms gauge\n");
    let _ = writeln!(out, "anydb_replication_lag_ms {}", self.replication_lag_ms);
    if let Some(ms) = self.default_tenant_timeout_ms {
      out.push_str("# TYPE anydb_default_tenant_timeout_ms gauge\n");
      let _ = writeln!(out, "anydb_default_tenant_timeout_ms {ms}");
    }
    out.push_str("# TYPE anydb_uptime_seconds gauge\n");
    let _ = writeln!(out, "anydb_uptime_seconds {}", self.uptime_s);
    out
  }
}

/// One rendered admin response.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdminResponse {
  /// HTTP status code.
  pub status: u16,
  /// `Content-Type` header value.
  pub content_type: &'static str,
  /// Response body.
  pub body: String,
}

impl AdminResponse {
  /// Encodes the response with `Content-Length` and `Connection: close`.
  #[must_use]
  pub fn encode(&self) -> Vec<u8> {
    let mut out = self.encode_head();
    out.extend_from_slice(self.body.as_bytes());
    out
  }

  /// Encodes the response head only, for a `HEAD` request.
  #[must_use]
  pub fn encode_head(&self) -> Vec<u8> {
    let mut out = Vec::with_capacity(128);
    let _ = write!(
      out,
      "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
      self.status,
      reason(self.status),
      self.content_type,
      self.body.len()
    );
    out
  }
}

/// Routes one request target.
#[must_use]
pub fn route(path: &str, snapshot: &MetricsSnapshot) -> AdminResponse {
  route_with_usage(path, snapshot, true, None)
}

/// Routes one request target using explicit multi-core readiness state for `/healthz`.
#[must_use]
pub fn route_with_health(path: &str, snapshot: &MetricsSnapshot, ready: bool) -> AdminResponse {
  route_with_usage(path, snapshot, ready, None)
}

/// Routes one request target with an attached usage rollup.
#[must_use]
pub fn route_with_usage(
  path: &str,
  snapshot: &MetricsSnapshot,
  ready: bool,
  usage: Option<&UsageRollup>,
) -> AdminResponse {
  let (target, query) = split_target(path);
  match target {
    "/metrics" => {
      let mut body = snapshot.render();
      if let Some(rollup) = usage {
        body.push_str(&rollup.render_prometheus());
      }
      AdminResponse {
        status: 200,
        content_type: "text/plain; version=0.0.4; charset=utf-8",
        body,
      }
    }
    "/v1/usage" => match UsageFilter::parse_query(query) {
      Ok(filter) => AdminResponse {
        status: 200,
        content_type: "application/json; charset=utf-8",
        body: usage.map_or_else(
          || String::from(EMPTY_USAGE_JSON),
          |rollup| rollup.render_json(&filter),
        ),
      },
      Err(err) => AdminResponse {
        status: 400,
        content_type: "application/json; charset=utf-8",
        body: json_error(&err.to_string()),
      },
    },
    "/healthz" if ready => AdminResponse {
      status: 200,
      content_type: "text/plain; charset=utf-8",
      body: String::from("ok\n"),
    },
    "/healthz" => AdminResponse {
      status: 503,
      content_type: "text/plain; charset=utf-8",
      body: String::from("draining\n"),
    },
    "/livez" => AdminResponse {
      status: 200,
      content_type: "text/plain; charset=utf-8",
      body: String::from("ok\n"),
    },
    _ => AdminResponse {
      status: 404,
      content_type: "text/plain; charset=utf-8",
      body: String::from("not found\n"),
    },
  }
}

/// Builds a JSON error object with a correctly escaped message.
fn json_error(message: &str) -> String {
  let mut out = String::with_capacity(message.len() + 16);
  out.push_str("{\"error\":\"");
  for ch in message.chars() {
    match ch {
      '"' => out.push_str("\\\""),
      '\\' => out.push_str("\\\\"),
      '\n' => out.push_str("\\n"),
      '\r' => out.push_str("\\r"),
      '\t' => out.push_str("\\t"),
      ch if (ch as u32) < 0x20 => {
        let _ = write!(out, "\\u{:04x}", ch as u32);
      }
      ch => out.push(ch),
    }
  }
  out.push_str("\"}");
  out
}

fn split_target(target: &str) -> (&str, &str) {
  match target.split_once('?') {
    Some((path, query)) => (path, query),
    None => (target, ""),
  }
}

/// Canonical reason phrase of one status code.
const fn reason(status: u16) -> &'static str {
  match status {
    200 => "OK",
    400 => "Bad Request",
    404 => "Not Found",
    405 => "Method Not Allowed",
    431 => "Request Header Fields Too Large",
    503 => "Service Unavailable",
    _ => "Error",
  }
}
