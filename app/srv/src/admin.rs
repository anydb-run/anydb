//! Admin HTTP endpoint: Prometheus metrics, liveness and readiness.

use core::{cell::RefCell, fmt::Write as _, net::SocketAddr, str::from_utf8, time::Duration};
use std::{collections::BTreeMap, rc::Rc};

use anydb::RuntimeMetrics;
use anydb_net::{ListenerCfg, NetConn, NetListener};
use anydb_pg_net::Shutdown;
use anydb_pg_server::ServerStat;
use anydb_usage::{UsageFilter, UsageRollup};
use hio::{
  Either,
  buf::{AsyncReadRent, AsyncWriteRent, WriteRentExt},
  chan::{MAsyncRx, mpmc},
  net::current_net_core,
  select, spawn_local,
  sync::Semaphore,
  time::timeout,
};
use hio_req::{find_colon, find_lf};

use crate::{
  error::{Error, Result},
  net_tune::{DEFER_ACCEPT_SEC, TCP_USER_TIMEOUT, keep_alive},
};

/// Largest request head the admin endpoint accepts.
const MAX_HEAD: usize = 8 * 1024;
/// Bytes requested per read.
const READ_CHUNK: usize = 2 * 1024;
/// Maximum concurrent admin connections; further peers wait in the backlog.
const MAX_ADMIN_CONN: usize = 64;
/// Empty usage report returned when no rollup is attached.
const EMPTY_USAGE_JSON: &str = "{\"hourly\":[],\"daily\":[]}";
/// Deadline for one request head, so a slowloris cannot hold a task forever.
const READ_HEAD_TIMEOUT: Duration = Duration::from_secs(10);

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
    metrics: &RuntimeMetrics,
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
  pub fn apply_runtime(&mut self, metrics: &RuntimeMetrics) {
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
  ///
  /// The statement-level counters of [`RuntimeMetrics`] count executions, while
  /// these are the number of sessions that currently exist on the core.
  pub fn apply_stat(&mut self, stat_li: &[ServerStat]) {
    if stat_li.is_empty() {
      return;
    }
    self.active_conn = stat_li.iter().map(ServerStat::active).sum();
    self.idle_conn = stat_li.iter().map(ServerStat::idle).sum();
  }

  /// Aggregates counters and gauges reported by all active SQL worker cores.
  pub fn apply_core_report_li(&mut self, report_li: &[CoreStatReport]) {
    if report_li.is_empty() {
      return;
    }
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
    for report in report_li {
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
    // One pre-sized byte buffer; the head is formatted into a small stack
    // string so the body is copied exactly once.
    let mut out = Vec::with_capacity(self.body.len() + 128);
    let mut head = String::with_capacity(128);
    let _ = write!(
      head,
      "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
      self.status,
      reason(self.status),
      self.content_type,
      self.body.len()
    );
    out.extend_from_slice(head.as_bytes());
    out.extend_from_slice(self.body.as_bytes());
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
        body: format!("{{\"error\":\"{err}\"}}"),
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

fn split_target(target: &str) -> (&str, &str) {
  match target.split_once('?') {
    Some((path, query)) => (path, query),
    None => (target, ""),
  }
}

/// Serves the admin endpoint until shutdown without cross-core stat reports.
///
/// # Errors
///
/// Returns a bind, accept, read or write failure.
pub async fn serve(
  addr: SocketAddr,
  snapshot: Rc<RefCell<MetricsSnapshot>>,
  metrics: Rc<RuntimeMetrics>,
  stat_li: Rc<RefCell<Vec<ServerStat>>>,
  stop: Shutdown,
) -> Result<()> {
  serve_with_report_and_usage(
    addr,
    AdminState::new(snapshot, metrics, stat_li, None, None),
    stop,
  )
  .await
}

/// Serves the admin endpoint with an attached usage rollup until shutdown.
///
/// # Errors
///
/// Returns a bind, accept, read or write failure.
pub async fn serve_with_usage(
  addr: SocketAddr,
  snapshot: Rc<RefCell<MetricsSnapshot>>,
  metrics: Rc<RuntimeMetrics>,
  stat_li: Rc<RefCell<Vec<ServerStat>>>,
  usage: Rc<RefCell<UsageRollup>>,
  stop: Shutdown,
) -> Result<()> {
  serve_with_report_and_usage(
    addr,
    AdminState::new(snapshot, metrics, stat_li, None, Some(usage)),
    stop,
  )
  .await
}

/// Serves the admin endpoint until shutdown, optionally folding [`CoreStatReport`] samples.
///
/// # Errors
///
/// Returns a bind, accept, read or write failure.
pub async fn serve_with_report(
  addr: SocketAddr,
  snapshot: Rc<RefCell<MetricsSnapshot>>,
  metrics: Rc<RuntimeMetrics>,
  stat_li: Rc<RefCell<Vec<ServerStat>>>,
  report_rx: Option<MAsyncRx<mpmc::Ring<CoreStatReport>>>,
  stop: Shutdown,
) -> Result<()> {
  serve_with_report_and_usage(
    addr,
    AdminState::new(snapshot, metrics, stat_li, report_rx, None),
    stop,
  )
  .await
}

/// Shared state of one admin listener task set.
pub struct AdminState {
  snapshot: Rc<RefCell<MetricsSnapshot>>,
  metrics: Rc<RuntimeMetrics>,
  stat_li: Rc<RefCell<Vec<ServerStat>>>,
  report_rx: Option<MAsyncRx<mpmc::Ring<CoreStatReport>>>,
  report_map: Rc<RefCell<BTreeMap<usize, CoreStatReport>>>,
  usage: Option<Rc<RefCell<UsageRollup>>>,
}

impl AdminState {
  /// Builds admin state from per-core handles.
  #[must_use]
  pub fn new(
    snapshot: Rc<RefCell<MetricsSnapshot>>,
    metrics: Rc<RuntimeMetrics>,
    stat_li: Rc<RefCell<Vec<ServerStat>>>,
    report_rx: Option<MAsyncRx<mpmc::Ring<CoreStatReport>>>,
    usage: Option<Rc<RefCell<UsageRollup>>>,
  ) -> Self {
    Self {
      snapshot,
      metrics,
      stat_li,
      report_rx,
      report_map: Rc::new(RefCell::new(BTreeMap::new())),
      usage,
    }
  }

  fn clone_handle(&self) -> Self {
    Self {
      snapshot: Rc::clone(&self.snapshot),
      metrics: Rc::clone(&self.metrics),
      stat_li: Rc::clone(&self.stat_li),
      report_rx: self.report_rx.clone(),
      report_map: Rc::clone(&self.report_map),
      usage: self.usage.clone(),
    }
  }
}

/// Serves the admin endpoint with stat reports and an optional usage rollup.
///
/// # Errors
///
/// Returns a bind, accept, read or write failure.
pub async fn serve_with_report_and_usage(
  addr: SocketAddr,
  state: AdminState,
  stop: Shutdown,
) -> Result<()> {
  let core = current_net_core();
  let cfg = ListenerCfg {
    nodelay: true,
    tcp_defer_accept: Some(DEFER_ACCEPT_SEC),
    keep_alive: Some(keep_alive()),
    tcp_user_timeout: Some(TCP_USER_TIMEOUT),
  };
  let listener = NetListener::bind_tcp(core, addr, cfg)
    .map_err(|err| Error::Server(format!("admin bind failed: {err}")))?;
  // A slow or stalled peer may only occupy its own task, never the accept
  // loop, so `/metrics`, `/healthz`, `/livez` and `/v1/usage` stay answerable.
  let active = Rc::new(Semaphore::new(MAX_ADMIN_CONN));
  let zero = Rc::new(Semaphore::new(0));
  loop {
    let accepted = select(listener.accept_plain(), stop.wait()).await;
    let conn = match accepted {
      Either::Right(()) => break,
      Either::Left(Ok(conn)) => conn,
      Either::Left(Err(err)) => {
        return Err(Error::Server(format!("admin accept failed: {err}")));
      }
    };
    let permit = match active.try_acquire_pair_owned(&zero, 1, 0) {
      Ok((permit, _zero)) => permit,
      Err(_) => {
        // Shed the excess connection; the kernel backlog remains bounded too.
        drop(conn);
        continue;
      }
    };
    let state = state.clone_handle();
    spawn_local(async move {
      let _permit = permit;
      if let Err(err) = handle(conn, &state).await {
        log::debug!("anydbd: admin request failed: {err}");
      }
    });
  }
  Ok(())
}

/// Handles one request/response exchange.
async fn handle(mut conn: NetConn, state: &AdminState) -> Result<()> {
  let head = match timeout(READ_HEAD_TIMEOUT, read_head(&mut conn)).await {
    Ok(head) => head?,
    Err(_) => {
      return Err(Error::Server(String::from(
        "admin request head exceeded the read deadline",
      )));
    }
  };
  let mut current = state.snapshot.borrow().clone();
  let mut ready = true;
  if let Some(rx) = state.report_rx.as_ref() {
    let mut map = state.report_map.borrow_mut();
    while let Ok(report) = rx.try_recv() {
      map.insert(report.core_idx, report);
    }
    if !map.is_empty() {
      let report_li: Vec<CoreStatReport> = map.values().copied().collect();
      current.apply_core_report_li(&report_li);
      ready = report_li.iter().any(|report| report.ready);
    } else {
      current.apply_runtime(&state.metrics);
      current.apply_stat(&state.stat_li.borrow());
    }
  } else {
    current.apply_runtime(&state.metrics);
    current.apply_stat(&state.stat_li.borrow());
  }
  let response = {
    let usage_guard = state.usage.as_ref().map(|rollup| rollup.borrow());
    route_with_usage(request_path(&head), &current, ready, usage_guard.as_deref())
  };
  let (res, _buf) = conn.io.write_all(response.encode()).await;
  res.map_err(|err| Error::Server(format!("admin write failed: {err}")))?;
  conn
    .io
    .shutdown()
    .await
    .map_err(|err| Error::Server(format!("admin shutdown failed: {err}")))?;
  Ok(())
}

/// Reads the request head, bounded by [`MAX_HEAD`], using the listener buffer pool.
async fn read_head(conn: &mut NetConn) -> Result<Vec<u8>> {
  let mut acc = Vec::with_capacity(READ_CHUNK);
  let mut scanned = 0_usize;
  loop {
    let buf = conn.pool.alloc_for(READ_CHUNK).ok_or_else(|| {
      Error::Server(String::from(
        "admin buffer pool has no block for the request head",
      ))
    })?;
    let (res, chunk) = conn.io.read(buf).await;
    let cnt = res.map_err(|err| Error::Server(format!("admin read failed: {err}")))?;
    if cnt == 0 {
      break;
    }
    acc.extend_from_slice(&chunk.as_slice()[..cnt]);
    if head_end(&acc, &mut scanned).is_some() || acc.len() >= MAX_HEAD {
      break;
    }
  }
  Ok(acc)
}

/// Finds the end of the HTTP head using the shared `find_lf` scanner.
fn head_end(raw: &[u8], scanned: &mut usize) -> Option<usize> {
  let mut line_start = *scanned;
  while let Some(offset) = find_lf(&raw[line_start..]) {
    let lf = line_start + offset;
    if lf == line_start || (lf == line_start + 1 && raw[line_start] == b'\r') {
      *scanned = lf + 1;
      return Some(lf + 1);
    }
    line_start = lf + 1;
  }
  *scanned = line_start;
  None
}

/// Extracts the request target path from a request head.
fn request_path(head: &[u8]) -> &str {
  let line_end = find_lf(head).unwrap_or(head.len());
  let text = from_utf8(&head[..line_end]).unwrap_or("");
  let mut part_iter = text.split_ascii_whitespace();
  let _method = part_iter.next();
  let target = part_iter.next().unwrap_or("");
  absolute_path(target)
}

/// Strips an absolute-form scheme and authority, keeping the origin-form path.
fn absolute_path(target: &str) -> &str {
  if let Some(colon) = find_colon(target.as_bytes()) {
    let rest = &target[colon + 1..];
    let rest = rest.strip_prefix("//").unwrap_or(rest);
    return match rest.find('/') {
      Some(slash) => &rest[slash..],
      None => "/",
    };
  }
  target
}

/// Canonical reason phrase of one status code.
const fn reason(status: u16) -> &'static str {
  match status {
    200 => "OK",
    404 => "Not Found",
    503 => "Service Unavailable",
    _ => "Error",
  }
}
