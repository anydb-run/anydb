//! Admin HTTP endpoint: Prometheus metrics, liveness and readiness.

use core::{cell::RefCell, fmt::Write as _};
use std::rc::Rc;

use anydb_net::Shutdown;
use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
use hio_conn::CoreStat as ServerStat;
use hio_exec::{Either, select};

use crate::{
  RuntimeMetric,
  server::stat::{KvCoreUsageReport, ObjPoolStatsReport},
};

pub mod cert;
pub mod http;
pub mod mail_dkim;
pub mod worker_secret;

pub use cert::{TlsCertUpsertCmd, TlsCertUpsertErr, TlsCertUpsertReq, TlsCertUpsertResp};
#[cfg(all(feature = "mail_send", feature = "role-sql"))]
pub use mail_dkim::mail_dkim_ensure_bridge;
pub use mail_dkim::{
  MailDkimEnsureCmd, MailDkimEnsureErr, MailDkimEnsureResp, MailDkimEnsureRx, MailDkimEnsureTx,
  MailDkimSlotResp, mail_dkim_ensure_channel,
};
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
pub use worker_secret::serve_worker_secrets;
pub use worker_secret::{
  SecretText, WorkerSecretCmd, WorkerSecretDeleteReq, WorkerSecretDeleteResp,
  WorkerSecretEntryResp, WorkerSecretErr, WorkerSecretListResp, WorkerSecretRx, WorkerSecretTx,
  WorkerSecretUpsertReq, WorkerSecretUpsertResp, worker_secret_channel,
};

/// Periodic metrics and readiness sample published by one SQL worker core.
#[derive(Debug, Clone, Default, PartialEq)]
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
  /// Full-tenant trigger outbox discovery passes executed on this core.
  pub outbox_full_discovery_cnt: u64,
  /// Worker uptime in seconds.
  pub uptime_s: u64,
  /// Cumulative point-lookup stage histogram observed on this core.
  pub point_stage: Option<Box<PointStageSnapshot>>,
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
      outbox_full_discovery_cnt: 0,
      uptime_s: metrics.uptime_s(),
      point_stage: None,
    }
  }

  /// Attaches the per-core trigger outbox full-discovery counter to this report.
  #[must_use]
  pub const fn with_outbox_full_discovery_cnt(mut self, cnt: u64) -> Self {
    self.outbox_full_discovery_cnt = cnt;
    self
  }
}

/// Aggregated KV commit-boundary storage usage exported by `/metrics`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct KvCommitUsageSnapshot {
  /// Net logical table data bytes (`b't'`).
  pub data_bytes: i64,
  /// Net logical catalog metadata bytes (`b'm'`).
  pub catalog_meta_bytes: i64,
  /// Net logical object metadata bytes (`b'o'`).
  pub obj_meta_bytes: i64,
  /// Net live row delta across classified namespaces.
  pub write_rows: i64,
  /// Unique non-zero KV commits applied to the meter.
  pub commit_cnt: u64,
}

/// Aggregated object-pool dual-view storage telemetry exported by `/metrics` (`S11`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ObjPoolUsageSnapshot {
  /// Number of live ordinary EC objects tracked across the catalog.
  pub live_obj_cnt: u64,
  /// Logical uncompressed user object bytes across live ordinary EC objects.
  pub logical_bytes: u64,
  /// Post-compression stored payload bytes before EC striping.
  pub stored_bytes: u64,
  /// Physical shard bytes encoded across all data and parity drives.
  pub physical_shard_bytes: u64,
  /// Cumulative physical pack volume bytes across tracked packs.
  pub pack_total_bytes: u64,
  /// Live needle bytes inside tracked pack volumes.
  pub pack_live_bytes: u64,
  /// Total logical bytes referenced across dedup-tracked blobs.
  pub dedup_logical_bytes: u64,
  /// Unique deduplicated blob bytes stored once.
  pub dedup_unique_bytes: u64,
}

/// Number of tracked point-lookup stages.
const POINT_STAGE_CNT: usize = 5;
/// Number of tracked point-lookup shapes (`=` and batch `IN`).
const POINT_KIND_CNT: usize = 2;
/// Number of logarithmic microsecond buckets per stage and shape.
const POINT_STAGE_BUCKET_CNT: usize = 193;
/// Stable Prometheus label values for the two point-lookup shapes.
pub const POINT_STAGE_KIND_LI: [&str; POINT_KIND_CNT] = ["eq", "in"];
/// Stable Prometheus label values for the five point-lookup stages.
pub const POINT_STAGE_LI: [&str; POINT_STAGE_CNT] = [
  "wire_read",
  "plan_probe",
  "kv_route_rpc",
  "row_encode",
  "wire_flush",
];
const POINT_STAGE_SUB_BUCKET_CNT: usize = 8;

/// Cumulative logarithmic microsecond histogram of point-lookup stages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PointStageSnapshot {
  /// Bucket counts indexed by `[kind][stage][bucket]`.
  pub bucket_li: [[[u64; POINT_STAGE_BUCKET_CNT]; POINT_STAGE_CNT]; POINT_KIND_CNT],
}

fn point_stage_bucket_upper_us(index: usize) -> u64 {
  if index == 0 {
    return 0;
  }
  let idx = index.min(POINT_STAGE_BUCKET_CNT - 1).saturating_sub(1);
  let exp = idx / POINT_STAGE_SUB_BUCKET_CNT;
  let sub = idx % POINT_STAGE_SUB_BUCKET_CNT;
  let sub_cnt = POINT_STAGE_SUB_BUCKET_CNT as u64;
  let numerator = (sub_cnt + sub as u64 + 1) << exp;
  numerator.saturating_add(sub_cnt - 1) / sub_cnt
}

impl PointStageSnapshot {
  /// Total samples accumulated for one shape and stage.
  #[must_use]
  pub fn sample_cnt(&self, kind_idx: usize, stage_idx: usize) -> u64 {
    let Some(counts) = self
      .bucket_li
      .get(kind_idx)
      .and_then(|kind_row| kind_row.get(stage_idx))
    else {
      return 0;
    };
    counts
      .iter()
      .fold(0_u64, |acc, &cnt| acc.saturating_add(cnt))
  }

  /// Approximate percentile in microseconds for one shape and stage.
  #[must_use]
  pub fn quantile_us(&self, kind_idx: usize, stage_idx: usize, percentile: u8) -> u64 {
    let Some(counts) = self
      .bucket_li
      .get(kind_idx)
      .and_then(|kind_row| kind_row.get(stage_idx))
    else {
      return 0;
    };
    let total = counts
      .iter()
      .fold(0_u64, |acc, &cnt| acc.saturating_add(cnt));
    if total == 0 || percentile == 0 {
      return 0;
    }
    let target = total
      .saturating_mul(u64::from(percentile.min(100)))
      .saturating_add(99)
      / 100;
    let mut accum = 0_u64;
    for (bucket, &cnt) in counts.iter().enumerate() {
      accum = accum.saturating_add(cnt);
      if accum >= target {
        return point_stage_bucket_upper_us(bucket);
      }
    }
    point_stage_bucket_upper_us(POINT_STAGE_BUCKET_CNT - 1)
  }

  /// Returns the count-wise delta above `base` using saturating subtraction.
  #[must_use]
  pub fn sub_saturating(&self, base: Option<&Self>) -> Self {
    let mut out = self.clone();
    if let Some(base) = base {
      for (dst_kind, base_kind) in out.bucket_li.iter_mut().zip(&base.bucket_li) {
        for (dst_stage, base_stage) in dst_kind.iter_mut().zip(base_kind) {
          for (dst_bucket, &base_bucket) in dst_stage.iter_mut().zip(base_stage) {
            *dst_bucket = dst_bucket.saturating_sub(base_bucket);
          }
        }
      }
    }
    out
  }

  /// Folds `rhs` into this snapshot with saturating addition.
  pub fn add_saturating(&mut self, rhs: &Self) {
    for (dst_kind, src_kind) in self.bucket_li.iter_mut().zip(&rhs.bucket_li) {
      for (dst_stage, src_stage) in dst_kind.iter_mut().zip(src_kind) {
        for (dst_bucket, &src_bucket) in dst_stage.iter_mut().zip(src_stage) {
          *dst_bucket = dst_bucket.saturating_add(src_bucket);
        }
      }
    }
  }
}

impl Default for PointStageSnapshot {
  fn default() -> Self {
    Self {
      bucket_li: [[[0; POINT_STAGE_BUCKET_CNT]; POINT_STAGE_CNT]; POINT_KIND_CNT],
    }
  }
}

impl KvCommitUsageSnapshot {
  /// Accumulates `rhs` using saturating arithmetic.
  pub fn add_assign(&mut self, rhs: Self) {
    self.data_bytes = self.data_bytes.saturating_add(rhs.data_bytes);
    self.catalog_meta_bytes = self
      .catalog_meta_bytes
      .saturating_add(rhs.catalog_meta_bytes);
    self.obj_meta_bytes = self.obj_meta_bytes.saturating_add(rhs.obj_meta_bytes);
    self.write_rows = self.write_rows.saturating_add(rhs.write_rows);
    self.commit_cnt = self.commit_cnt.saturating_add(rhs.commit_cnt);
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
  /// Usage slices flushed to the Infra core.
  pub usage_flush_cnt: u64,
  /// Billed requests observed by the Infra core.
  pub billing_request_cnt: u64,
  /// Full-tenant trigger outbox discovery passes across reporting worker cores.
  pub worker_outbox_full_discovery_total: u64,
  /// Creation-time org timeout template, if configured.
  pub default_org_timeout_ms: Option<u64>,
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
    let slot_li: Vec<Option<CoreStatReport>> = report_li.iter().cloned().map(Some).collect();
    self.apply_report_slot_li(&slot_li);
  }

  /// Aggregates the latest per-core report slots and returns whether every
  /// reporting core is still ready.
  pub fn apply_report_slot_li(&mut self, slot_li: &[Option<CoreStatReport>]) -> bool {
    let mut active_conn = 0_u64;
    let mut idle_conn = 0_u64;
    let mut billing_request_cnt = 0_u64;
    let mut usage_flush_cnt = 0_u64;
    let mut worker_outbox_full_discovery_total = 0_u64;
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
      worker_outbox_full_discovery_total =
        worker_outbox_full_discovery_total.saturating_add(report.outbox_full_discovery_cnt);
      uptime_s = uptime_s.max(report.uptime_s);
    }
    self.active_conn = active_conn;
    self.idle_conn = idle_conn;
    self.billing_request_cnt = billing_request_cnt;
    self.usage_flush_cnt = usage_flush_cnt;
    self.worker_outbox_full_discovery_total = worker_outbox_full_discovery_total;
    self.uptime_s = uptime_s;
    !reporting || ready
  }

  /// Renders the Prometheus text exposition.
  #[must_use]
  pub fn render(&self) -> String {
    self.render_with_usage(None, None)
  }

  /// Renders the Prometheus text exposition with optional KV commit and object-pool usage.
  #[must_use]
  pub fn render_with_usage(
    &self,
    kv_usage: Option<KvCommitUsageSnapshot>,
    obj_pool_usage: Option<ObjPoolUsageSnapshot>,
  ) -> String {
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
    out.push_str("# TYPE anydb_billing_flush_total counter\n");
    let _ = writeln!(out, "anydb_billing_flush_total {}", self.usage_flush_cnt);
    out.push_str("# TYPE anydb_billing_request_total counter\n");
    let _ = writeln!(
      out,
      "anydb_billing_request_total {}",
      self.billing_request_cnt
    );
    out.push_str("# TYPE anydb_worker_outbox_full_discovery_total counter\n");
    let _ = writeln!(
      out,
      "anydb_worker_outbox_full_discovery_total {}",
      self.worker_outbox_full_discovery_total
    );
    if let Some(ms) = self.default_org_timeout_ms {
      out.push_str("# TYPE anydb_default_org_timeout_ms gauge\n");
      let _ = writeln!(out, "anydb_default_org_timeout_ms {ms}");
    }
    out.push_str("# TYPE anydb_uptime_seconds gauge\n");
    let _ = writeln!(out, "anydb_uptime_seconds {}", self.uptime_s);
    if let Some(usage) = kv_usage {
      out.push_str("# TYPE anydb_kv_commit_total counter\n");
      let _ = writeln!(out, "anydb_kv_commit_total {}", usage.commit_cnt);
      out.push_str("# TYPE anydb_kv_namespace_data_bytes gauge\n");
      let _ = writeln!(out, "anydb_kv_namespace_data_bytes {}", usage.data_bytes);
      out.push_str("# TYPE anydb_kv_namespace_catalog_meta_bytes gauge\n");
      let _ = writeln!(
        out,
        "anydb_kv_namespace_catalog_meta_bytes {}",
        usage.catalog_meta_bytes
      );
      out.push_str("# TYPE anydb_kv_namespace_obj_meta_bytes gauge\n");
      let _ = writeln!(
        out,
        "anydb_kv_namespace_obj_meta_bytes {}",
        usage.obj_meta_bytes
      );
      out.push_str("# TYPE anydb_kv_namespace_write_rows gauge\n");
      let _ = writeln!(out, "anydb_kv_namespace_write_rows {}", usage.write_rows);
    }
    if let Some(pool) = obj_pool_usage {
      out.push_str("# TYPE anydb_obj_pool_live_obj_cnt gauge\n");
      let _ = writeln!(out, "anydb_obj_pool_live_obj_cnt {}", pool.live_obj_cnt);
      out.push_str("# TYPE anydb_obj_pool_logical_bytes gauge\n");
      let _ = writeln!(out, "anydb_obj_pool_logical_bytes {}", pool.logical_bytes);
      out.push_str("# TYPE anydb_obj_pool_stored_bytes gauge\n");
      let _ = writeln!(out, "anydb_obj_pool_stored_bytes {}", pool.stored_bytes);
      out.push_str("# TYPE anydb_obj_pool_physical_shard_bytes gauge\n");
      let _ = writeln!(
        out,
        "anydb_obj_pool_physical_shard_bytes {}",
        pool.physical_shard_bytes
      );
      out.push_str("# TYPE anydb_obj_pool_pack_total_bytes gauge\n");
      let _ = writeln!(
        out,
        "anydb_obj_pool_pack_total_bytes {}",
        pool.pack_total_bytes
      );
      out.push_str("# TYPE anydb_obj_pool_pack_live_bytes gauge\n");
      let _ = writeln!(
        out,
        "anydb_obj_pool_pack_live_bytes {}",
        pool.pack_live_bytes
      );
      out.push_str("# TYPE anydb_obj_pool_dedup_logical_bytes gauge\n");
      let _ = writeln!(
        out,
        "anydb_obj_pool_dedup_logical_bytes {}",
        pool.dedup_logical_bytes
      );
      out.push_str("# TYPE anydb_obj_pool_dedup_unique_bytes gauge\n");
      let _ = writeln!(
        out,
        "anydb_obj_pool_dedup_unique_bytes {}",
        pool.dedup_unique_bytes
      );
    }
    out
  }
}

/// Appends the five point-lookup stage percentile families to a Prometheus body.
pub fn append_point_stage_metrics(out: &mut String, snapshot: &PointStageSnapshot) {
  out.push_str("# TYPE anydb_point_stage_p50_microseconds gauge\n");
  out.push_str("# TYPE anydb_point_stage_p95_microseconds gauge\n");
  out.push_str("# TYPE anydb_point_stage_p99_microseconds gauge\n");
  out.push_str("# TYPE anydb_point_stage_sample_total counter\n");
  for kind_idx in 0..POINT_KIND_CNT {
    let Some(kind) = POINT_STAGE_KIND_LI.get(kind_idx) else {
      continue;
    };
    for stage_idx in 0..POINT_STAGE_CNT {
      let Some(stage) = POINT_STAGE_LI.get(stage_idx) else {
        continue;
      };
      let p50 = snapshot.quantile_us(kind_idx, stage_idx, 50);
      let p95 = snapshot.quantile_us(kind_idx, stage_idx, 95);
      let p99 = snapshot.quantile_us(kind_idx, stage_idx, 99);
      let samples = snapshot.sample_cnt(kind_idx, stage_idx);
      let _ = writeln!(
        out,
        "anydb_point_stage_p50_microseconds{{kind=\"{kind}\",stage=\"{stage}\"}} {p50}"
      );
      let _ = writeln!(
        out,
        "anydb_point_stage_p95_microseconds{{kind=\"{kind}\",stage=\"{stage}\"}} {p95}"
      );
      let _ = writeln!(
        out,
        "anydb_point_stage_p99_microseconds{{kind=\"{kind}\",stage=\"{stage}\"}} {p99}"
      );
      let _ = writeln!(
        out,
        "anydb_point_stage_sample_total{{kind=\"{kind}\",stage=\"{stage}\"}} {samples}"
      );
    }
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

/// Routes one request target.
#[must_use]
pub fn route(path: &str, snapshot: &MetricsSnapshot) -> AdminResponse {
  route_with_health(path, snapshot, true)
}

/// Routes one request target using explicit multi-core readiness state for `/healthz`.
#[must_use]
pub fn route_with_health(path: &str, snapshot: &MetricsSnapshot, ready: bool) -> AdminResponse {
  route_with_health_state(path, snapshot, ready, true)
}

/// Routes one request target using readiness and cluster-initialization state for `/healthz`.
#[must_use]
pub fn route_with_health_state(
  path: &str,
  snapshot: &MetricsSnapshot,
  ready: bool,
  initialized: bool,
) -> AdminResponse {
  route_with_metrics_state(path, snapshot, ready, initialized, None)
}

/// Routes one request target using readiness, initialization and KV usage state.
#[must_use]
pub fn route_with_metrics_state(
  path: &str,
  snapshot: &MetricsSnapshot,
  ready: bool,
  initialized: bool,
  kv_usage: Option<KvCommitUsageSnapshot>,
) -> AdminResponse {
  route_with_full_metrics_state(path, snapshot, ready, initialized, kv_usage, None)
}

/// Routes one request target using readiness, initialization, KV usage and object-pool usage.
#[must_use]
pub fn route_with_full_metrics_state(
  path: &str,
  snapshot: &MetricsSnapshot,
  ready: bool,
  initialized: bool,
  kv_usage: Option<KvCommitUsageSnapshot>,
  obj_pool_usage: Option<ObjPoolUsageSnapshot>,
) -> AdminResponse {
  let (target, _query) = split_target(path);
  match target {
    "/metrics" => AdminResponse {
      status: 200,
      content_type: "text/plain; version=0.0.4; charset=utf-8",
      body: snapshot.render_with_usage(kv_usage, obj_pool_usage),
    },
    "/healthz" if !initialized => AdminResponse {
      status: 503,
      content_type: "text/plain; charset=utf-8",
      body: String::from("uninitialized\n"),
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

/// Reply of one deferred worker deploy request.
pub enum DeployReply {
  /// Deploy succeeded with the immutable manifest ETag.
  Ok(String),
  /// Deploy failed with a compact diagnostic message.
  Err(String),
}

/// Cross-core deploy request handed from the admin listener to a worker core.
pub struct DeployReq {
  /// Raw JSON deploy request body.
  pub body: Vec<u8>,
  /// Unix timestamp used to compute cron next-fire times.
  pub now_sec: i64,
  /// Reply channel answered by the worker core.
  pub reply: MAsyncTx<mpmc::Ring<DeployReply>>,
}

/// Deploy request sender held by the admin state.
pub type DeployTx = MAsyncTx<mpmc::Ring<DeployReq>>;
/// Deploy request receiver serviced by one worker runtime.
pub type DeployRx = MAsyncRx<mpmc::Ring<DeployReq>>;

/// Builds the bounded admin-to-worker deploy request channel.
pub fn deploy_channel() -> (DeployTx, DeployRx) {
  mpmc::bounded_async(8)
}

/// Drains the cross-core stat bus into the latest-report slots.
pub(super) async fn consume_report_li(
  rx: MAsyncRx<mpmc::Ring<CoreStatReport>>,
  report_li: Rc<RefCell<Vec<Option<CoreStatReport>>>>,
  snapshot: Rc<RefCell<MetricsSnapshot>>,
  stop: Shutdown,
) {
  loop {
    match select(rx.recv(), stop.wait()).await {
      Either::Left(Ok(report)) => {
        if report.core_idx > snapshot.borrow().worker_core_cnt {
          snapshot.borrow_mut().worker_core_cnt = report.core_idx;
        }
        let index = report.core_idx.saturating_sub(1);
        let mut slot_li = report_li.borrow_mut();
        if index >= slot_li.len() {
          slot_li.resize(index + 1, None);
        }
        slot_li[index] = Some(report);
      }
      Either::Left(Err(_)) | Either::Right(()) => break,
    }
  }
}

/// Drains object-pool telemetry reports into the latest node slot.
pub(super) async fn consume_obj_pool_usage_li(
  rx: MAsyncRx<mpmc::Ring<ObjPoolStatsReport>>,
  obj_pool_usage: Rc<RefCell<Option<ObjPoolUsageSnapshot>>>,
  snapshot: Rc<RefCell<MetricsSnapshot>>,
  stop: Shutdown,
) {
  loop {
    match select(rx.recv(), stop.wait()).await {
      Either::Left(Ok(report)) => {
        let node_id = snapshot.borrow().node_id;
        if report.node_id == node_id || report.node_id == 0 {
          *obj_pool_usage.borrow_mut() = Some(report.stats);
        }
      }
      Either::Left(Err(_)) | Either::Right(()) => break,
    }
  }
}

/// Drains cross-core KV commit usage reports into the latest per-core slots.
pub(super) async fn consume_kv_usage_li(
  rx: MAsyncRx<mpmc::Ring<KvCoreUsageReport>>,
  kv_usage_li: Rc<RefCell<Vec<Option<KvCommitUsageSnapshot>>>>,
  snapshot: Rc<RefCell<MetricsSnapshot>>,
  stop: Shutdown,
) {
  loop {
    match select(rx.recv(), stop.wait()).await {
      Either::Left(Ok(report)) => {
        if report.node_id != snapshot.borrow().node_id {
          continue;
        }
        let index = report.core_idx;
        let mut slot_li = kv_usage_li.borrow_mut();
        if index >= slot_li.len() {
          slot_li.resize(index + 1, None);
        }
        slot_li[index] = Some(report.usage);
      }
      Either::Left(Err(_)) | Either::Right(()) => break,
    }
  }
}
