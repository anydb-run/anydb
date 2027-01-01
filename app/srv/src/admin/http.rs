//! Admin HTTP endpoint served by the shared `hio::srv` server.
//!
//! The endpoint keeps its three routes (`/metrics`, `/healthz`, `/livez`)
//! and their exact bodies. Framing, head bounds, slow-client
//! deadlines, keep-alive and the drain are delegated to `hio::srv`, so this
//! module only routes: one shared [`AdminState`] renders the metrics snapshot,
//! folds the latest per-core stat reports.

use core::{
  cell::{Cell, RefCell},
  net::SocketAddr,
  result::Result as CoreResult,
  time::Duration,
};
use std::{
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_net::Shutdown;
use anydb_spi_tenant::TenantPlaneSpi;
use hio_chan::{MAsyncRx, mpmc};
use hio_conn::CoreStat as ServerStat;
use hio_exec::{JoinHandle, cold_pin, spawn_local, timeout};
use hio_http_base::vocab::StatusCode;
use hio_srv::{Ctx, Layer, Response, Router, Server, Service, SrvCfg, mw::BodyLimit};
use serde::Serialize;

use super::{
  AdminResponse, CoreStatReport, KvCommitUsageSnapshot, MetricsSnapshot, ObjPoolUsageSnapshot,
  PointStageSnapshot, consume_kv_usage_li, consume_obj_pool_usage_li, consume_report_li,
  worker_secret::{WorkerSecretTx, worker_secret_delete, worker_secret_get, worker_secret_post},
};
pub use super::{DeployReply, DeployReq, DeployRx, DeployTx, deploy_channel};
use crate::{
  RuntimeMetric,
  error::{Error, Result},
  server::{
    node_witness::WitnessCtrlTx,
    stat::{
      KvCoreUsageReport, ObjPoolStatsReport, local_point_stage_snapshot, subscribe_kv_usage,
      subscribe_obj_pool_stats, sync_local_kv_usage, sync_local_obj_pool_usage,
    },
  },
};

pub(crate) mod auth;
mod obj_pool;
mod witness;
pub(crate) use auth::AdminAuthPlaneSlot;
use auth::{AdminRouteAuthLayer, ctx_is_root_cluster_admin, ctx_tenant_id};
use obj_pool::{
  obj_pool_drain, obj_pool_drive, obj_pool_expand, obj_pool_expand_preflight, obj_pool_rebalance,
  obj_pool_weight,
};
use witness::{witness_add_candidate, witness_begin_reconfig, witness_status};

/// Largest request head the admin endpoint accepts.
const MAX_HEAD: usize = 8 * 1024;
/// Largest request body the admin endpoint accepts before routing (`2 MiB`).
pub const MAX_ADMIN_BODY_BYTES: usize = 2 * 1024 * 1024;
/// Deadline for one request head, so a slowloris cannot hold a task forever.
const HEAD_TIMEOUT: Duration = Duration::from_secs(10);

struct TaskLiAbortGuard(Vec<JoinHandle<()>>);

impl Drop for TaskLiAbortGuard {
  fn drop(&mut self) {
    for handle in self.0.drain(..) {
      handle.abort();
    }
  }
}

/// Shared state of one admin listener task set.
pub struct AdminState {
  /// Metrics snapshot of the topology.
  snapshot: Rc<RefCell<MetricsSnapshot>>,
  /// Fallback runtime metrics of the admin core.
  metrics: Option<Rc<RuntimeMetric>>,
  /// Fallback listener counters of the admin core.
  stat_li: Option<Rc<RefCell<Vec<ServerStat>>>>,
  /// Cross-core stat reports.
  report_rx: Option<MAsyncRx<mpmc::Ring<CoreStatReport>>>,
  /// Latest report of every worker core.
  report_li: Rc<RefCell<Vec<Option<CoreStatReport>>>>,
  /// Cross-core KV commit usage reports.
  kv_usage_rx: Option<MAsyncRx<mpmc::Ring<KvCoreUsageReport>>>,
  /// Latest KV commit usage of every reporting core.
  kv_usage_li: Rc<RefCell<Vec<Option<KvCommitUsageSnapshot>>>>,
  /// Per-core point-lookup histogram baselines cleared by admin reset.
  point_baseline: RefCell<Vec<Option<PointStageSnapshot>>>,
  /// Local point-lookup histogram baseline used before worker reports arrive.
  point_local_baseline: RefCell<PointStageSnapshot>,
  /// Node object-pool telemetry reports.
  obj_pool_usage_rx: Option<MAsyncRx<mpmc::Ring<ObjPoolStatsReport>>>,
  /// Latest object-pool storage telemetry of this node.
  obj_pool_usage: Rc<RefCell<Option<ObjPoolUsageSnapshot>>>,
  /// Shutdown latch shared with the accept loop.
  stop: Shutdown,
  /// Optional worker deploy request sender.
  deploy_tx: Option<DeployTx>,
  /// Optional witness consensus control channel (`IF51`).
  witness_tx: Option<WitnessCtrlTx>,
  /// Optional worker secret CRUD channel (`SO1_05`).
  pub(super) worker_secret_tx: Option<WorkerSecretTx>,
  /// Optional startup bootstrap readiness gate (`false` reports 503 uninitialized).
  boot_ready: Option<Rc<Cell<bool>>>,
  /// Unified tenant plane backing `adb1` API-token verification and management.
  pub(super) auth_plane: AdminAuthPlaneSlot,
}

impl AdminState {
  /// Builds admin state from per-core handles.
  pub fn new(
    snapshot: Rc<RefCell<MetricsSnapshot>>,
    metrics: Option<Rc<RuntimeMetric>>,
    stat_li: Option<Rc<RefCell<Vec<ServerStat>>>>,
    report_rx: Option<MAsyncRx<mpmc::Ring<CoreStatReport>>>,
  ) -> Self {
    let worker_core_cnt = snapshot.borrow().worker_core_cnt.max(1);
    Self {
      snapshot,
      metrics,
      stat_li,
      report_rx,
      report_li: Rc::new(RefCell::new(vec![None; worker_core_cnt])),
      kv_usage_rx: Some(subscribe_kv_usage()),
      kv_usage_li: Rc::new(RefCell::new(vec![None; worker_core_cnt])),
      point_baseline: RefCell::new(Vec::new()),
      point_local_baseline: RefCell::new(PointStageSnapshot::default()),
      obj_pool_usage_rx: Some(subscribe_obj_pool_stats()),
      obj_pool_usage: Rc::new(RefCell::new(None)),
      stop: Shutdown::new(),
      deploy_tx: None,
      witness_tx: None,
      worker_secret_tx: None,
      boot_ready: None,
      auth_plane: AdminAuthPlaneSlot::new(),
    }
  }

  /// Attaches the worker deploy request sender used by `/api/v1/worker/deploy`.
  pub fn with_deploy(mut self, deploy_tx: DeployTx) -> Self {
    self.deploy_tx = Some(deploy_tx);
    self
  }

  /// Attaches the witness control channel used by `/api/v1/witness/*` (`IF51`).
  pub fn with_witness(mut self, witness_tx: WitnessCtrlTx) -> Self {
    self.witness_tx = Some(witness_tx);
    self
  }

  /// Attaches the worker secret CRUD and tenant deploy auth channel (`SO1_05`).
  pub fn with_worker_secret(mut self, worker_secret_tx: WorkerSecretTx) -> Self {
    self.worker_secret_tx = Some(worker_secret_tx);
    self
  }

  /// Attaches the shared bootstrap-readiness flag consulted by `/healthz`.
  pub fn with_boot_ready(mut self, ready: Rc<Cell<bool>>) -> Self {
    self.boot_ready = Some(ready);
    self
  }

  /// Returns the reporting node identifier.
  #[cfg(feature = "role-obj")]
  pub(super) fn node_id(&self) -> u32 {
    self.snapshot.borrow().node_id
  }

  /// Attaches the tenant plane used to verify and manage `adb1` API tokens.
  pub fn with_auth_plane<P: TenantPlaneSpi + 'static>(self, plane: Rc<P>) -> Self {
    self.auth_plane.install(plane);
    self
  }

  /// Returns a cloneable slot for installing the auth plane after state construction.
  #[cfg(any(
    feature = "role-sql",
    feature = "role-kv",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-cron",
    feature = "dns",
    feature = "mail_send"
  ))]
  pub(crate) fn auth_plane_slot(&self) -> AdminAuthPlaneSlot {
    self.auth_plane.clone()
  }

  /// Renders the `/metrics` response from the latest aggregated state.
  #[must_use]
  pub fn render_metrics_response(&self) -> AdminResponse {
    self.render_target("/metrics")
  }

  fn render_target(&self, path: &str) -> AdminResponse {
    let (current, ready) = current_snapshot(self);
    let initialized = self.boot_ready.as_ref().is_none_or(|flag| flag.get());
    let point_stage = current_point_stage(self);
    let mut response = super::route_with_full_metrics_state(
      path,
      &current,
      ready,
      initialized,
      current_kv_usage(self),
      current_obj_pool_usage(self),
    );
    if path.split('?').next() == Some("/metrics") {
      super::append_point_stage_metrics(&mut response.body, &point_stage);
    }
    response
  }

  /// Clears the exported point-lookup stage histogram view.
  pub fn reset_point_stage(&self) {
    let reports = self.report_li.borrow();
    if reports.iter().any(Option::is_some) {
      let mut baseline = self.point_baseline.borrow_mut();
      if baseline.len() < reports.len() {
        baseline.resize_with(reports.len(), || None);
      }
      for (idx, report) in reports.iter().enumerate() {
        let Some(snapshot) = report.as_ref().and_then(|item| item.point_stage.as_deref()) else {
          continue;
        };
        if let Some(slot) = baseline.get_mut(idx) {
          *slot = Some(snapshot.clone());
        }
      }
      return;
    }
    *self.point_local_baseline.borrow_mut() = local_point_stage_snapshot();
  }
}

#[derive(Serialize)]
struct OkReply {
  ok: bool,
}

#[derive(Serialize)]
struct ErrReply<'a> {
  ok: bool,
  error: &'a str,
}

#[derive(Serialize)]
struct DeployOkReply<'a> {
  ok: bool,
  etag: &'a str,
}

fn json_response(status: StatusCode, body: Vec<u8>) -> Response {
  Response::new(status)
    .header("content-type", "application/json")
    .body(body)
}

pub(super) fn json_serialize<T: Serialize>(status: StatusCode, val: &T) -> Response {
  match sonic_rs::to_vec(val) {
    Ok(body) => json_response(status, body),
    Err(_) => json_response(
      StatusCode::INTERNAL_SERVER_ERROR,
      b"{\"ok\":false,\"error\":\"json encode failed\"}".to_vec(),
    ),
  }
}

pub(super) fn json_error(status: StatusCode, error: &str) -> Response {
  json_serialize(status, &ErrReply { ok: false, error })
}

/// Builds the `401` JSON reply carrying the static Bearer challenge header.
#[must_use]
pub(super) fn unauthorized_bearer() -> Response {
  json_error(StatusCode::UNAUTHORIZED, "unauthorized").header("www-authenticate", "Bearer")
}

/// Decodes one `application/x-www-form-urlencoded` component.
///
/// `+` decodes to a space and `%XX` decodes to one byte. Returns `None` for a
/// truncated escape, a non-hexadecimal digit, or a decoded byte run that is not
/// valid UTF-8.
#[must_use]
pub fn percent_decode(raw: &str) -> Option<String> {
  let bytes = raw.as_bytes();
  if !bytes.iter().any(|&byte| byte == b'%' || byte == b'+') {
    return Some(raw.to_owned());
  }
  let mut out = Vec::with_capacity(bytes.len());
  let mut iter = bytes.iter().copied();
  while let Some(byte) = iter.next() {
    match byte {
      b'+' => out.push(b' '),
      b'%' => {
        let hi = hex_val(iter.next()?)?;
        let lo = hex_val(iter.next()?)?;
        out.push((hi << 4) | lo);
      }
      byte => out.push(byte),
    }
  }
  String::from_utf8(out).ok()
}

/// Maps one ASCII hexadecimal digit to its nibble value.
fn hex_val(byte: u8) -> Option<u8> {
  match byte {
    b'0'..=b'9' => Some(byte - b'0'),
    b'a'..=b'f' => Some(byte - b'a' + 10),
    b'A'..=b'F' => Some(byte - b'A' + 10),
    _ => None,
  }
}

fn check_deploy_tenant(ctx: &Ctx<AdminState>) -> Option<Response> {
  if ctx_is_root_cluster_admin(ctx) {
    return None;
  }
  let Some(token_tid) = ctx_tenant_id(ctx) else {
    return Some(unauthorized_bearer());
  };
  #[derive(serde::Deserialize)]
  struct DeployManifestTenantProbe {
    manifest: DeployTenantOnly,
  }
  #[derive(serde::Deserialize)]
  struct DeployTenantOnly {
    tenant_id: u64,
  }
  let Ok(probe) = sonic_rs::from_slice::<DeployManifestTenantProbe>(ctx.body()) else {
    return Some(json_error(StatusCode::BAD_REQUEST, "invalid deploy json"));
  };
  if probe.manifest.tenant_id == 0 {
    return Some(json_error(
      StatusCode::BAD_REQUEST,
      "manifest.tenant_id must be non-zero",
    ));
  }
  if probe.manifest.tenant_id != token_tid {
    return Some(json_error(
      StatusCode::FORBIDDEN,
      "tenant_id mismatch for deploy token",
    ));
  }
  None
}

/// Serves one worker deploy request by forwarding it to the worker runtime core.
async fn worker_deploy(ctx: Ctx<AdminState>) -> Response {
  if let Some(resp) = check_deploy_tenant(&ctx) {
    return resp;
  }
  let Some(tx) = ctx.state().deploy_tx.as_ref() else {
    return json_error(StatusCode::SERVICE_UNAVAILABLE, "worker feature disabled");
  };
  let now_sec = match admin_unix_sec() {
    Ok(sec) => i64::try_from(sec).unwrap_or(i64::MAX),
    Err(err) => return json_error(StatusCode::SERVICE_UNAVAILABLE, err.message()),
  };
  let (reply_tx, reply_rx) = mpmc::bounded_async(1);
  let req = DeployReq {
    body: ctx.body().to_vec(),
    now_sec,
    reply: reply_tx,
  };
  if tx.send(req).await.is_err() {
    return json_error(
      StatusCode::SERVICE_UNAVAILABLE,
      "worker runtime unavailable",
    );
  }
  let reply = match timeout(Duration::from_secs(30), reply_rx.recv()).await {
    Ok(Ok(reply)) => reply,
    _ => {
      return json_error(StatusCode::GATEWAY_TIMEOUT, "deploy timeout");
    }
  };
  match reply {
    DeployReply::Ok(etag) => json_serialize(
      StatusCode::OK,
      &DeployOkReply {
        ok: true,
        etag: &etag,
      },
    ),
    DeployReply::Err(msg) => json_error(StatusCode::BAD_REQUEST, &msg),
  }
}

/// Failure mode of wall-clock reads shared by admin handlers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum AdminClockErr {
  /// The system clock is set before the Unix epoch.
  BeforeEpoch,
  /// The elapsed time does not fit the destination integer width.
  Overflow,
}

impl AdminClockErr {
  /// Returns the stable diagnostic message for this clock failure.
  #[must_use]
  pub(super) const fn message(self) -> &'static str {
    match self {
      Self::BeforeEpoch => "system clock precedes unix epoch",
      Self::Overflow => "system clock overflow",
    }
  }
}

/// Reads the wall clock as milliseconds since the Unix epoch.
///
/// Returns an error instead of falling back to `0` when the clock is invalid.
pub(super) fn admin_unix_ms() -> CoreResult<u64, AdminClockErr> {
  let elapsed = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_err(|_| AdminClockErr::BeforeEpoch)?;
  u64::try_from(elapsed.as_millis()).map_err(|_| AdminClockErr::Overflow)
}

/// Reads the wall clock as seconds since the Unix epoch.
///
/// Derived from [`admin_unix_ms`] so the module keeps a single clock read.
pub(super) fn admin_unix_sec() -> CoreResult<u64, AdminClockErr> {
  admin_unix_ms().map(|ms| ms / 1000)
}

/// Renders one routed [`AdminResponse`] as a `hio::srv` response.
fn respond(rendered: &AdminResponse) -> Response {
  Response::new(StatusCode::from_u16(rendered.status))
    .header("content-type", rendered.content_type)
    .body(rendered.body.clone().into_bytes())
}

/// Folds the live readiness state of one request into a snapshot copy.
///
/// With at least one worker report present the snapshot aggregates the
/// published per-core reports; otherwise the admin core's own runtime metrics
/// and listener counters fill the gauges.
fn current_snapshot(state: &AdminState) -> (MetricsSnapshot, bool) {
  let mut current = state.snapshot.borrow().clone();
  let mut ready = !state.stop.hit();
  if state.report_li.borrow().iter().any(Option::is_some) {
    ready &= current.apply_report_slot_li(&state.report_li.borrow());
  } else {
    if let Some(metrics) = &state.metrics {
      current.apply_runtime(metrics);
    }
    if let Some(stat_li) = &state.stat_li {
      current.apply_stat(&stat_li.borrow());
    }
  }
  (current, ready)
}

/// Aggregates point-lookup stage histograms since the last admin reset.
fn current_point_stage(state: &AdminState) -> PointStageSnapshot {
  let reports = state.report_li.borrow();
  if reports.iter().any(Option::is_some) {
    let mut baseline = state.point_baseline.borrow_mut();
    if baseline.len() < reports.len() {
      baseline.resize_with(reports.len(), || None);
    }
    let mut total = PointStageSnapshot::default();
    for (idx, report) in reports.iter().enumerate() {
      let Some(snapshot) = report.as_ref().and_then(|item| item.point_stage.as_deref()) else {
        continue;
      };
      let base = baseline.get(idx).and_then(Option::as_ref);
      total.add_saturating(&snapshot.sub_saturating(base));
    }
    return total;
  }
  let snapshot = local_point_stage_snapshot();
  let base = state.point_local_baseline.borrow();
  snapshot.sub_saturating(Some(&base))
}

/// Serves the Prometheus rendering of one request.
async fn metrics(ctx: Ctx<AdminState>) -> Response {
  let state = ctx.state();
  respond(&state.render_target(ctx.target()))
}

/// Serves the liveness probe, which stays `ok` while the process runs.
async fn livez(_ctx: Ctx<AdminState>) -> Response {
  respond(&super::route("/livez", &MetricsSnapshot::default()))
}

/// Serves the readiness probe, which reports `uninitialized` or `draining` when not ready.
async fn healthz(ctx: Ctx<AdminState>) -> Response {
  let state = ctx.state();
  let (_, ready) = current_snapshot(state);
  let initialized = state.boot_ready.as_ref().is_none_or(|flag| flag.get());
  respond(&super::route_with_health_state(
    "/healthz",
    &MetricsSnapshot::default(),
    ready,
    initialized,
  ))
}

/// Clears the exported point-lookup stage histogram view.
async fn reset_point_stats(ctx: Ctx<AdminState>) -> Response {
  ctx.state().reset_point_stage();
  json_serialize(StatusCode::OK, &OkReply { ok: true })
}

/// Answers one unmatched path with the plain `404` body.
///
/// `hio_srv` has no wildcard path: `"*"` compiles to a literal segment and
/// never matches a real request. The layer wraps the whole route chain,
/// including its terminal `NoRoute`, so every registered route still answers
/// first and only an unmatched path is rewritten to this explicit body.
fn missing_response() -> Response {
  Response::new(StatusCode::NOT_FOUND)
    .header("content-type", "text/plain; charset=utf-8")
    .body(String::from("not found\n").into_bytes())
}

/// Rewrites the router's empty terminal `404` into the admin endpoint body.
pub(super) struct NotFoundLayer;

/// Service produced by [`NotFoundLayer`].
pub(super) struct NotFoundService<C> {
  /// Route chain wrapped by this layer.
  inner: C,
}

impl<C> Layer<C> for NotFoundLayer {
  type Service = NotFoundService<C>;

  fn wrap(&self, inner: C) -> Self::Service {
    NotFoundService { inner }
  }
}

impl<S, C: Service<S>> Service<S> for NotFoundService<C> {
  async fn call(&self, ctx: Ctx<S>) -> Response {
    // Box the inner 18-route dispatch future off-stack in this control-plane layer.
    let resp = cold_pin(|| self.inner.call(ctx)).await;
    if resp.status() == StatusCode::NOT_FOUND {
      missing_response()
    } else {
      resp
    }
  }
}

/// Folds the aggregated KV commit usage of this node from buffered and local meters.
fn current_kv_usage(state: &AdminState) -> Option<KvCommitUsageSnapshot> {
  let node_id = state.snapshot.borrow().node_id;
  let mut slots = state.kv_usage_li.borrow_mut();
  if let Some(rx) = &state.kv_usage_rx {
    while let Ok(report) = rx.try_recv() {
      if report.node_id != node_id {
        continue;
      }
      let index = report.core_idx;
      if index >= slots.len() {
        slots.resize(index + 1, None);
      }
      slots[index] = Some(report.usage);
    }
  }
  sync_local_kv_usage(node_id, &mut slots);
  let mut total = KvCommitUsageSnapshot::default();
  let mut reported = false;
  for usage in slots.iter().flatten() {
    reported = true;
    total.add_assign(*usage);
  }
  reported.then_some(total)
}

/// Folds the latest object-pool storage telemetry of this node from bus and local pools.
fn current_obj_pool_usage(state: &AdminState) -> Option<ObjPoolUsageSnapshot> {
  let node_id = state.snapshot.borrow().node_id;
  let mut slot = state.obj_pool_usage.borrow_mut();
  if let Some(rx) = &state.obj_pool_usage_rx {
    while let Ok(report) = rx.try_recv() {
      if report.node_id == node_id || report.node_id == 0 {
        *slot = Some(report.stats);
      }
    }
  }
  if let Some(local) = sync_local_obj_pool_usage(node_id) {
    *slot = Some(local);
  }
  *slot
}

/// Serves the admin endpoint with stat reports and an optional usage rollup.
///
/// The `hio::srv` server owns the accept loop, the head parser and the
/// connection lifecycle; the shared stop latch binds directly via its
/// `AbortToken` so a daemon stop drains in-flight requests with zero bridge tasks.
///
/// # Errors
///
/// Returns a bind, accept or server failure.
pub async fn serve_with_report_and_usage(
  addr: SocketAddr,
  mut state: AdminState,
  stop: Shutdown,
) -> Result<()> {
  let cfg = SrvCfg {
    max_head_len: MAX_HEAD,
    max_body_len: MAX_ADMIN_BODY_BYTES,
    head_timeout: HEAD_TIMEOUT,
    ..SrvCfg::new()
  };
  let auth_layer = AdminRouteAuthLayer;
  let server = Server::on(hio::current_net_core(), addr)
    .map_err(Error::Hio)?
    .cfg(cfg)
    .with_abort_token(stop.abort_token());

  state.stop = stop.clone();
  let mut task_handles = Vec::with_capacity(3);
  // A background consumer keeps the latest per-core sample: the producer uses
  // a lossy bounded queue, so draining only on request would let a stop sample
  // be dropped and `/healthz` would keep reporting the stale ready state.
  if let Some(rx) = state.report_rx.take() {
    task_handles.push(spawn_local(consume_report_li(
      rx,
      Rc::clone(&state.report_li),
      Rc::clone(&state.snapshot),
      stop.clone(),
    )));
  }
  if let Some(rx) = state.kv_usage_rx.take() {
    task_handles.push(spawn_local(consume_kv_usage_li(
      rx,
      Rc::clone(&state.kv_usage_li),
      Rc::clone(&state.snapshot),
      stop.clone(),
    )));
  }
  if let Some(rx) = state.obj_pool_usage_rx.take() {
    task_handles.push(spawn_local(consume_obj_pool_usage_li(
      rx,
      Rc::clone(&state.obj_pool_usage),
      Rc::clone(&state.snapshot),
      stop,
    )));
  }
  let _guards = TaskLiAbortGuard(task_handles);
  // Construct the 18-route chained Router and 3 middleware Layers inside a
  // transient cold frame so debug builds do not reserve it on the caller stack.
  cold_pin(move || {
    let router = Router::with_state(state)
      .get("/metrics", metrics)
      .get("/healthz", healthz)
      .get("/livez", livez)
      .post("/api/v1/worker/deploy", worker_deploy)
      .get("/api/v1/worker/secret", worker_secret_get)
      .post("/api/v1/worker/secret", worker_secret_post)
      .delete("/api/v1/worker/secret", worker_secret_delete)
      .post("/api/v1/point-stats/reset", reset_point_stats)
      .get("/api/v1/witness/status", witness_status)
      .post("/api/v1/witness/add-candidate", witness_add_candidate)
      .post("/api/v1/witness/begin-reconfig", witness_begin_reconfig)
      .post("/api/v1/obj/pool/drain", obj_pool_drain)
      .get("/api/v1/obj/pool/rebalance", obj_pool_rebalance)
      .post("/api/v1/obj/pool/weight", obj_pool_weight)
      .post("/api/v1/obj/pool/drive", obj_pool_drive)
      .post(
        "/api/v1/obj/pool/expand/preflight",
        obj_pool_expand_preflight,
      )
      .post("/api/v1/obj/pool/expand", obj_pool_expand)
      .layer(NotFoundLayer)
      .layer(auth_layer)
      .layer(BodyLimit::new(MAX_ADMIN_BODY_BYTES));
    server.serve(router)
  })
  .await
  .map_err(Error::Hio)?;
  Ok(())
}
