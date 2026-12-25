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
  env,
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_base::crypto::ct_eq;
use anydb_net::Shutdown;
use anydb_runtime::RuntimeMetric;
use hio::{
  Either, select,
  signal::ShutdownFlag,
  spawn_local,
  srv::{Ctx, Layer, Response, Router, Server, Service, SrvCfg, StatusCode},
};
use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
use hio_conn::CoreStat as ServerStat;
use hio_exec::timeout;
use serde::Deserialize;

use super::{AdminResponse, CoreStatReport, MetricsSnapshot};
use crate::{
  error::{Error, Result},
  server::node_witness::{WitnessCtrlCmd, WitnessCtrlTx},
};

/// Largest request head the admin endpoint accepts.
const MAX_HEAD: usize = 8 * 1024;
/// Deadline for one request head, so a slowloris cannot hold a task forever.
const HEAD_TIMEOUT: Duration = Duration::from_secs(10);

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
  /// Shutdown latch shared with the accept loop.
  stop: Shutdown,
  /// Optional worker deploy request sender.
  deploy_tx: Option<DeployTx>,
  /// Optional witness consensus control channel (`IF51`).
  witness_tx: Option<WitnessCtrlTx>,
  /// Optional startup bootstrap readiness gate (`false` reports 503 uninitialized).
  boot_ready: Option<Rc<Cell<bool>>>,
  /// Optional explicit Bearer token protecting admin control endpoints.
  admin_token: Option<String>,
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
      stop: Shutdown::new(),
      deploy_tx: None,
      witness_tx: None,
      boot_ready: None,
      admin_token: None,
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

  /// Attaches the shared bootstrap-readiness flag consulted by `/healthz`.
  pub fn with_boot_ready(mut self, ready: Rc<Cell<bool>>) -> Self {
    self.boot_ready = Some(ready);
    self
  }

  /// Sets an explicit Bearer token required by `/api/v1/worker/deploy` and `/api/v1/witness/*`.
  pub fn with_admin_token(mut self, token: impl Into<String>) -> Self {
    self.admin_token = Some(token.into());
    self
  }
}

fn json_escape(raw: &str) -> String {
  let mut out = String::with_capacity(raw.len() + 8);
  for ch in raw.chars() {
    match ch {
      '"' => out.push_str("\\\""),
      '\\' => out.push_str("\\\\"),
      '\n' => out.push_str("\\n"),
      '\r' => out.push_str("\\r"),
      '\t' => out.push_str("\\t"),
      c if c.is_control() => out.push(' '),
      c => out.push(c),
    }
  }
  out
}

fn json_response(status: StatusCode, body: String) -> Response {
  Response::new(status)
    .header("content-type", "application/json")
    .body(body.into_bytes())
}

/// Validates an `Authorization: Bearer <token>` header against `expected` in constant time.
#[must_use]
pub fn verify_admin_bearer(ctx: &Ctx<AdminState>, expected: &str) -> bool {
  if expected.is_empty() {
    return false;
  }
  let Some(auth) = ctx.header("authorization") else {
    return false;
  };
  let Some((scheme, token)) = auth.split_once(' ') else {
    return false;
  };
  if !scheme.eq_ignore_ascii_case("Bearer") {
    return false;
  }
  ct_eq(token.as_bytes(), expected.as_bytes())
}

fn resolve_expected_token(state: &AdminState, allow_deploy_token: bool) -> Option<String> {
  if let Some(tok) = state.admin_token.as_deref().filter(|t| !t.is_empty()) {
    return Some(tok.to_owned());
  }
  if let Ok(tok) = env::var("ANYDB_ADMIN_TOKEN")
    && !tok.is_empty()
  {
    return Some(tok);
  }
  if allow_deploy_token
    && let Ok(tok) = env::var("ANYDB_DEPLOY_TOKEN")
    && !tok.is_empty()
  {
    return Some(tok);
  }
  None
}

fn authorize_admin(ctx: &Ctx<AdminState>, allow_deploy_token: bool) -> Option<Response> {
  let authorized = resolve_expected_token(ctx.state(), allow_deploy_token)
    .is_some_and(|expected| verify_admin_bearer(ctx, &expected));
  if authorized {
    None
  } else {
    Some(json_response(
      StatusCode::UNAUTHORIZED,
      String::from("{\"ok\":false,\"error\":\"unauthorized\"}"),
    ))
  }
}

/// Serves one worker deploy request by forwarding it to the worker runtime core.
async fn worker_deploy(ctx: Ctx<AdminState>) -> Response {
  if let Some(resp) = authorize_admin(&ctx, true) {
    return resp;
  }
  let Some(tx) = ctx.state().deploy_tx.as_ref() else {
    return json_response(
      StatusCode::SERVICE_UNAVAILABLE,
      String::from("{\"ok\":false,\"error\":\"worker feature disabled\"}"),
    );
  };
  let now_sec = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|dur| i64::try_from(dur.as_secs()).unwrap_or(i64::MAX))
    .unwrap_or(0);
  let (reply_tx, reply_rx) = mpmc::bounded_async(1);
  let req = DeployReq {
    body: ctx.body().to_vec(),
    now_sec,
    reply: reply_tx,
  };
  if tx.send(req).await.is_err() {
    return json_response(
      StatusCode::SERVICE_UNAVAILABLE,
      String::from("{\"ok\":false,\"error\":\"worker runtime unavailable\"}"),
    );
  }
  let reply = match timeout(Duration::from_secs(30), reply_rx.recv()).await {
    Ok(Ok(reply)) => reply,
    _ => {
      return json_response(
        StatusCode::GATEWAY_TIMEOUT,
        String::from("{\"ok\":false,\"error\":\"deploy timeout\"}"),
      );
    }
  };
  match reply {
    DeployReply::Ok(etag) => json_response(
      StatusCode::OK,
      format!("{{\"ok\":true,\"etag\":\"{}\"}}", json_escape(&etag)),
    ),
    DeployReply::Err(msg) => json_response(
      StatusCode::BAD_REQUEST,
      format!("{{\"ok\":false,\"error\":\"{}\"}}", json_escape(&msg)),
    ),
  }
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

/// Serves the Prometheus rendering of one request.
async fn metrics(ctx: Ctx<AdminState>) -> Response {
  let state = ctx.state();
  let (current, ready) = current_snapshot(state);
  let initialized = state.boot_ready.as_ref().is_none_or(|flag| flag.get());
  respond(&super::route_with_health_state(
    ctx.target(),
    &current,
    ready,
    initialized,
  ))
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
struct NotFoundLayer;

/// Service produced by [`NotFoundLayer`].
struct NotFoundService<C> {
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
    let resp = self.inner.call(ctx).await;
    if resp.status() == StatusCode::NOT_FOUND {
      missing_response()
    } else {
      resp
    }
  }
}

/// Drains the cross-core stat bus into the latest-report slots.
async fn consume_report_li(
  rx: MAsyncRx<mpmc::Ring<CoreStatReport>>,
  report_li: Rc<RefCell<Vec<Option<CoreStatReport>>>>,
  snapshot: Rc<RefCell<MetricsSnapshot>>,
  stop: Shutdown,
) {
  loop {
    match select(rx.recv(), stop.wait()).await {
      Either::Left(Ok(report)) => {
        // The report index is one-based, so it also publishes the actual
        // number of worker cores the pinned topology selected.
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

/// Serves the admin endpoint with stat reports and an optional usage rollup.
///
/// The `hio::srv` server owns the accept loop, the head parser and the
/// connection lifecycle; the shared stop latch is bridged into the server's
/// shutdown flag so a daemon stop drains in-flight requests the same way the
/// wire servers do.
///
/// # Errors
///
/// Returns a bind, accept or server failure.
pub async fn serve_with_report_and_usage(
  addr: SocketAddr,
  mut state: AdminState,
  stop: Shutdown,
) -> Result<()> {
  state.stop = stop.clone();
  // A background consumer keeps the latest per-core sample: the producer uses
  // a lossy bounded queue, so draining only on request would let a stop sample
  // be dropped and `/healthz` would keep reporting the stale ready state.
  if let Some(rx) = state.report_rx.take() {
    spawn_local(consume_report_li(
      rx,
      Rc::clone(&state.report_li),
      Rc::clone(&state.snapshot),
      stop.clone(),
    ));
  }
  let router = Router::with_state(state)
    .get("/metrics", metrics)
    .get("/healthz", healthz)
    .get("/livez", livez)
    .post("/api/v1/worker/deploy", worker_deploy)
    .get("/api/v1/witness/status", witness_status)
    .post("/api/v1/witness/add-candidate", witness_add_candidate)
    .post("/api/v1/witness/begin-reconfig", witness_begin_reconfig)
    .layer(NotFoundLayer);
  let cfg = SrvCfg {
    max_head_len: MAX_HEAD,
    head_timeout: HEAD_TIMEOUT,
    ..SrvCfg::new()
  };
  let flag = ShutdownFlag::new();
  let flag_bridge = flag.clone();
  spawn_local(async move {
    // Any stop source of the daemon releases the server latch, so the accept
    // loop and every in-flight admin request drain before the runtime drops.
    stop.wait().await;
    flag_bridge.set();
  });
  let server = Server::bind(addr)
    .map_err(Error::Hio)?
    .cfg(cfg)
    .with_shutdown_flag(flag);
  server.serve(router).await.map_err(Error::Hio)?;
  Ok(())
}

#[derive(Deserialize)]
struct WitnessCandidateBody {
  node_id: u32,
  addr: String,
}

#[derive(Deserialize)]
struct WitnessReconfigBody {
  voters: Vec<u32>,
  #[serde(default)]
  candidates: Vec<WitnessCandidateBody>,
}

async fn send_witness_cmd<T: Send>(
  tx: &WitnessCtrlTx,
  make_cmd: impl FnOnce(MAsyncTx<mpmc::One<Result<T>>>) -> WitnessCtrlCmd,
) -> CoreResult<T, Box<Response>> {
  let (reply_tx, reply_rx) = mpmc::one_async();
  if tx.send(make_cmd(reply_tx)).await.is_err() {
    return Err(Box::new(json_response(
      StatusCode::SERVICE_UNAVAILABLE,
      String::from("{\"ok\":false,\"error\":\"witness unavailable\"}"),
    )));
  }
  match timeout(Duration::from_secs(15), reply_rx.recv()).await {
    Ok(Ok(Ok(val))) => Ok(val),
    Ok(Ok(Err(err))) => Err(Box::new(json_response(
      StatusCode::BAD_REQUEST,
      format!(
        "{{\"ok\":false,\"error\":\"{}\"}}",
        json_escape(&err.to_string())
      ),
    ))),
    _ => Err(Box::new(json_response(
      StatusCode::GATEWAY_TIMEOUT,
      String::from("{\"ok\":false,\"error\":\"witness timeout\"}"),
    ))),
  }
}

async fn witness_status(ctx: Ctx<AdminState>) -> Response {
  if let Some(resp) = authorize_admin(&ctx, false) {
    return resp;
  }
  let Some(tx) = ctx.state().witness_tx.as_ref() else {
    return json_response(
      StatusCode::SERVICE_UNAVAILABLE,
      String::from("{\"ok\":false,\"error\":\"witness disabled\"}"),
    );
  };
  match send_witness_cmd(tx, |reply| WitnessCtrlCmd::Status { reply }).await {
    Ok(st) => match sonic_rs::to_string(&st) {
      Ok(body) => json_response(StatusCode::OK, body),
      Err(err) => json_response(
        StatusCode::INTERNAL_SERVER_ERROR,
        format!(
          "{{\"ok\":false,\"error\":\"{}\"}}",
          json_escape(&err.to_string())
        ),
      ),
    },
    Err(resp) => *resp,
  }
}

async fn witness_add_candidate(ctx: Ctx<AdminState>) -> Response {
  if let Some(resp) = authorize_admin(&ctx, false) {
    return resp;
  }
  let Some(tx) = ctx.state().witness_tx.as_ref() else {
    return json_response(
      StatusCode::SERVICE_UNAVAILABLE,
      String::from("{\"ok\":false,\"error\":\"witness disabled\"}"),
    );
  };
  let body: WitnessCandidateBody = match sonic_rs::from_slice(ctx.body()) {
    Ok(v) => v,
    Err(err) => {
      return json_response(
        StatusCode::BAD_REQUEST,
        format!(
          "{{\"ok\":false,\"error\":\"{}\"}}",
          json_escape(&err.to_string())
        ),
      );
    }
  };
  let addr: SocketAddr = match body.addr.parse() {
    Ok(a) => a,
    Err(err) => {
      return json_response(
        StatusCode::BAD_REQUEST,
        format!(
          "{{\"ok\":false,\"error\":\"{}\"}}",
          json_escape(&err.to_string())
        ),
      );
    }
  };
  match send_witness_cmd(tx, |reply| WitnessCtrlCmd::AddCandidate {
    peer_id: body.node_id,
    addr,
    reply,
  })
  .await
  {
    Ok(()) => json_response(StatusCode::OK, String::from("{\"ok\":true}")),
    Err(resp) => *resp,
  }
}

async fn witness_begin_reconfig(ctx: Ctx<AdminState>) -> Response {
  if let Some(resp) = authorize_admin(&ctx, false) {
    return resp;
  }
  let Some(tx) = ctx.state().witness_tx.as_ref() else {
    return json_response(
      StatusCode::SERVICE_UNAVAILABLE,
      String::from("{\"ok\":false,\"error\":\"witness disabled\"}"),
    );
  };
  let body: WitnessReconfigBody = match sonic_rs::from_slice(ctx.body()) {
    Ok(v) => v,
    Err(err) => {
      return json_response(
        StatusCode::BAD_REQUEST,
        format!(
          "{{\"ok\":false,\"error\":\"{}\"}}",
          json_escape(&err.to_string())
        ),
      );
    }
  };
  let mut candidate_addrs = Vec::with_capacity(body.candidates.len());
  for c in body.candidates {
    let Ok(addr) = c.addr.parse::<SocketAddr>() else {
      return json_response(
        StatusCode::BAD_REQUEST,
        String::from("{\"ok\":false,\"error\":\"invalid candidate addr\"}"),
      );
    };
    candidate_addrs.push((c.node_id, addr));
  }
  match send_witness_cmd(tx, |reply| WitnessCtrlCmd::BeginReconfig {
    target_voters: body.voters,
    candidate_addrs,
    reply,
  })
  .await
  {
    Ok(()) => json_response(StatusCode::OK, String::from("{\"ok\":true}")),
    Err(resp) => *resp,
  }
}
