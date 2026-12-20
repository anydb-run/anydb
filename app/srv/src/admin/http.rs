//! Admin HTTP endpoint served by the shared `hio::srv` server.
//!
//! The endpoint keeps its four routes (`/metrics`, `/v1/usage`, `/healthz`,
//! `/livez`) and their exact bodies. Framing, head bounds, slow-client
//! deadlines, keep-alive and the drain are delegated to `hio::srv`, so this
//! module only routes: one shared [`AdminState`] renders the metrics snapshot,
//! folds the latest per-core stat reports and serves the usage rollup.

use core::{cell::RefCell, net::SocketAddr, time::Duration};
use std::rc::Rc;

use anydb::RuntimeMetric;
use anydb_net::{CoreStat as ServerStat, Shutdown};
use anydb_usage::{UsageRollup, UsageView};
use hio::{
  Either,
  chan::{MAsyncRx, mpmc},
  select,
  signal::ShutdownFlag,
  spawn_local,
  srv::{Ctx, Layer, Response, Router, Server, Service, SrvCfg, StatusCode},
};

use super::{AdminResponse, CoreStatReport, MetricsSnapshot, route_with_usage_view};
use crate::error::{Error, Result};

/// Largest request head the admin endpoint accepts.
const MAX_HEAD: usize = 8 * 1024;
/// Deadline for one request head, so a slowloris cannot hold a task forever.
const HEAD_TIMEOUT: Duration = Duration::from_secs(10);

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
  /// Live usage rollup served by the admin endpoint in single-instance mode.
  usage: Option<Rc<RefCell<UsageRollup>>>,
  /// Pure bounded observation view served by `/v1/usage` and `/metrics`.
  usage_view: Option<Rc<RefCell<UsageView>>>,
  /// Shutdown latch shared with the accept loop.
  stop: Shutdown,
}

impl AdminState {
  /// Builds admin state from per-core handles.
  pub fn new(
    snapshot: Rc<RefCell<MetricsSnapshot>>,
    metrics: Option<Rc<RuntimeMetric>>,
    stat_li: Option<Rc<RefCell<Vec<ServerStat>>>>,
    report_rx: Option<MAsyncRx<mpmc::Ring<CoreStatReport>>>,
    usage: Option<Rc<RefCell<UsageRollup>>>,
  ) -> Self {
    let worker_core_cnt = snapshot.borrow().worker_core_cnt.max(1);
    Self {
      snapshot,
      metrics,
      stat_li,
      report_rx,
      report_li: Rc::new(RefCell::new(vec![None; worker_core_cnt])),
      usage,
      usage_view: None,
      stop: Shutdown::new(),
    }
  }

  /// Attaches a pure bounded observation view with zero pending billing maps.
  #[must_use]
  pub fn with_usage_view(mut self, view: Rc<RefCell<UsageView>>) -> Self {
    self.usage_view = Some(view);
    self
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
  respond(&render_with_state_usage(ctx.target(), &current, ready, state))
}

/// Serves the liveness probe, which stays `ok` while the process runs.
async fn livez(_ctx: Ctx<AdminState>) -> Response {
  respond(&super::route("/livez", &MetricsSnapshot::default()))
}

/// Serves the readiness probe, which reports `draining` once stop latches.
async fn healthz(ctx: Ctx<AdminState>) -> Response {
  let (_, ready) = current_snapshot(ctx.state());
  respond(&super::route_with_health(
    "/healthz",
    &MetricsSnapshot::default(),
    ready,
  ))
}

/// Serves the bounded JSON usage report of one request.
async fn usage(ctx: Ctx<AdminState>) -> Response {
  let state = ctx.state();
  let (_, ready) = current_snapshot(state);
  respond(&render_with_state_usage(
    ctx.target(),
    &MetricsSnapshot::default(),
    ready,
    state,
  ))
}

/// Routes a request using the pure observation view whenever present.
fn render_with_state_usage(
  target: &str,
  snapshot: &MetricsSnapshot,
  ready: bool,
  state: &AdminState,
) -> AdminResponse {
  if let Some(view) = &state.usage_view {
    let guard = view.borrow();
    return route_with_usage_view(target, snapshot, ready, Some(&guard));
  }
  let guard = state.usage.as_ref().map(|rollup| rollup.borrow());
  route_with_usage_view(
    target,
    snapshot,
    ready,
    guard.as_ref().map(|rollup| rollup.view()),
  )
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
    .get("/v1/usage", usage)
    .get("/healthz", healthz)
    .get("/livez", livez)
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
