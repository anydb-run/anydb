//! Dedicated worker HTTP `fetch` data-plane listener serving `/w/<tenant_id>/<module>[/...]`,
//! strictly isolated from the admin HTTP control plane (`/metrics`, `/healthz`, `/livez`, `/api/v1/*`).

use core::{net::SocketAddr, result::Result as CoreResult, time::Duration};
use std::rc::Rc;

use anydb_net::Shutdown;
use anydb_spi_type::validate_fn_module_path;
use anydb_spi_worker::{HeaderItem, WorkerMethod, WorkerReq, WorkerRes};
use hio::tcp::listen_reused;
use hio_chan::oneshot;
use hio_exec::{JoinHandle, cold_pin, spawn_local, timeout};
use hio_http_base::vocab::{Method, StatusCode};
use hio_srv::{Ctx, Layer, Response, Router, Server, Service, SrvCfg};
use sd_reload::DrainGate;

use crate::{
  error::{Error, Result},
  worker_runtime::{FetchReq, FetchTx},
};

const MAX_HTTP_HEAD_LEN: usize = 8 * 1024;
const MAX_HTTP_BODY_BYTES: usize = 4 * 1024 * 1024;
const HTTP_HEAD_TIMEOUT: Duration = Duration::from_secs(10);
const FETCH_REPLY_SLACK: Duration = Duration::from_secs(5);

/// Parsed `/w/<tenant_id>/<module>[/...]` data-plane route.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerFetchRoute<'a> {
  /// Validated non-zero tenant identifier.
  pub tenant_id: u64,
  /// Validated worker module name.
  pub module: &'a str,
  /// Sub-path forwarded to the worker `fetch` handler (always starts with `'/'`).
  pub sub_path: &'a str,
}

/// Rejection reason for an inbound worker HTTP path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerRouteErr {
  /// Path is outside `/w/<tenant_id>/<module>[/...]`.
  NotFound,
  /// Path entered `/w/...`, but tenant or module syntax is invalid.
  BadRequest(&'static str),
}

/// Parses `/w/<tenant_id>/<module>[/...]` into a validated tenant, module, and worker sub-path.
///
/// Any path outside `/w/...` (including `/metrics`, `/healthz`, `/livez`, and `/api/v1/*`)
/// returns [`WorkerRouteErr::NotFound`].
pub fn parse_worker_fetch_route(path: &str) -> CoreResult<WorkerFetchRoute<'_>, WorkerRouteErr> {
  let Some(rest) = path.strip_prefix("/w/") else {
    return Err(WorkerRouteErr::NotFound);
  };
  let Some((tid_raw, after_tid)) = rest.split_once('/') else {
    return Err(WorkerRouteErr::NotFound);
  };
  if tid_raw.is_empty() || !tid_raw.bytes().all(|byte| byte.is_ascii_digit()) {
    return Err(WorkerRouteErr::BadRequest("invalid tenant_id"));
  }
  let tenant_id = tid_raw
    .parse::<u64>()
    .ok()
    .filter(|&id| id > 0)
    .ok_or(WorkerRouteErr::BadRequest("invalid tenant_id"))?;
  if after_tid.is_empty() {
    return Err(WorkerRouteErr::NotFound);
  }
  let (module, sub_path) = match after_tid.split_once('/') {
    Some((name, "")) => (name, "/"),
    Some((name, _)) => (name, &after_tid[name.len()..]),
    None => (after_tid, "/"),
  };
  if module.is_empty() || validate_fn_module_path(module).is_err() {
    return Err(WorkerRouteErr::BadRequest("invalid worker module"));
  }
  Ok(WorkerFetchRoute {
    tenant_id,
    module,
    sub_path,
  })
}

struct WorkerHttpState {
  fetch_tx: FetchTx,
  fetch_timeout: Duration,
  gate: Option<DrainGate>,
}

struct WorkerFetchLayer;

struct WorkerFetchService<C> {
  inner: C,
}

impl<C> Layer<C> for WorkerFetchLayer {
  type Service = WorkerFetchService<C>;

  fn wrap(&self, inner: C) -> Self::Service {
    WorkerFetchService { inner }
  }
}

impl<C: Service<WorkerHttpState>> Service<WorkerHttpState> for WorkerFetchService<C> {
  async fn call(&self, ctx: Ctx<WorkerHttpState>) -> Response {
    match parse_worker_fetch_route(ctx.path()) {
      Ok(route) => dispatch_worker_fetch(&ctx, route).await,
      Err(WorkerRouteErr::BadRequest(msg)) => {
        Response::text(StatusCode::BAD_REQUEST, format!("{msg}\n"))
      }
      Err(WorkerRouteErr::NotFound) => {
        let resp = self.inner.call(ctx).await;
        if resp.status() == StatusCode::NOT_FOUND {
          Response::text(StatusCode::NOT_FOUND, "not found\n")
        } else {
          resp
        }
      }
    }
  }
}

/// Bound per-core worker HTTP `fetch` listener ready to spawn on the owning core.
pub struct WorkerHttpListener {
  addr: SocketAddr,
  server: Server<hio::PlatDriver>,
  state: WorkerHttpState,
  stop: Shutdown,
  local_stop: Option<Shutdown>,
}

impl WorkerHttpListener {
  /// Returns the locally bound socket address.
  #[inline]
  #[must_use]
  pub const fn local_addr(&self) -> SocketAddr {
    self.addr
  }

  /// Spawns the worker HTTP accept loop on the current core until `stop` or `drain_gate` fires.
  pub fn spawn(self) -> JoinHandle<Result<()>> {
    let Self {
      addr,
      server,
      state,
      stop,
      local_stop,
    } = self;
    let drain_gate = state.gate.clone();
    // Mount an empty router wrapped by `WorkerFetchLayer` so ONLY
    // `/w/<tenant_id>/<module>[/...]` is served; `/metrics`, `/healthz`,
    // `/livez`, and `/api/v1/*` are never reachable on this listener.
    let router = Router::with_state(state).layer(WorkerFetchLayer);
    spawn_local(cold_pin(move || async move {
      let mut gate_watch = None;
      let mut _stop_hook = None;
      if let (Some(local), Some(gate)) = (local_stop, drain_gate) {
        _stop_hook = stop.abort_token().on_abort({
          let local = local.clone();
          Rc::new(move || local.trigger())
        });
        if stop.hit() || gate.is_draining() {
          local.trigger();
        } else {
          gate_watch = Some(spawn_local(async move {
            gate.wait_draining().await;
            local.trigger();
          }));
        }
      }
      let res = server
        .serve(router)
        .await
        .map_err(|err| Error::Invalid(format!("worker http `{addr}` serve failed: {err}")));
      if let Some(handle) = gate_watch {
        handle.abort();
      }
      res
    }))
  }
}

const fn map_method(method: Method) -> Option<WorkerMethod> {
  match method {
    Method::Get => Some(WorkerMethod::Get),
    Method::Head => Some(WorkerMethod::Head),
    Method::Post => Some(WorkerMethod::Post),
    Method::Put => Some(WorkerMethod::Put),
    Method::Patch => Some(WorkerMethod::Patch),
    Method::Delete => Some(WorkerMethod::Delete),
    Method::Options => Some(WorkerMethod::Options),
    Method::Other => None,
  }
}

fn sanitize_host(raw: Option<&str>) -> Option<&str> {
  let host = raw?.trim();
  if host.is_empty() || host.len() > 255 {
    return None;
  }
  let valid = host
    .bytes()
    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b':' | b'[' | b']'));
  valid.then_some(host)
}

fn build_worker_url(host: Option<&str>, sub_path: &str, query: &str) -> Box<str> {
  let authority = sanitize_host(host).unwrap_or("worker.anydb");
  if query.is_empty() {
    format!("http://{authority}{sub_path}").into_boxed_str()
  } else {
    format!("http://{authority}{sub_path}?{query}").into_boxed_str()
  }
}

fn into_hio_response(res: WorkerRes) -> Response {
  let status = StatusCode::from_u16(res.status);
  let mut out = Response::from_vec(status, res.body);
  for item in res.header_li {
    if item.name.eq_ignore_ascii_case("content-length")
      || item.name.eq_ignore_ascii_case("transfer-encoding")
      || item.name.eq_ignore_ascii_case("connection")
    {
      continue;
    }
    out = out.header(item.name.into_string(), item.val.into_string());
  }
  out
}

fn error_response(err: &str) -> Response {
  let status = if err.contains("not deployed") {
    StatusCode::NOT_FOUND
  } else if err.contains("disabled") {
    StatusCode::SERVICE_UNAVAILABLE
  } else if err.contains("timed out") || err.contains("timeout") {
    StatusCode::GATEWAY_TIMEOUT
  } else if err.contains("invalid") {
    StatusCode::BAD_REQUEST
  } else {
    StatusCode::BAD_GATEWAY
  };
  Response::text(status, format!("{err}\n"))
}

async fn dispatch_worker_fetch(
  ctx: &Ctx<WorkerHttpState>,
  route: WorkerFetchRoute<'_>,
) -> Response {
  let _drain_guard = if let Some(gate) = ctx.state().gate.as_ref() {
    let Some(guard) = gate.enter() else {
      return Response::text(StatusCode::SERVICE_UNAVAILABLE, "worker http draining\n");
    };
    Some(guard)
  } else {
    None
  };
  let Some(method) = map_method(ctx.method()) else {
    return Response::text(StatusCode::METHOD_NOT_ALLOWED, "method not allowed\n");
  };
  let header_li = ctx
    .head()
    .field_li()
    .map(|(name, val)| HeaderItem::new(name, val))
    .collect();
  let req = WorkerReq {
    method,
    url: build_worker_url(ctx.header("host"), route.sub_path, ctx.query()),
    header_li,
    body: ctx.body().to_vec(),
  };
  let (reply_tx, reply_rx) = oneshot::channel();
  let fetch_req = FetchReq {
    tenant_id: route.tenant_id,
    module: route.module.to_owned(),
    req,
    reply: reply_tx,
  };
  if ctx.state().fetch_tx.send(fetch_req).await.is_err() {
    return Response::text(
      StatusCode::SERVICE_UNAVAILABLE,
      "worker runtime unavailable\n",
    );
  }
  match timeout(ctx.state().fetch_timeout, reply_rx).await {
    Ok(Ok(Ok(res))) => into_hio_response(res),
    Ok(Ok(Err(err))) => error_response(&err),
    Ok(Err(_)) => Response::text(StatusCode::BAD_GATEWAY, "worker channel closed\n"),
    Err(_) => Response::text(StatusCode::GATEWAY_TIMEOUT, "worker fetch timeout\n"),
  }
}

/// Binds the dedicated worker HTTP `fetch` listener on the current core.
///
/// Non-zero ports use `SO_REUSEPORT` via `listen_reused` so every worker core
/// can bind the same port and dispatch directly to its local `WorkerdRuntime`.
pub fn bind_worker_http(
  addr: SocketAddr,
  fetch_tx: FetchTx,
  exec_timeout_ms: u64,
  stop: &Shutdown,
  gate: Option<DrainGate>,
) -> Result<WorkerHttpListener> {
  let srv_cfg = SrvCfg {
    max_head_len: MAX_HTTP_HEAD_LEN,
    max_body_len: MAX_HTTP_BODY_BYTES,
    head_timeout: HTTP_HEAD_TIMEOUT,
    ..SrvCfg::new()
  };
  let local_stop = gate.is_some().then(Shutdown::new);
  let abort_tok = local_stop
    .as_ref()
    .map_or_else(|| stop.abort_token(), Shutdown::abort_token);
  let server = if addr.port() == 0 {
    Server::on(hio::current_net_core(), addr)
      .map_err(|err| Error::Invalid(format!("worker http bind `{addr}` failed: {err}")))?
  } else {
    let listener = listen_reused(addr)
      .map_err(|err| Error::Invalid(format!("worker http bind `{addr}` failed: {err}")))?;
    Server::with_listener(listener)
  }
  .cfg(srv_cfg)
  .with_abort_token(abort_tok);
  let bound_addr = server.local_addr().map_err(Error::Hio)?;
  let fetch_timeout = Duration::from_millis(
    exec_timeout_ms
      .max(1)
      .saturating_add(u64::try_from(FETCH_REPLY_SLACK.as_millis()).unwrap_or(5_000)),
  );

  Ok(WorkerHttpListener {
    addr: bound_addr,
    server,
    state: WorkerHttpState {
      fetch_tx,
      fetch_timeout,
      gate,
    },
    stop: stop.clone(),
    local_stop,
  })
}

/// Binds and spawns the dedicated worker HTTP `fetch` listener on the current core.
pub fn spawn_worker_http(
  addr: SocketAddr,
  fetch_tx: FetchTx,
  exec_timeout_ms: u64,
  stop: &Shutdown,
  gate: Option<DrainGate>,
) -> Result<Option<JoinHandle<Result<()>>>> {
  if gate.as_ref().is_some_and(DrainGate::is_draining) {
    return Ok(None);
  }
  let listener = bind_worker_http(addr, fetch_tx, exec_timeout_ms, stop, gate)?;
  Ok(Some(listener.spawn()))
}
