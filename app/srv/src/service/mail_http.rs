//! Dedicated unauthenticated public HTTP listener serving `/mail/forward/confirm`
//! and `/mail/forward/optout`, strictly isolated from the admin HTTP endpoint (`EM1_10`).

use core::{net::SocketAddr, time::Duration};
use std::{
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_mail_core::MailPlane;
use anydb_mail_server::{
  FORWARD_CONFIRM_PATH, FORWARD_OPTOUT_PATH, ForwardHttpReq, ForwardHttpResp, MailServerConfig,
  dispatch_forward_http,
};
use anydb_net::Shutdown;
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_obj::ObjStore;
use anydb_tenant::TenantPlane;
use hio_exec::{JoinHandle, cold_pin, spawn_local};
use hio_http_base::vocab::StatusCode;
use hio_srv::{Ctx, MethodFilter, Response, Router, Server, SrvCfg};
use sd_reload::DrainGate;

use super::TenantPlaneEmitter;
use crate::error::{Error, Result};

const MAX_HTTP_HEAD_LEN: usize = 8 * 1024;
const MAX_HTTP_BODY_BYTES: usize = 16 * 1024;
const HTTP_HEAD_TIMEOUT: Duration = Duration::from_secs(10);

struct MailHttpState<B: KvStore + CdcSource + Clone, O: ObjStore> {
  plane: MailPlane<B, O>,
  emitter: TenantPlaneEmitter<B>,
  trust_proxy_ip: bool,
  gate: Option<DrainGate>,
}

/// Bound public mail forward verification HTTP listener ready to spawn on core 0.
pub struct MailHttpListener<B: KvStore + CdcSource + Clone + 'static, O: ObjStore + 'static> {
  addr: SocketAddr,
  server: Server<hio::PlatDriver>,
  state: MailHttpState<B, O>,
  stop: Shutdown,
  local_stop: Option<Shutdown>,
}

impl<B: KvStore + CdcSource + Clone + 'static, O: ObjStore + 'static> MailHttpListener<B, O> {
  /// Returns the locally bound socket address.
  #[inline]
  #[must_use]
  pub const fn local_addr(&self) -> SocketAddr {
    self.addr
  }

  /// Spawns the public HTTP accept loop on the current core until `stop` or `drain_gate` fires.
  pub fn spawn(self) -> JoinHandle<Result<()>> {
    let Self {
      addr,
      server,
      state,
      stop,
      local_stop,
    } = self;
    let drain_gate = state.gate.clone();
    // Register ONLY the two unauthenticated public forwarding endpoints so `/metrics`,
    // `/healthz`, `/livez`, and `/api/v1/*` are never reachable on this listener.
    let router = Router::with_state(state)
      .route(FORWARD_CONFIRM_PATH, MethodFilter::Any, handle_forward_http)
      .route(FORWARD_OPTOUT_PATH, MethodFilter::Any, handle_forward_http);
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
        .map_err(|err| Error::Invalid(format!("mail public http `{addr}` serve failed: {err}")));
      if let Some(handle) = gate_watch {
        handle.abort();
      }
      res
    }))
  }
}

fn now_ms() -> u64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map_or(0, |dur| u64::try_from(dur.as_millis()).unwrap_or(u64::MAX))
}

#[inline(never)]
fn into_hio_response(resp: ForwardHttpResp) -> Response {
  let mut out = Response::from_vec(StatusCode::from_u16(resp.status), resp.body)
    .header("content-type", resp.content_type);
  for (name, val) in resp.headers {
    out = out.header(name, val);
  }
  out
}

#[cold]
async fn handle_forward_http<B: KvStore + CdcSource + Clone + 'static, O: ObjStore + 'static>(
  ctx: Ctx<MailHttpState<B, O>>,
) -> Response {
  let _drain_guard = if let Some(gate) = ctx.state().gate.as_ref() {
    let Some(guard) = gate.enter() else {
      return Response::text(StatusCode::SERVICE_UNAVAILABLE, "mail http draining\n");
    };
    Some(guard)
  } else {
    None
  };
  let headers: Vec<(&str, &str)> = ctx.head().field_li().collect();
  let req = ForwardHttpReq {
    method: ctx.method_str(),
    path: ctx.path(),
    query: ctx.query(),
    headers: &headers,
    body: ctx.body(),
    peer_ip: Some(ctx.peer().ip()),
    trust_proxy_ip: ctx.state().trust_proxy_ip,
    now_ms: now_ms(),
  };
  match cold_pin(|| dispatch_forward_http(&ctx.state().plane, &ctx.state().emitter, &req)).await {
    Some(resp) => into_hio_response(resp),
    None => Response::text(StatusCode::NOT_FOUND, "not found\n"),
  }
}

/// Binds the dedicated unauthenticated public HTTP server for `/mail/forward/*`.
pub fn bind_mail_http<B: KvStore + CdcSource + Clone + 'static, O: ObjStore + 'static>(
  addr: SocketAddr,
  backend: B,
  obj: O,
  trust_proxy_ip: bool,
  stop: &Shutdown,
  gate: Option<DrainGate>,
) -> Result<MailHttpListener<B, O>> {
  let tenant = Rc::new(
    TenantPlane::new(backend.clone())
      .map_err(|err| Error::Invalid(format!("mail http tenant plane init failed: {err}")))?,
  );
  let plane = MailPlane::new(backend, obj)
    .map_err(|err| Error::Invalid(format!("mail http plane init failed: {err}")))?;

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
  let server = Server::on(hio::current_net_core(), addr)
    .map_err(|err| Error::Invalid(format!("mail public http bind `{addr}` failed: {err}")))?
    .cfg(srv_cfg)
    .with_abort_token(abort_tok);
  let bound_addr = server.local_addr().map_err(Error::Hio)?;

  Ok(MailHttpListener {
    addr: bound_addr,
    server,
    state: MailHttpState {
      plane,
      emitter: TenantPlaneEmitter(tenant),
      trust_proxy_ip,
      gate,
    },
    stop: stop.clone(),
    local_stop,
  })
}

/// Spawns the dedicated public `/mail/forward/*` HTTP listener once on core 0 when configured.
pub fn spawn_mail_http_for_core<B: KvStore + CdcSource + Clone + 'static, O: ObjStore + 'static>(
  backend: B,
  obj: O,
  stop: &Shutdown,
  mail_cfg: &MailServerConfig,
  core_id: u32,
  gate: Option<DrainGate>,
) -> Result<Option<JoinHandle<Result<()>>>> {
  if core_id != 0 {
    return Ok(None);
  }
  let Some(addr) = mail_cfg.forward_http_listen else {
    return Ok(None);
  };
  if gate.as_ref().is_some_and(DrainGate::is_draining) {
    return Ok(None);
  }
  let listener = bind_mail_http(
    addr,
    backend,
    obj,
    mail_cfg.forward_http_trust_proxy,
    stop,
    gate,
  )?;
  Ok(Some(listener.spawn()))
}
