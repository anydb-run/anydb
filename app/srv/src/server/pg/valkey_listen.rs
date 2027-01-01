//! Valkey listener startup sharing the worker core's tenant plane and backend.

use std::rc::Rc;

use anydb_net::Shutdown;
use anydb_pg_engine::EngineCtx;
use anydb_spi_kv::KvStore;
use anydb_spi_type::EngineId;
use anydb_tenant::TenantPlane;
use anydb_valkey_engine::wire;
use hio::{
  PlatDriver, current_net_core,
  tcp::{TcpStream, listen_reused},
};
use hio_conn::{IoStream, NetConn, TlsMode};
use hio_exec::{cold_pin, try_spawn_local_in};

use super::super::{
  sched::{BACKGROUND_GROUP, OLTP_GROUP},
  valkey,
};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  server::bootstrap::ListenerHandle,
};

/// Startup error when a dedicated Valkey TLS listener has disabled TLS mode.
const TLS_MODE_ERR: &str = "Valkey TLS listener requires tls_mode allow or require";
/// Startup error when required Valkey TLS material is incomplete.
const TLS_MATERIAL_ERR: &str = "Valkey TLS needs cert and key";

/// Starts the Valkey replication followers and listeners of one worker core.
///
/// Disabled Valkey configuration returns an empty handle list. A dedicated
/// TLS listener rejects disabled or incomplete TLS configuration before any
/// socket is bound.
#[inline(never)]
pub(super) async fn spawn<B>(
  cfg: &DaemonCfg,
  engine: &Rc<EngineCtx<B, TenantPlane<B>>>,
  is_first: bool,
  worker_core: u32,
  stop: &Shutdown,
) -> Result<Vec<ListenerHandle>>
where
  B: KvStore + Clone + 'static,
{
  let Some(vk) = cfg.engine_cfg(EngineId::VALKEY).filter(|cfg| cfg.enabled) else {
    return Ok(Vec::new());
  };
  let mut handle_li = Vec::new();
  if is_first {
    for &(tenant, addr) in &cfg.dir_services.valkey_source_li {
      let args = valkey::FollowArgs {
        plane: Rc::clone(engine.tenant_plane()),
        kv: engine.kv_backend(),
        id: tenant,
        node_id: u64::from(engine.node_id_wire()),
        allowed: addr,
        local: vk.plain_listen,
        stop: stop.clone(),
      };
      let handle = try_spawn_local_in(BACKGROUND_GROUP, cold_pin(move || valkey::follow(args)))
        .map_err(|e| Error::Server(e.to_string()))?;
      handle_li.push(handle);
    }
  }
  let (mode, cert, key) = super::tls_policy(cfg.dir_services.valkey_tls.as_ref(), cfg);
  let tls_listen = vk.tls_listen.is_some();
  if tls_listen && mode == TlsMode::Disabled {
    return Err(Error::Server(String::from(TLS_MODE_ERR)));
  }
  let material = cert.zip(key);
  // Only a dedicated TLS listener loads certificates and arms SIGHUP reload.
  let slot = match (tls_listen, mode == TlsMode::Require, material) {
    (true, _, Some((cert, key))) => Some(super::tls_slot(cert, key, Vec::new())?),
    (false, require, material) if !require || material.is_some() => None,
    _ => return Err(Error::Server(String::from(TLS_MATERIAL_ERR))),
  };
  let accept = wire::Upgrade(async move |stream: TcpStream, tls: bool| {
    if !tls {
      return Ok(IoStream::Tcp(stream));
    }
    let slot = slot.clone();
    let pool = current_net_core().shared_pool();
    let conn = NetConn::new(None, IoStream::Tcp(stream), pool);
    let slot = slot.ok_or_else(|| String::from("missing Valkey TLS certificate"))?;
    let conn = conn.upgrade_tls(&slot).await.map_err(|e| e.to_string())?;
    Ok(conn.io)
  });
  let plain = listen_reused(vk.plain_listen).map_err(|e| Error::Server(e.to_string()))?;
  let tls = vk
    .tls_listen
    .map(|addr| listen_reused(addr).map_err(|e| Error::Server(e.to_string())))
    .transpose()?;
  let listeners = wire::Listeners::new(plain, tls, mode == TlsMode::Require, accept);
  let plane = Rc::clone(engine.tenant_plane());
  let kv = engine.kv_backend();
  let sys_kv = engine.sys_kv_backend();
  let serve_cfg = wire::ServeCfg::new(
    u64::from(engine.node_id_wire()),
    cfg.engine.shared.usage_flush_interval_ms,
  )
  .with_core(worker_core);
  let abort = stop.abort_token();
  let task_stop = stop.clone();
  let handle = try_spawn_local_in(
    OLTP_GROUP,
    cold_pin(move || async move {
      let result = cold_pin(move || {
        wire::serve_listeners::<_, _, _, IoStream<PlatDriver>>(
          listeners, plane, kv, sys_kv, serve_cfg, abort,
        )
      })
      .await
      .map_err(Error::Server);
      if result.is_err() {
        task_stop.trigger();
      }
      result
    }),
  )
  .map_err(|e| Error::Server(e.to_string()))?;
  handle_li.push(handle);
  Ok(handle_li)
}
