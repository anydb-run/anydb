//! MariaDB listener assembly for one worker core.
//!
//! Each enabled listener binds its configured address and runs the generic
//! [`CoreServer`] over [`MariaDbServer`]. The TLS listener completes the
//! handshake before the MariaDB handshake, while the plaintext listener
//! accepts an explicit `SslRequest` upgrade whenever certificate material is
//! configured.

#[cfg(feature = "mock")]
use std::{cell::RefCell, net::SocketAddr, rc::Rc};

#[cfg(feature = "mock")]
use anydb_base::EngineKind;
#[cfg(feature = "mock")]
use anydb_mariadb_server::{MariaDbAuth, engine::MariaDbEngine};
#[cfg(feature = "mock")]
use anydb_mariadb_server::{MariaDbServer, core_cfg};
#[cfg(feature = "mock")]
use anydb_net::{
  CoreServer, CoreStat as ServerStat, NetListener, Shutdown, TlsAcceptorSlot, TlsMode,
};
#[cfg(feature = "mock")]
use anydb_tenant::TiKvTenantStore;
#[cfg(feature = "mock")]
use hio::{net::current_net_core, spawn_local};

use super::ModuleCtx;
#[cfg(feature = "mock")]
use super::{lease_core_id, tls_acceptor};
#[cfg(feature = "mock")]
use crate::net_tune::listener_cfg;
#[cfg(feature = "mock")]
use crate::server::lease::spawn_lease_renew_task;
use crate::{
  error::{Error, Result},
  server::bootstrap::ListenerHandle,
};

/// Resident tenants one worker core keeps for MariaDB logins.
#[cfg(feature = "mock")]
const AUTH_TENANT_CAP: usize = 64;

/// One spawned MariaDB listener task.
type Handle = ListenerHandle;

/// Binds the plaintext and TLS listeners of the MariaDB engine.
#[cfg(feature = "mock")]
pub(crate) fn spawn_listener_li(ctx: ModuleCtx<'_>) -> Result<Vec<Handle>> {
  let ModuleCtx {
    cfg,
    engine_cfg,
    scope,
    cluster_node_id,
    core_id,
    stop,
    stat_li,
  } = ctx;
  let mut handle_li = Vec::new();
  let node_id = u64::from(cluster_node_id);
  let engine = Rc::new(
    MariaDbEngine::try_new()
      .ok_or_else(|| Error::Invalid(String::from("MariaDB storage engine is unavailable")))?,
  );
  let store = TiKvTenantStore::new(engine.backend().clone());
  let lease_slot = lease_core_id(core_id, EngineKind::MariaDb)?;
  let auth = Rc::new(
    MariaDbAuth::with_tikv_node(AUTH_TENANT_CAP, store, cluster_node_id, lease_slot)
      .map_err(|err| Error::Server(err.to_string()))?,
  );
  spawn_lease_renew_task(Rc::clone(&auth), "mariadb", stop);
  // The plaintext listener upgrades on an explicit `SslRequest` whenever TLS
  // is enabled and certificate material is present, so clients can request TLS
  // on the plain port.
  let plain_server = if cfg.engine.tls_mode != TlsMode::Disabled
    && cfg.engine.tls_cert.is_some()
    && cfg.engine.tls_key.is_some()
  {
    let slot = tls_acceptor(cfg, scope)?;
    build_server(Some((slot, false)), node_id, &engine, &auth)
  } else {
    build_server(None, node_id, &engine, &auth)
  };
  handle_li.push(spawn_listener(
    engine_cfg.plain_listen,
    plain_server,
    stop,
    stat_li,
  )?);
  if let Some(addr) = engine_cfg.tls_listen {
    let slot = tls_acceptor(cfg, scope)?;
    handle_li.push(spawn_listener(
      addr,
      build_server(Some((slot, true)), node_id, &engine, &auth),
      stop,
      stat_li,
    )?);
  }
  Ok(handle_li)
}

/// Rejects a MariaDB listener when the storage engine is not compiled in.
#[cfg(not(feature = "mock"))]
pub(crate) fn spawn_listener_li(ctx: ModuleCtx<'_>) -> Result<Vec<Handle>> {
  // Every field is consumed so the shared context stays live in this build.
  let _ = (
    ctx.cfg,
    ctx.engine_cfg,
    ctx.scope,
    ctx.cluster_node_id,
    ctx.core_id,
    ctx.stop,
    ctx.stat_li,
  );
  Err(Error::Invalid(String::from(
    "MariaDB requires the mock feature in this build",
  )))
}

/// Builds one MariaDB server sharing the core-local engine and auth plane.
#[cfg(feature = "mock")]
fn build_server(
  tls: Option<(TlsAcceptorSlot, bool)>,
  node_id: u64,
  engine: &Rc<MariaDbEngine>,
  auth: &Rc<MariaDbAuth>,
) -> MariaDbServer {
  let server = MariaDbServer::from_shared(Rc::clone(auth))
    .with_engine(Rc::clone(engine))
    .with_node_id(node_id);
  match tls {
    Some((slot, immediate)) => server.with_tls(slot, immediate),
    None => server,
  }
}

/// Serves one bound MariaDB listener until shutdown.
#[cfg(feature = "mock")]
fn spawn_listener(
  addr: SocketAddr,
  server: MariaDbServer,
  stop: &Shutdown,
  stat_li: &Rc<RefCell<Vec<ServerStat>>>,
) -> Result<Handle> {
  let core = current_net_core();
  let listener = NetListener::bind_tcp(core, addr, listener_cfg()).map_err(Error::Net)?;
  let worker_stop = stop.clone();
  let hook = server.hook();
  let mut core = CoreServer::with_hook(listener, server, hook, core_cfg(), worker_stop.clone())
    .map_err(Error::Net)?;
  stat_li.borrow_mut().push(core.stat());
  Ok(spawn_local(async move {
    let result = core.run().await.map_err(Error::Net);
    if result.is_err() {
      worker_stop.trigger();
    }
    result
  }))
}
