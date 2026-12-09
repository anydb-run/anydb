//! MariaDB listener assembly for one worker core.
//!
//! Each enabled listener binds its configured address and runs the generic
//! [`CoreServer`] over [`MariaDbServer`]. The TLS listener completes the
//! handshake before the MariaDB handshake, while the plaintext listener
//! accepts an explicit `SslRequest` upgrade whenever certificate material is
//! configured.

use std::net::SocketAddr;
#[cfg(feature = "mock")]
use std::rc::Rc;

#[cfg(feature = "mock")]
use anydb_mariadb_server::MariaDbAuth;
#[cfg(feature = "mock")]
use anydb_mariadb_server::engine::MariaDbEngine;
use anydb_mariadb_server::{MariaDbServer, core_cfg};
use anydb_net::{CoreServer, NetListener, Shutdown, TlsAcceptorSlot, TlsMode};
#[cfg(feature = "mock")]
use anydb_tenant::TiKvTenantStore;
use hio::{JoinHandle, net::current_net_core, spawn_local};

use super::tls_acceptor;
use crate::{
  config::{DaemonCfg, EngineCfg},
  error::{Error, Result},
  net_tune::listener_cfg,
};

/// Resident tenants one worker core keeps for MariaDB logins.
#[cfg(feature = "mock")]
const AUTH_TENANT_CAP: usize = 64;

/// One spawned MariaDB listener task.
type Handle = JoinHandle<Result<()>>;

/// Binds the plaintext and TLS listeners of the MariaDB engine.
pub(crate) fn spawn_listener_li(
  cfg: &DaemonCfg,
  engine_cfg: &EngineCfg,
  tls_slot: &mut Option<TlsAcceptorSlot>,
  stop: &Shutdown,
) -> Result<Vec<Handle>> {
  let mut handle_li = Vec::new();
  let node_id = u64::from(cfg.engine.node_id.unwrap_or(0));
  // The plaintext listener upgrades on an explicit `SslRequest` whenever TLS
  // is enabled and certificate material is present, so clients can request TLS
  // on the plain port.
  let plain_server = if cfg.engine.tls_mode != TlsMode::Disabled
    && cfg.engine.tls_cert.is_some()
    && cfg.engine.tls_key.is_some()
  {
    let slot = tls_acceptor(cfg, tls_slot)?;
    build_server(None, node_id)?.with_tls(slot, false)
  } else {
    build_server(None, node_id)?
  };
  handle_li.push(spawn_listener(engine_cfg.plain_listen, plain_server, stop)?);
  if let Some(addr) = engine_cfg.tls_listen {
    let slot = tls_acceptor(cfg, tls_slot)?;
    handle_li.push(spawn_listener(
      addr,
      build_server(Some(slot), node_id)?,
      stop,
    )?);
  }
  Ok(handle_li)
}

/// Builds one MariaDB server with its own per-core auth plane.
#[cfg(feature = "mock")]
fn build_server(tls: Option<TlsAcceptorSlot>, node_id: u64) -> Result<MariaDbServer> {
  let engine = Rc::new(
    MariaDbEngine::try_new()
      .ok_or_else(|| Error::Invalid(String::from("MariaDB storage engine is unavailable")))?,
  );
  let store = TiKvTenantStore::new(engine.backend().clone());
  let auth = MariaDbAuth::with_tikv_store(AUTH_TENANT_CAP, store)
    .map_err(|err| Error::Server(err.to_string()))?;
  let server = MariaDbServer::new(auth)
    .with_engine(engine)
    .with_node_id(node_id);
  Ok(match tls {
    Some(slot) => server.with_tls(slot, true),
    None => server,
  })
}

/// Rejects a MariaDB listener when the storage engine is not compiled in.
#[cfg(not(feature = "mock"))]
fn build_server(_tls: Option<TlsAcceptorSlot>, _node_id: u64) -> Result<MariaDbServer> {
  Err(Error::Invalid(String::from(
    "MariaDB requires the mock feature in this build",
  )))
}

/// Serves one bound MariaDB listener until shutdown.
fn spawn_listener(addr: SocketAddr, server: MariaDbServer, stop: &Shutdown) -> Result<Handle> {
  let core = current_net_core();
  let listener = NetListener::bind_tcp(core, addr, listener_cfg()).map_err(Error::Net)?;
  let worker_stop = stop.clone();
  let hook = server.hook();
  Ok(spawn_local(async move {
    let mut core = CoreServer::with_hook(listener, server, hook, core_cfg(), worker_stop.clone())
      .map_err(Error::Net)?;
    let result = core.run().await.map_err(Error::Net);
    if result.is_err() {
      worker_stop.trigger();
    }
    result
  }))
}
