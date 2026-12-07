//! Valkey listener assembly for one worker core.
//!
//! Each enabled listener binds its configured address and runs the generic
//! [`CoreServer`] over [`ValkeyServer`]. A plaintext listener carries an
//! immediate TLS acceptor only when the daemon enables TLS and supplies both
//! the certificate and the key; Valkey has no in-band TLS upgrade frame, so a
//! listener is either plain or encrypted for its whole lifetime.

use std::net::SocketAddr;

use anydb_net::{CoreServer, NetListener, Shutdown, TlsAcceptorSlot, TlsMode};
use anydb_valkey_server::{ValkeyAuth, ValkeyServer, core_cfg};
use hio::{JoinHandle, net::current_net_core, spawn_local};

use super::tls_acceptor;
use crate::{
  config::{DaemonCfg, EngineCfg},
  error::{Error, Result},
  net_tune::listener_cfg,
};

/// Resident tenants one worker core keeps for Valkey logins.
const AUTH_TENANT_CAP: usize = 64;

/// One spawned Valkey listener task.
type Handle = JoinHandle<Result<()>>;

/// Binds the plaintext and TLS listeners of the Valkey engine.
pub(crate) fn spawn_listener_li(
  cfg: &DaemonCfg,
  engine_cfg: &EngineCfg,
  tls_slot: &mut Option<TlsAcceptorSlot>,
  stop: &Shutdown,
) -> Result<Vec<Handle>> {
  let mut handle_li = Vec::new();
  let node_id = u64::from(cfg.engine.node_id.unwrap_or(0));
  let plain_server = if cfg.engine.tls_mode != TlsMode::Disabled
    && cfg.engine.tls_cert.is_some()
    && cfg.engine.tls_key.is_some()
  {
    let slot = tls_acceptor(cfg, tls_slot)?;
    build_server(node_id)?.with_tls(slot)
  } else {
    build_server(node_id)?
  };
  handle_li.push(spawn_listener(engine_cfg.plain_listen, plain_server, stop)?);
  if let Some(addr) = engine_cfg.tls_listen {
    let slot = tls_acceptor(cfg, tls_slot)?;
    handle_li.push(spawn_listener(
      addr,
      build_server(node_id)?.with_tls(slot),
      stop,
    )?);
  }
  Ok(handle_li)
}

/// Builds one Valkey server with its own per-core auth plane.
fn build_server(node_id: u64) -> Result<ValkeyServer> {
  let auth = ValkeyAuth::local(AUTH_TENANT_CAP).map_err(|err| Error::Server(err.to_string()))?;
  Ok(ValkeyServer::with_auth(auth).with_node_id(node_id))
}

/// Serves one bound Valkey listener until shutdown.
fn spawn_listener(addr: SocketAddr, server: ValkeyServer, stop: &Shutdown) -> Result<Handle> {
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
