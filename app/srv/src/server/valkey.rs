//! Valkey listener assembly for one worker core.
//!
//! Each enabled listener binds its configured address and runs the generic
//! [`CoreServer`] over [`ValkeyServer`]. A plaintext listener carries an
//! immediate TLS acceptor only when the daemon enables TLS and supplies both
//! the certificate and the key; Valkey has no in-band TLS upgrade frame, so a
//! listener is either plain or encrypted for its whole lifetime.

use std::{cell::RefCell, env::var, net::SocketAddr, rc::Rc};

use anydb_net::{CoreServer, NetListener, Shutdown, TlsAcceptorSlot, TlsMode};
#[cfg(feature = "mock")]
use anydb_valkey_server::SharedMockValkey;
use anydb_valkey_server::{ActiveSessionTable, ValkeyAuth, ValkeyServer, core_cfg};
use hio::{JoinHandle, net::current_net_core, spawn_local};

use super::tls_acceptor;
use crate::{
  config::{DaemonCfg, EngineCfg},
  error::{Error, Result},
  net_tune::listener_cfg,
};

/// Resident tenants one worker core keeps for Valkey logins.
const AUTH_TENANT_CAP: usize = 64;
/// Default tenant seeded for standalone Valkey listeners.
const DEFAULT_VK_TENANT: &str = "anydb";

/// One spawned Valkey listener task.
type Handle = JoinHandle<Result<()>>;

/// Process-local shared mock cluster so all worker cores on the reactor share one Valkey store.
#[cfg(feature = "mock")]
fn shared_mock_valkey() -> SharedMockValkey {
  thread_local! {
    static MOCK_VALKEY: RefCell<Option<SharedMockValkey>> = const { RefCell::new(None) };
  }
  MOCK_VALKEY.with(|slot| {
    slot
      .borrow_mut()
      .get_or_insert_with(SharedMockValkey::new)
      .clone()
  })
}

type ValkeyRuntimeState = (Rc<ValkeyAuth>, Rc<ActiveSessionTable>);

/// Process-local shared auth plane & active-session registry for sibling worker cores.
fn shared_valkey_runtime(cfg: &DaemonCfg) -> Result<ValkeyRuntimeState> {
  thread_local! {
    static VK_RUNTIME: RefCell<Option<ValkeyRuntimeState>> = const { RefCell::new(None) };
  }
  if let Some(existing) = VK_RUNTIME.with(|slot| slot.borrow().clone()) {
    return Ok(existing);
  }
  let _ = cfg;
  let passwd = var("ANYDB_VALKEY_PASSWORD").ok();
  let auth = ValkeyAuth::local_default(AUTH_TENANT_CAP, DEFAULT_VK_TENANT, passwd.as_deref())
    .map_err(|err| Error::Server(err.to_string()))?;
  let pair = (Rc::new(auth), Rc::new(ActiveSessionTable::new()));
  VK_RUNTIME.with(|slot| {
    *slot.borrow_mut() = Some(pair.clone());
  });
  Ok(pair)
}

/// Binds the plaintext and TLS listeners of the Valkey engine.
pub(crate) fn spawn_listener_li(
  cfg: &DaemonCfg,
  engine_cfg: &EngineCfg,
  tls_slot: &mut Option<TlsAcceptorSlot>,
  stop: &Shutdown,
) -> Result<Vec<Handle>> {
  let mut handle_li = Vec::new();
  let node_id = u64::from(cfg.engine.node_id.unwrap_or(0));
  let plain_server = if cfg.engine.tls_mode == TlsMode::Require
    && cfg.engine.tls_cert.is_some()
    && cfg.engine.tls_key.is_some()
  {
    let slot = tls_acceptor(cfg, tls_slot)?;
    build_server(cfg, node_id)?.with_tls(slot)
  } else {
    build_server(cfg, node_id)?
  };
  handle_li.push(spawn_listener(engine_cfg.plain_listen, plain_server, stop)?);
  if let Some(addr) = engine_cfg.tls_listen {
    let slot = tls_acceptor(cfg, tls_slot)?;
    handle_li.push(spawn_listener(
      addr,
      build_server(cfg, node_id)?.with_tls(slot),
      stop,
    )?);
  }
  Ok(handle_li)
}

/// Builds one Valkey server with its own per-core auth plane and attached storage backend.
fn build_server(cfg: &DaemonCfg, node_id: u64) -> Result<ValkeyServer> {
  let (auth, active) = shared_valkey_runtime(cfg)?;
  let server = ValkeyServer::from_shared(auth)
    .with_shared_active_table(active)
    .with_node_id(node_id);
  #[cfg(feature = "mock")]
  let server = if cfg.engine.pd_endpoint_li.is_empty() {
    let mock = shared_mock_valkey();
    let prefix = if cfg.engine.keyspace.is_empty() {
      DEFAULT_VK_TENANT
    } else {
      cfg.engine.keyspace.as_str()
    };
    server.with_shared_mock(&mock, prefix)
  } else {
    server
  };
  #[cfg(not(feature = "mock"))]
  let _ = cfg;
  Ok(server)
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
