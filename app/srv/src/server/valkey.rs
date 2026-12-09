//! Valkey listener assembly for one worker core.
//!
//! Each enabled listener binds its configured address and runs the generic
//! [`CoreServer`] over [`ValkeyServer`]. A plaintext listener carries an
//! immediate TLS acceptor only when the daemon enables TLS and supplies both
//! the certificate and the key; Valkey has no in-band TLS upgrade frame, so a
//! listener is either plain or encrypted for its whole lifetime.

use std::{cell::RefCell, env::var, net::SocketAddr, rc::Rc};

use anydb::GrpcCompression;
use anydb_base::KeyspaceId;
use anydb_kv::KvBackend;
use anydb_net::{CoreServer, NetListener, Shutdown, TlsAcceptorSlot, TlsMode};
use anydb_tenant::TiKvTenantStore;
#[cfg(feature = "mock")]
use anydb_valkey_server::SharedMockValkey;
use anydb_valkey_server::{
  ActiveSessionTable, TiKvClient, ValkeyAuth, ValkeyServer, ValkeyTenantStore, ValkeyTikvCfg,
  connect_tikv, core_cfg,
};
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

/// Core-local (thread-local) shared mock cluster handle for this worker core.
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
type ValkeyTikvHandle = (TiKvClient, KeyspaceId, String);

/// Core-local (thread-local) shared auth plane and active-session registry for sibling listeners.
async fn shared_valkey_runtime(cfg: &DaemonCfg) -> Result<ValkeyRuntimeState> {
  thread_local! {
    static VK_RUNTIME: RefCell<Option<ValkeyRuntimeState>> = const { RefCell::new(None) };
  }
  if let Some(existing) = VK_RUNTIME.with(|slot| slot.borrow().clone()) {
    return Ok(existing);
  }
  let passwd = var("ANYDB_VALKEY_PASSWORD").ok();
  let store = valkey_tenant_store(cfg).await?;
  let auth =
    ValkeyAuth::with_tikv_default(AUTH_TENANT_CAP, store, DEFAULT_VK_TENANT, passwd.as_deref())
      .map_err(|err| Error::Server(err.to_string()))?;
  let pair = (Rc::new(auth), Rc::new(ActiveSessionTable::new()));
  VK_RUNTIME.with(|slot| {
    *slot.borrow_mut() = Some(pair.clone());
  });
  Ok(pair)
}

/// Builds the tenant control-plane store over the configured backend.
async fn valkey_tenant_store(cfg: &DaemonCfg) -> Result<ValkeyTenantStore> {
  if let Some(tikv_cfg) = tikv_cfg_of(cfg) {
    let (client, _keyspace_id, _prefix) = shared_tikv_valkey(&tikv_cfg).await?;
    return Ok(TiKvTenantStore::new(KvBackend::TiKv(client)));
  }
  #[cfg(feature = "mock")]
  {
    let prefix = if cfg.engine.keyspace.is_empty() {
      DEFAULT_VK_TENANT
    } else {
      cfg.engine.keyspace.as_str()
    };
    Ok(shared_mock_valkey().tenant_store(prefix))
  }
  #[cfg(not(feature = "mock"))]
  {
    Err(Error::Invalid(String::from(
      "pd_endpoint_li must not be empty",
    )))
  }
}

/// Core-local (thread-local) shared TiKV client and resolved Valkey keyspace.
async fn shared_tikv_valkey(cfg: &ValkeyTikvCfg) -> Result<ValkeyTikvHandle> {
  thread_local! {
    static VK_TIKV: RefCell<Option<ValkeyTikvHandle>> = const { RefCell::new(None) };
  }
  if let Some(existing) = VK_TIKV.with(|slot| slot.borrow().clone()) {
    return Ok(existing);
  }
  let handle = connect_tikv(cfg)
    .await
    .map_err(|err| Error::Server(err.to_string()))?;
  let out = VK_TIKV.with(|slot| {
    let mut guard = slot.borrow_mut();
    guard.get_or_insert_with(|| handle).clone()
  });
  Ok(out)
}

/// Builds the Valkey PD/TiKV connection config when `pd_endpoint_li` is non-empty.
fn tikv_cfg_of(cfg: &DaemonCfg) -> Option<ValkeyTikvCfg> {
  if cfg.engine.pd_endpoint_li.is_empty() {
    return None;
  }
  Some(ValkeyTikvCfg {
    pd_endpoint_li: cfg.engine.pd_endpoint_li.clone(),
    keyspace: cfg.engine.keyspace.clone(),
    keyspace_id: cfg.engine.keyspace_id,
    auto_create_keyspace: cfg.engine.auto_create_keyspace,
    grpc_gzip: cfg.engine.grpc_compression.mode == GrpcCompression::Gzip,
    grpc_gzip_level: cfg.engine.grpc_compression.gzip_level,
    grpc_compress_min_byte: cfg.engine.grpc_compression.compress_min_byte,
    grpc_max_decode_byte: cfg.engine.grpc_compression.max_decode_byte,
    grpc_accept_encoding: cfg.engine.grpc_compression.accept_encoding,
  })
}

/// Binds the plaintext and TLS listeners of the Valkey engine.
pub(crate) async fn spawn_listener_li(
  cfg: &DaemonCfg,
  engine_cfg: &EngineCfg,
  tls_slot: &mut Option<TlsAcceptorSlot>,
  stop: &Shutdown,
) -> Result<Vec<Handle>> {
  let mut handle_li = Vec::new();
  let node_id = u64::from(cfg.engine.node_id.unwrap_or(0));
  let tikv_cfg = tikv_cfg_of(cfg);
  let plain_server = if cfg.engine.tls_mode == TlsMode::Require
    && cfg.engine.tls_cert.is_some()
    && cfg.engine.tls_key.is_some()
  {
    let slot = tls_acceptor(cfg, tls_slot)?;
    build_server(cfg, node_id).await?.with_tls(slot)
  } else {
    build_server(cfg, node_id).await?
  };
  handle_li.push(spawn_listener(
    engine_cfg.plain_listen,
    plain_server,
    tikv_cfg.clone(),
    stop,
  )?);
  if let Some(addr) = engine_cfg.tls_listen {
    let slot = tls_acceptor(cfg, tls_slot)?;
    handle_li.push(spawn_listener(
      addr,
      build_server(cfg, node_id).await?.with_tls(slot),
      tikv_cfg,
      stop,
    )?);
  }
  Ok(handle_li)
}

/// Builds one Valkey server with its core-local auth plane and mock backend when enabled.
async fn build_server(cfg: &DaemonCfg, node_id: u64) -> Result<ValkeyServer> {
  let (auth, active) = shared_valkey_runtime(cfg).await?;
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
fn spawn_listener(
  addr: SocketAddr,
  mut server: ValkeyServer,
  tikv_cfg: Option<ValkeyTikvCfg>,
  stop: &Shutdown,
) -> Result<Handle> {
  let core = current_net_core();
  let listener = NetListener::bind_tcp(core, addr, listener_cfg()).map_err(Error::Net)?;
  let worker_stop = stop.clone();
  Ok(spawn_local(async move {
    if let Some(cfg) = tikv_cfg {
      let (client, keyspace_id, prefix) = match shared_tikv_valkey(&cfg).await {
        Ok(handle) => handle,
        Err(err) => {
          worker_stop.trigger();
          return Err(err);
        }
      };
      server = server.with_tikv_prefix(client, keyspace_id, &prefix);
    }
    let hook = server.hook();
    let mut core = CoreServer::with_hook(listener, server, hook, core_cfg(), worker_stop.clone())
      .map_err(Error::Net)?;
    let result = core.run().await.map_err(Error::Net);
    if result.is_err() {
      worker_stop.trigger();
    }
    result
  }))
}
