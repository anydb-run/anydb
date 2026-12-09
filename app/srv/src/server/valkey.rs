//! Valkey listener assembly for one worker core.
//!
//! Each enabled listener binds its configured address and runs the generic
//! [`CoreServer`] over [`ValkeyServer`]. A plaintext listener carries an
//! immediate TLS acceptor only when the daemon enables TLS and supplies both
//! the certificate and the key; Valkey has no in-band TLS upgrade frame, so a
//! listener is either plain or encrypted for its whole lifetime.

#[cfg(feature = "mock")]
use std::env::var;
use std::{
  cell::RefCell,
  net::SocketAddr,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb::GrpcCompression;
use anydb_base::{EngineKind, TimeoutBudget};
use anydb_kv::KvBackend;
use anydb_net::{CoreServer, NetListener, Shutdown, TlsAcceptorSlot, TlsMode};
use anydb_tenant::{LEASE_RENEW_MARGIN_MS, TiKvTenantStore};
#[cfg(feature = "mock")]
use anydb_valkey_server::SharedMockValkey;
use anydb_valkey_server::{
  ActiveSessionTable, ValkeyAuth, ValkeyServer, ValkeyTenantStore, ValkeyTikvCfg, ValkeyTikvConn,
  connect_tikv, core_cfg,
};
use hio::{JoinHandle, net::current_net_core, select, spawn_local, sync::AbortSource, time::sleep};

use super::{lease_core_id, tls_acceptor};
use crate::{
  config::{DaemonCfg, EngineCfg},
  error::{Error, Result},
  net_tune::listener_cfg,
};

/// Resident tenants one worker core keeps for Valkey logins.
const AUTH_TENANT_CAP: usize = 64;
/// Default tenant seeded for standalone Valkey listeners.
#[cfg(feature = "mock")]
const DEFAULT_VK_TENANT: &str = "anydb";
/// Interval between durable connection lease renewals.
const LEASE_RENEW_STEP: Duration = Duration::from_millis(LEASE_RENEW_MARGIN_MS / 2);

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

/// Core-local (thread-local) shared auth plane and active-session registry for sibling listeners.
///
/// The lease task is started only while the runtime is first installed, so a
/// single-threaded daemon with several worker cores never derives duplicate
/// renewals over the same shared auth plane.
async fn shared_valkey_runtime(
  cfg: &DaemonCfg,
  cluster_node_id: u32,
  lease_slot: u32,
  stop: &Shutdown,
) -> Result<ValkeyRuntimeState> {
  thread_local! {
    static VK_RUNTIME: RefCell<Option<ValkeyRuntimeState>> = const { RefCell::new(None) };
  }
  if let Some(existing) = VK_RUNTIME.with(|slot| slot.borrow().clone()) {
    return Ok(existing);
  }
  let store = valkey_tenant_store(cfg).await?;
  #[cfg(feature = "mock")]
  let auth = if cfg.engine.pd_endpoint_li.is_empty() {
    let passwd = var("ANYDB_VALKEY_PASSWORD").ok();
    ValkeyAuth::with_tikv_default(
      AUTH_TENANT_CAP,
      store,
      DEFAULT_VK_TENANT,
      passwd.as_deref(),
      cluster_node_id,
      lease_slot,
    )
  } else {
    ValkeyAuth::with_tikv_node(AUTH_TENANT_CAP, store, cluster_node_id, lease_slot)
  };
  #[cfg(not(feature = "mock"))]
  let auth = ValkeyAuth::with_tikv_node(AUTH_TENANT_CAP, store, cluster_node_id, lease_slot);
  let auth = auth.map_err(|err| Error::Server(err.to_string()))?;
  let pair = (Rc::new(auth), Rc::new(ActiveSessionTable::new()));
  spawn_lease_task(Rc::clone(&pair.0), stop);
  VK_RUNTIME.with(|slot| {
    *slot.borrow_mut() = Some(pair.clone());
  });
  Ok(pair)
}

/// Builds the tenant control-plane store over the configured backend.
async fn valkey_tenant_store(cfg: &DaemonCfg) -> Result<ValkeyTenantStore> {
  if let Some(tikv_cfg) = tikv_cfg_of(cfg) {
    let conn = shared_tikv_valkey(&tikv_cfg).await?;
    return Ok(TiKvTenantStore::new(KvBackend::TiKv(conn.sys_client)));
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

/// Core-local (thread-local) shared control-plane and data-plane clients.
async fn shared_tikv_valkey(cfg: &ValkeyTikvCfg) -> Result<ValkeyTikvConn> {
  thread_local! {
    static VK_TIKV: RefCell<Option<ValkeyTikvConn>> = const { RefCell::new(None) };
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

/// Renews active quota slices and expires disconnect-grace rows of one core.
fn spawn_lease_task(auth: Rc<ValkeyAuth>, stop: &Shutdown) {
  let abort_src = AbortSource::new();
  let abort_tok = abort_src.token();
  let renew_stop = stop.clone();
  spawn_local(async move {
    select(
      async {
        loop {
          sleep(LEASE_RENEW_STEP).await;
          let budget = TimeoutBudget::new(Some(Instant::now() + LEASE_RENEW_STEP), None, None);
          if auth.plane().active_lease_cnt() > 0
            && let Err(err) = auth.plane().renew_active_lease_li(budget, &abort_tok).await
          {
            log::debug!("anydbd: valkey connection lease renewal failed: {err}");
          }
          // Expire slices kept for the disconnect grace even when no active
          // lease remains, so an idle core returns its quota instead of pinning it.
          if let Err(err) = auth
            .plane()
            .flush_disconnect_grace(budget, &abort_tok)
            .await
          {
            log::debug!("anydbd: valkey disconnect grace flush failed: {err}");
          }
        }
      },
      async {
        renew_stop.wait().await;
        abort_src.abort();
      },
    )
    .await;
  });
}

/// Binds the plaintext and TLS listeners of the Valkey engine.
pub(crate) async fn spawn_listener_li(
  cfg: &DaemonCfg,
  engine_cfg: &EngineCfg,
  tls_slot: &mut Option<TlsAcceptorSlot>,
  cluster_node_id: u32,
  core_id: u32,
  stop: &Shutdown,
) -> Result<Vec<Handle>> {
  let mut handle_li = Vec::new();
  let node_id = u64::from(cfg.engine.node_id.unwrap_or(0));
  let tikv_cfg = tikv_cfg_of(cfg);
  let lease_slot = lease_core_id(core_id, EngineKind::Valkey)?;
  let (auth, active) = shared_valkey_runtime(cfg, cluster_node_id, lease_slot, stop).await?;
  let plain_server = attach_mock_backend(build_server(&auth, &active, node_id), cfg);
  let plain_server = if cfg.engine.tls_mode == TlsMode::Require
    && cfg.engine.tls_cert.is_some()
    && cfg.engine.tls_key.is_some()
  {
    let slot = tls_acceptor(cfg, tls_slot)?;
    plain_server.with_tls(slot)
  } else {
    plain_server
  };
  handle_li.push(spawn_listener(
    engine_cfg.plain_listen,
    plain_server,
    tikv_cfg.clone(),
    stop,
  )?);
  if let Some(addr) = engine_cfg.tls_listen {
    let slot = tls_acceptor(cfg, tls_slot)?;
    let tls_server = attach_mock_backend(build_server(&auth, &active, node_id), cfg).with_tls(slot);
    handle_li.push(spawn_listener(addr, tls_server, tikv_cfg, stop)?);
  }
  Ok(handle_li)
}

/// Builds one server sharing the core-local auth plane and active-session registry.
fn build_server(
  auth: &Rc<ValkeyAuth>,
  active: &Rc<ActiveSessionTable>,
  node_id: u64,
) -> ValkeyServer {
  ValkeyServer::from_shared(Rc::clone(auth))
    .with_shared_active_table(Rc::clone(active))
    .with_node_id(node_id)
}

/// Attaches the in-memory store of a standalone `--mock` listener without PD.
#[cfg(feature = "mock")]
fn attach_mock_backend(server: ValkeyServer, cfg: &DaemonCfg) -> ValkeyServer {
  if !cfg.engine.pd_endpoint_li.is_empty() {
    return server;
  }
  let mock = shared_mock_valkey();
  let prefix = if cfg.engine.keyspace.is_empty() {
    DEFAULT_VK_TENANT
  } else {
    cfg.engine.keyspace.as_str()
  };
  server.with_shared_mock(&mock, prefix)
}

/// Leaves the server untouched when the mock store is not compiled in.
#[cfg(not(feature = "mock"))]
fn attach_mock_backend(server: ValkeyServer, _cfg: &DaemonCfg) -> ValkeyServer {
  server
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
      let conn = match shared_tikv_valkey(&cfg).await {
        Ok(conn) => conn,
        Err(err) => {
          worker_stop.trigger();
          return Err(err);
        }
      };
      server = server.with_tikv_prefix(conn.data_client, conn.keyspace_id, &conn.prefix);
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
