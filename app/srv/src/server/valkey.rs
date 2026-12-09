//! Valkey listener assembly for one worker core.
//!
//! Each enabled listener binds its configured address and runs the generic
//! [`CoreServer`] over [`ValkeyServer`]. The control plane and data plane are
//! assembled once per core through [`CoreClusterRuntime`], so the API v2
//! keyspace layout, an explicit `keyspace_id` and the TiKV clients follow the
//! same resolution as every other engine instead of a private copy. A plaintext
//! listener carries an immediate TLS acceptor only when the daemon enables TLS
//! and supplies both the certificate and the key; Valkey has no in-band TLS
//! upgrade frame, so a listener is either plain or encrypted for its lifetime.

use std::{cell::RefCell, env::var, net::SocketAddr, rc::Rc};

use anydb::CoreClusterRuntime;
use anydb_base::{EngineKind, KeyspaceId};
use anydb_net::{CoreServer, NetListener, Shutdown, TlsAcceptorSlot, TlsMode};
#[cfg(feature = "mock")]
use anydb_valkey_server::SharedMockValkey;
use anydb_valkey_server::{
  ActiveSessionTable, TiKvClient, ValkeyAuth, ValkeyBootstrapReq, ValkeyServer, ValkeyTenantStore,
  bootstrap_default_valkey, core_cfg,
};
use hio::{net::current_net_core, spawn_local};

use super::{lease_core_id, tls_acceptor};
use crate::{
  config::{DaemonCfg, EngineCfg},
  error::{Error, Result},
  net_tune::listener_cfg,
  server::{bootstrap::ListenerHandle, lease::spawn_lease_renew_task},
};

/// Resident tenants one worker core keeps for Valkey logins.
const AUTH_TENANT_CAP: usize = 64;
/// Default tenant seeded for standalone Valkey listeners.
const DEFAULT_VK_TENANT: &str = "anydb";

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

/// Data-plane client and resolved keyspace of one core-local Valkey runtime.
#[derive(Clone)]
struct ValkeyData {
  client: TiKvClient,
  keyspace_id: KeyspaceId,
  prefix: String,
}

/// Auth plane, active-session registry and optional data plane of one core.
#[derive(Clone)]
struct ValkeyRuntime {
  auth: Rc<ValkeyAuth>,
  active: Rc<ActiveSessionTable>,
  data: Option<ValkeyData>,
}

/// Core-local shared auth plane and active-session registry for sibling listeners.
///
/// The lease task is started only while the runtime is first installed, so a
/// single-threaded daemon with several worker cores never derives duplicate
/// renewals over the same shared auth plane.
async fn shared_valkey_runtime(
  cfg: &DaemonCfg,
  cluster_node_id: u32,
  lease_slot: u32,
  stop: &Shutdown,
) -> Result<ValkeyRuntime> {
  thread_local! {
    static VK_RUNTIME: RefCell<Option<ValkeyRuntime>> = const { RefCell::new(None) };
  }
  if let Some(existing) = VK_RUNTIME.with(|slot| slot.borrow().clone()) {
    return Ok(existing);
  }
  let (store, data) = valkey_plane(cfg).await?;
  let passwd = var("ANYDB_VALKEY_PASSWORD").ok();
  let auth = match &data {
    Some(valkey_data) => {
      bootstrap_default_valkey(
        &store,
        &ValkeyBootstrapReq {
          tenant_name: DEFAULT_VK_TENANT,
          keyspace_id: valkey_data.keyspace_id,
          password: passwd.as_deref(),
          timeout_ceiling: cfg.engine.default_tenant_timeout,
        },
      )
      .await
      .map_err(|err| Error::Server(err.to_string()))?;
      ValkeyAuth::with_tikv_node(AUTH_TENANT_CAP, store, cluster_node_id, lease_slot)
        .map_err(|err| Error::Server(err.to_string()))?
        .with_default_tenant(DEFAULT_VK_TENANT)
    }
    None => {
      #[cfg(feature = "mock")]
      {
        ValkeyAuth::with_tikv_default(
          AUTH_TENANT_CAP,
          store,
          DEFAULT_VK_TENANT,
          passwd.as_deref(),
          cluster_node_id,
          lease_slot,
        )
        .map_err(|err| Error::Server(err.to_string()))?
      }
      #[cfg(not(feature = "mock"))]
      {
        return Err(Error::Invalid(String::from(
          "pd_endpoint_li must not be empty",
        )));
      }
    }
  };
  let runtime = ValkeyRuntime {
    auth: Rc::new(auth),
    active: Rc::new(ActiveSessionTable::new()),
    data,
  };
  spawn_lease_renew_task(Rc::clone(&runtime.auth), "valkey", stop);
  VK_RUNTIME.with(|slot| {
    *slot.borrow_mut() = Some(runtime.clone());
  });
  Ok(runtime)
}

/// Resolves the control-plane store and optional data plane once per core.
///
/// A real deployment reuses [`CoreClusterRuntime`] for the keyspace layout and
/// the TiKV clients. The deterministic simulator keeps its thread-local store
/// so a standalone `--mock` listener never allocates a cluster runtime.
async fn valkey_plane(cfg: &DaemonCfg) -> Result<(ValkeyTenantStore, Option<ValkeyData>)> {
  if !cfg.engine.pd_endpoint_li.is_empty() {
    let runtime = shared_cluster_runtime(cfg).await?;
    let store = runtime.sys_tenant_store().map_err(Error::Engine)?;
    let backend = runtime
      .keyspace()
      .engine(EngineKind::Valkey)
      .ok_or_else(|| Error::Server(String::from("the valkey data keyspace was not resolved")))?;
    let client = backend
      .tikv_client()
      .ok_or_else(|| Error::Server(String::from("the valkey data plane is not cluster-backed")))?
      .clone();
    let codec = runtime
      .keyspace()
      .engine_codec(EngineKind::Valkey)
      .ok_or_else(|| Error::Server(String::from("the valkey keyspace codec is missing")))?;
    return Ok((
      store,
      Some(ValkeyData {
        client,
        keyspace_id: codec.id(),
        prefix: codec.name().to_owned(),
      }),
    ));
  }
  #[cfg(feature = "mock")]
  {
    let prefix = if cfg.engine.keyspace.is_empty() {
      DEFAULT_VK_TENANT
    } else {
      cfg.engine.keyspace.as_str()
    };
    Ok((shared_mock_valkey().tenant_store(prefix), None))
  }
  #[cfg(not(feature = "mock"))]
  {
    Err(Error::Invalid(String::from(
      "pd_endpoint_li must not be empty",
    )))
  }
}

/// Core-local shared cluster runtime reused by every Valkey listener.
async fn shared_cluster_runtime(cfg: &DaemonCfg) -> Result<Rc<CoreClusterRuntime>> {
  thread_local! {
    static VK_CLUSTER: RefCell<Option<Rc<CoreClusterRuntime>>> = const { RefCell::new(None) };
  }
  if let Some(existing) = VK_CLUSTER.with(|slot| slot.borrow().clone()) {
    return Ok(existing);
  }
  let runtime = Rc::new(
    CoreClusterRuntime::connect_real(&cfg.engine, &[EngineKind::Valkey])
      .await
      .map_err(Error::Engine)?,
  );
  VK_CLUSTER.with(|slot| {
    *slot.borrow_mut() = Some(Rc::clone(&runtime));
  });
  Ok(runtime)
}

/// Binds the plaintext and TLS listeners of the Valkey engine.
pub(crate) async fn spawn_listener_li(
  cfg: &DaemonCfg,
  engine_cfg: &EngineCfg,
  tls_slot: &mut Option<TlsAcceptorSlot>,
  cluster_node_id: u32,
  core_id: u32,
  stop: &Shutdown,
) -> Result<Vec<ListenerHandle>> {
  let mut handle_li = Vec::new();
  let node_id = u64::from(cfg.engine.node_id.unwrap_or(0));
  let lease_slot = lease_core_id(core_id, EngineKind::Valkey)?;
  let runtime = shared_valkey_runtime(cfg, cluster_node_id, lease_slot, stop).await?;
  let plain_server = attach_planes(build_server(&runtime, node_id), &runtime, cfg);
  let plain_server = if cfg.engine.tls_mode == TlsMode::Require
    && cfg.engine.tls_cert.is_some()
    && cfg.engine.tls_key.is_some()
  {
    let slot = tls_acceptor(cfg, tls_slot)?;
    plain_server.with_tls(slot)
  } else {
    plain_server
  };
  handle_li.push(spawn_listener(engine_cfg.plain_listen, plain_server, stop)?);
  if let Some(addr) = engine_cfg.tls_listen {
    let slot = tls_acceptor(cfg, tls_slot)?;
    let tls_server = attach_planes(build_server(&runtime, node_id), &runtime, cfg).with_tls(slot);
    handle_li.push(spawn_listener(addr, tls_server, stop)?);
  }
  Ok(handle_li)
}

/// Builds one server sharing the core-local auth plane and active-session registry.
fn build_server(runtime: &ValkeyRuntime, node_id: u64) -> ValkeyServer {
  ValkeyServer::from_shared(Rc::clone(&runtime.auth))
    .with_shared_active_table(Rc::clone(&runtime.active))
    .with_node_id(node_id)
}

/// Attaches the resolved data plane and the standalone mock store, if any.
fn attach_planes(server: ValkeyServer, runtime: &ValkeyRuntime, cfg: &DaemonCfg) -> ValkeyServer {
  let server = match &runtime.data {
    Some(data) => server.with_tikv_prefix(data.client.clone(), data.keyspace_id, &data.prefix),
    None => server,
  };
  attach_mock_backend(server, cfg)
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
  server: ValkeyServer,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  let core = current_net_core();
  let listener = NetListener::bind_tcp(core, addr, listener_cfg()).map_err(Error::Net)?;
  let worker_stop = stop.clone();
  Ok(spawn_local(async move {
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
