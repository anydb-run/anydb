//! Valkey listener assembly for one worker core.
//!
//! Each enabled listener binds its configured address and runs the generic
//! [`CoreServer`] over [`ValkeyServer`]. The control plane and data plane are
//! assembled once per [`ModuleScope`] through [`CoreClusterRuntime`], so the API
//! v2 keyspace layout, an explicit `keyspace_id` and the TiKV clients follow
//! the same resolution as every other engine instead of a private copy. A
//! plaintext listener carries an immediate TLS acceptor only when the daemon
//! enables TLS and supplies both the certificate and the key; Valkey has no
//! in-band TLS upgrade frame, so a listener is either plain or encrypted for
//! its lifetime.

use std::{cell::RefCell, env::var, net::SocketAddr, rc::Rc};

use anydb::CoreClusterRuntime;
use anydb_base::EngineKind;
use anydb_net::{CoreServer, CoreStat as ServerStat, NetListener, Shutdown, TlsMode};
#[cfg(feature = "mock")]
use anydb_valkey_server::SharedMockValkey;
use anydb_valkey_server::{
  ActiveSessionTable, ValkeyAuth, ValkeyBootstrapReq, ValkeyServer, ValkeyTenantStore,
  bootstrap_default_valkey, core_cfg,
};
use hio::{net::current_net_core, spawn_local};

use super::{ModuleCtx, lease_core_id, tls_acceptor};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  net_tune::listener_cfg,
  server::{
    bootstrap::ListenerHandle,
    lease::spawn_lease_renew_task,
    scope::{ModuleScope, ValkeyData, ValkeyPlane, ValkeyRuntime},
  },
};

/// Resident tenants one worker core keeps for Valkey logins.
const AUTH_TENANT_CAP: usize = 64;
/// Default tenant seeded for standalone Valkey listeners.
const DEFAULT_VK_TENANT: &str = "anydb";

/// Resolved control plane, data plane and storage backend of one scope.
struct ValkeyPlaneSet {
  /// Tenant control-plane store.
  store: ValkeyTenantStore,
  /// Resolved data plane, absent for a standalone mock listener.
  data: Option<ValkeyData>,
  /// Storage backend the runtime keeps alive.
  plane: ValkeyPlane,
}

/// Returns the core-local shared auth plane and active-session registry.
///
/// `valkey_init` is held across the asynchronous connection window, so sibling
/// workers of one event loop never race into `CoreClusterRuntime::connect_real`
/// or build two split `ActiveSessionTable` registries. The runtime is installed
/// into the scope and released with it, so a later run starts fresh.
async fn shared_valkey_runtime(
  scope: &ModuleScope,
  cfg: &DaemonCfg,
  cluster_node_id: u32,
  lease_slot: u32,
  stop: &Shutdown,
) -> Result<ValkeyRuntime> {
  let existing = scope.valkey_runtime.borrow().clone();
  if let Some(existing) = existing {
    return Ok(existing);
  }
  let _guard = scope.valkey_init.lock().await;
  let existing = scope.valkey_runtime.borrow().clone();
  if let Some(existing) = existing {
    return Ok(existing);
  }
  let plane_set = valkey_plane(cfg).await?;
  let passwd = var("ANYDB_VALKEY_PASSWORD").ok();
  let auth = match &plane_set.data {
    Some(valkey_data) => {
      bootstrap_default_valkey(
        &plane_set.store,
        &ValkeyBootstrapReq {
          tenant_name: DEFAULT_VK_TENANT,
          keyspace_id: valkey_data.keyspace_id,
          password: passwd.as_deref(),
          timeout_ceiling: cfg.engine.default_tenant_timeout,
        },
        stop,
      )
      .await
      .map_err(|err| Error::Server(err.to_string()))?;
      ValkeyAuth::with_tikv_node(
        AUTH_TENANT_CAP,
        plane_set.store,
        cluster_node_id,
        lease_slot,
      )
      .map_err(|err| Error::Server(err.to_string()))?
      .with_default_tenant(DEFAULT_VK_TENANT)
    }
    None => {
      #[cfg(feature = "mock")]
      {
        ValkeyAuth::with_tikv_default(
          AUTH_TENANT_CAP,
          plane_set.store,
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
    plane: plane_set.plane,
    auth: Rc::new(auth),
    active: Rc::new(ActiveSessionTable::new()),
    data: plane_set.data,
  };
  spawn_lease_renew_task(Rc::clone(&runtime.auth), "valkey", stop);
  *scope.valkey_runtime.borrow_mut() = Some(runtime.clone());
  Ok(runtime)
}

/// Resolves the control-plane store and optional data plane once per scope.
///
/// A real deployment reuses [`CoreClusterRuntime`] for the keyspace layout and
/// the TiKV clients. The deterministic simulator creates a scope-local store so
/// a standalone `--mock` listener never allocates a cluster runtime.
async fn valkey_plane(cfg: &DaemonCfg) -> Result<ValkeyPlaneSet> {
  if !cfg.engine.pd_endpoint_li.is_empty() {
    let runtime = Rc::new(
      CoreClusterRuntime::connect_real(&cfg.engine, &[EngineKind::Valkey])
        .await
        .map_err(Error::Engine)?,
    );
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
    return Ok(ValkeyPlaneSet {
      store,
      data: Some(ValkeyData {
        client,
        keyspace_id: codec.id(),
        prefix: codec.name().to_owned(),
      }),
      plane: ValkeyPlane::Cluster(runtime),
    });
  }
  #[cfg(feature = "mock")]
  {
    let mock = SharedMockValkey::new();
    let store = mock.tenant_store(mock_prefix(cfg));
    Ok(ValkeyPlaneSet {
      store,
      data: None,
      plane: ValkeyPlane::Mock(mock),
    })
  }
  #[cfg(not(feature = "mock"))]
  {
    Err(Error::Invalid(String::from(
      "pd_endpoint_li must not be empty",
    )))
  }
}

/// Keyspace prefix of a standalone mock listener.
#[cfg(feature = "mock")]
fn mock_prefix(cfg: &DaemonCfg) -> &str {
  if cfg.engine.keyspace.is_empty() {
    DEFAULT_VK_TENANT
  } else {
    cfg.engine.keyspace.as_str()
  }
}

/// Binds the plaintext and TLS listeners of the Valkey engine.
pub(crate) async fn spawn_listener_li(ctx: ModuleCtx<'_>) -> Result<Vec<ListenerHandle>> {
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
  let lease_slot = lease_core_id(core_id, EngineKind::Valkey)?;
  let runtime = shared_valkey_runtime(scope, cfg, cluster_node_id, lease_slot, stop).await?;
  let plain_server = attach_planes(build_server(&runtime, node_id), &runtime, cfg);
  let plain_server = if cfg.engine.tls_mode == TlsMode::Require
    && cfg.engine.tls_cert.is_some()
    && cfg.engine.tls_key.is_some()
  {
    let slot = tls_acceptor(cfg, scope)?;
    plain_server.with_tls(slot)
  } else {
    plain_server
  };
  handle_li.push(spawn_listener(
    engine_cfg.plain_listen,
    plain_server,
    stop,
    stat_li,
  )?);
  if let Some(addr) = engine_cfg.tls_listen {
    let slot = tls_acceptor(cfg, scope)?;
    let tls_server = attach_planes(build_server(&runtime, node_id), &runtime, cfg).with_tls(slot);
    handle_li.push(spawn_listener(addr, tls_server, stop, stat_li)?);
  }
  Ok(handle_li)
}

/// Builds one server sharing the scope-local auth plane and active-session registry.
fn build_server(runtime: &ValkeyRuntime, node_id: u64) -> ValkeyServer {
  ValkeyServer::from_shared(Rc::clone(&runtime.auth))
    .with_shared_active_table(Rc::clone(&runtime.active))
    .with_node_id(node_id)
}

/// Attaches the resolved data plane and the scope-local mock store, if any.
fn attach_planes(server: ValkeyServer, runtime: &ValkeyRuntime, cfg: &DaemonCfg) -> ValkeyServer {
  #[cfg(not(feature = "mock"))]
  let _ = cfg;
  let server = match &runtime.data {
    Some(data) => server.with_tikv_prefix(data.client.clone(), data.keyspace_id, &data.prefix),
    None => server,
  };
  match &runtime.plane {
    ValkeyPlane::Cluster(cluster) => {
      let _ = cluster;
      server
    }
    #[cfg(feature = "mock")]
    ValkeyPlane::Mock(mock) => server.with_shared_mock(mock, mock_prefix(cfg)),
  }
}

/// Serves one bound Valkey listener until shutdown.
fn spawn_listener(
  addr: SocketAddr,
  server: ValkeyServer,
  stop: &Shutdown,
  stat_li: &Rc<RefCell<Vec<ServerStat>>>,
) -> Result<ListenerHandle> {
  let core = current_net_core();
  let listener = NetListener::bind_tcp(core, addr, listener_cfg()).map_err(Error::Net)?;
  let hook = server.hook();
  let worker_stop = stop.clone();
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
