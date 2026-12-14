//! Shared control-plane and data-plane resolution of one Valkey scope.
//!
//! The runtime is built once per [`ModuleScope`] under a single-flight guard,
//! so sibling workers of one event loop never race into
//! [`CoreClusterRuntime::connect_real`] and never split the active-session
//! registry. The cross-core wake mesh, when the topology resolved one, is bound
//! here together with the pump task that owns every shared inbox read.

use std::rc::Rc;

use anydb::CoreClusterRuntime;
use anydb_base::EngineKind;
use anydb_net::Shutdown;
use anydb_tenant::DEFAULT_TENANT;
use anydb_valkey_server::{
  ActiveSessionTable, ValkeyAuth, ValkeyBackend, ValkeyBootstrapReq, ValkeyTenantStore,
  ValkeyWakeMesh, bootstrap_default_valkey,
};
use hio::{Either, select, spawn_local};

use super::{
  super::credential::{VALKEY_ALLOW_NO_PASSWORD_ENV, VALKEY_PASSWORD_ENV, required_env_password},
  AUTH_TENANT_CAP,
};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  server::{
    lease::spawn_lease_renew_task,
    scope::{ModuleScope, ValkeyData, ValkeyRuntime},
  },
};

/// Resolved control plane, data plane and storage backend of one scope.
pub(super) struct ValkeyPlaneSet {
  /// Tenant control-plane store.
  store: ValkeyTenantStore,
  /// Resolved data plane.
  data: ValkeyData,
  /// Cluster connection the runtime keeps alive.
  cluster: Rc<CoreClusterRuntime>,
}

/// Returns the core-local shared auth plane and active-session registry.
///
/// `valkey_init` is held across the asynchronous connection window, so sibling
/// workers of one event loop never race into `CoreClusterRuntime::connect_real`
/// or build two split `ActiveSessionTable` registries. The runtime is installed
/// into the scope and released with it, so a later run starts fresh.
pub(super) async fn shared_valkey_runtime(
  scope: &ModuleScope,
  cfg: &DaemonCfg,
  cluster_node_id: u32,
  lease_slot: u32,
  stop: &Shutdown,
  wake_mesh: Option<ValkeyWakeMesh>,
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
  let passwd = required_env_password(VALKEY_PASSWORD_ENV, VALKEY_ALLOW_NO_PASSWORD_ENV)?;
  bootstrap_default_valkey(
    &plane_set.store,
    &ValkeyBootstrapReq {
      tenant_name: DEFAULT_TENANT,
      keyspace_id: plane_set.data.keyspace_id,
      password: passwd.as_deref(),
      timeout_ceiling: cfg.engine.default_tenant_timeout,
    },
    stop,
  )
  .await
  .map_err(|err| Error::Server(err.to_string()))?;
  let auth = ValkeyAuth::with_tikv_node(
    AUTH_TENANT_CAP,
    plane_set.store,
    cluster_node_id,
    lease_slot,
  )
  .map_err(|err| Error::Server(err.to_string()))?
  .with_default_tenant(DEFAULT_TENANT);
  // Each worker core owns one arena inbox driven by its real event-loop wake
  // handle, so a producer on another core never leaves a blocked consumer
  // waiting for the CDC resolved-timestamp cadence.
  let backend = ValkeyBackend::from_parts(
    plane_set.data.client.clone(),
    plane_set.data.keyspace_id,
    &plane_set.data.prefix,
    cfg.valkey.inline_value_max_byte,
  )
  .with_max_databases(cfg.valkey.max_databases);
  let (backend, pump_rx) = match wake_mesh {
    Some(mesh) => {
      let (backend, pump_rx) = mesh.into_parts(backend);
      (backend, Some(pump_rx))
    }
    // A single-event-loop deployment has no sibling core to fan out to, so its
    // queues keep their owned inbox and synchronous pump.
    None => (backend, None),
  };
  let backend = Rc::new(backend);
  // The pump owns every shared inbox read of this core, so a cross-core wake
  // is dispatched to every queue instead of being consumed by one of them.
  if let Some(pump_rx) = pump_rx {
    let pump_backend = Rc::clone(&backend);
    let pump_stop = stop.clone();
    spawn_local(async move {
      loop {
        match select(pump_stop.wait(), pump_rx.recv()).await {
          Either::Left(()) => return,
          Either::Right(Ok(())) => {
            pump_backend.pump_queue_wake();
          }
          Either::Right(Err(_)) => return,
        }
      }
    });
  }
  // The topology installs its core-level billing ring on the scope before the
  // runtime is built, so every session reports into the rollup the admin
  // endpoint serves instead of a private, unobservable ring.
  let usage = scope
    .module_usage
    .borrow()
    .clone()
    .ok_or_else(|| Error::Server(String::from("the module scope has no billing ring")))?;
  let control = plane_set.cluster.keyspace().sys().clone();
  *scope.valkey_plane.borrow_mut() = Some(plane_set.cluster);
  let runtime = ValkeyRuntime {
    auth: Rc::new(auth),
    active: Rc::new(ActiveSessionTable::new()),
    backend,
    control,
    usage,
  };
  spawn_lease_renew_task(Rc::clone(&runtime.auth), "valkey", stop);
  *scope.valkey_runtime.borrow_mut() = Some(runtime.clone());
  Ok(runtime)
}

/// Resolves the control-plane store and data plane once per scope.
///
/// A real deployment reuses [`CoreClusterRuntime`] for the keyspace layout and
/// the TiKV clients, so an empty PD endpoint set is rejected instead of
/// silently serving an uninitialised store.
async fn valkey_plane(cfg: &DaemonCfg) -> Result<ValkeyPlaneSet> {
  if cfg.engine.pd_endpoint_li.is_empty() {
    return Err(Error::Invalid(String::from(
      "pd_endpoint_li must not be empty",
    )));
  }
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
  let client = backend.clone();
  let codec = runtime
    .keyspace()
    .engine_codec(EngineKind::Valkey)
    .ok_or_else(|| Error::Server(String::from("the valkey keyspace codec is missing")))?;
  Ok(ValkeyPlaneSet {
    store,
    data: ValkeyData {
      client,
      keyspace_id: codec.id(),
      prefix: codec.name().to_owned(),
    },
    cluster: runtime,
  })
}
