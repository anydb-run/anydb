//! Valkey listener assembly for one worker core.
//!
//! Each enabled listener binds its configured address and runs the generic
//! [`CoreServer`] over [`ValkeyServer`]. The control plane and data plane are
//! assembled once per [`ModuleScope`] through [`CoreClusterRuntime`], so the API
//! v2 keyspace layout, an explicit `keyspace_id` and the TiKV clients follow
//! the same resolution as every other engine instead of a private copy.
//! `TlsMode::Require` is rejected before the runtime is built and before the
//! background GC is spawned, so a listener without certificate material fails
//! at the configuration boundary instead of leaking a task. Valkey has no
//! in-band TLS upgrade frame, so a listener is either plain or encrypted for
//! its lifetime.

use std::{cell::RefCell, env::var, net::SocketAddr, rc::Rc, time::Duration};

use anydb::CoreClusterRuntime;
use anydb_base::{EngineKind, Tso};
use anydb_kv::KvClient;
use anydb_net::{CoreServer, CoreStat as ServerStat, NetListener, Shutdown, TlsMode};
use anydb_usage::UsageSender;
use anydb_valkey_server::{
  ActiveSessionTable, ValkeyAuth, ValkeyAuthPlane, ValkeyBackend, ValkeyBootstrapReq, ValkeyServer,
  ValkeyTenantStore, bootstrap_default_valkey, core_cfg,
};
use hio::{Either, net::current_net_core, select, spawn_local, time::sleep};

use super::{ModuleCtx, lease_core_id, tls_acceptor};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  net_tune::listener_cfg,
  server::{
    bootstrap::ListenerHandle,
    lease::spawn_lease_renew_task,
    scope::{ModuleScope, ValkeyData, ValkeyRuntime},
  },
};

/// Resident tenants one worker core keeps for Valkey logins.
const AUTH_TENANT_CAP: usize = 64;
/// Default tenant seeded for standalone Valkey listeners.
const DEFAULT_VK_TENANT: &str = "anydb";
/// Interval between background Valkey store GC drains.
const GC_INTERVAL: Duration = Duration::from_secs(1);
/// Idle poll interval of the keyspace CDC consumer.
const CDC_IDLE_POLL: Duration = Duration::from_millis(1);

/// Resolved control plane, data plane and storage backend of one scope.
struct ValkeyPlaneSet {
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
  bootstrap_default_valkey(
    &plane_set.store,
    &ValkeyBootstrapReq {
      tenant_name: DEFAULT_VK_TENANT,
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
  .with_default_tenant(DEFAULT_VK_TENANT);
  let backend = Rc::new(ValkeyBackend::from_parts(
    plane_set.data.client.clone(),
    plane_set.data.keyspace_id,
    &plane_set.data.prefix,
    cfg.valkey.inline_value_max_byte,
  ));
  // The topology installs its core-level billing ring on the scope before the
  // runtime is built, so every session reports into the rollup the admin
  // endpoint serves instead of a private, unobservable ring.
  let usage = scope
    .valkey_usage
    .borrow()
    .clone()
    .ok_or_else(|| Error::Server(String::from("the module scope has no billing ring")))?;
  *scope.valkey_plane.borrow_mut() = Some(plane_set.cluster);
  let runtime = ValkeyRuntime {
    auth: Rc::new(auth),
    active: Rc::new(ActiveSessionTable::new()),
    backend,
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
  // Reject missing TLS material before the runtime is built and before the GC
  // task is spawned, so a failed listener leaves no task behind.
  if cfg.engine.tls_mode == TlsMode::Require
    && (cfg.engine.tls_cert.is_none() || cfg.engine.tls_key.is_none())
  {
    return Err(Error::Invalid(String::from(
      "TLS is required but tls_cert or tls_key is missing",
    )));
  }
  let mut handle_li = Vec::new();
  let node_id = u64::from(cluster_node_id);
  let lease_slot = lease_core_id(core_id, EngineKind::Valkey)?;
  let runtime = shared_valkey_runtime(scope, cfg, cluster_node_id, lease_slot, stop).await?;
  spawn_store_gc(&runtime, cfg.valkey.gc_batch_size, node_id, stop);
  let mut plain_server = build_server(&runtime, node_id);
  spawn_cdc_consumer(scope, &plain_server, stop);
  if cfg.engine.tls_mode == TlsMode::Require {
    plain_server = plain_server.with_tls(tls_acceptor(cfg, scope)?);
  }
  handle_li.push(spawn_listener(
    engine_cfg.plain_listen,
    plain_server,
    stop,
    stat_li,
  )?);
  if let Some(addr) = engine_cfg.tls_listen {
    let slot = tls_acceptor(cfg, scope)?;
    let tls_server = build_server(&runtime, node_id).with_tls(slot);
    spawn_cdc_consumer(scope, &tls_server, stop);
    handle_li.push(spawn_listener(addr, tls_server, stop, stat_li)?);
  }
  Ok(handle_li)
}

/// Spawns the keyspace CDC consumer of one listener server.
///
/// Every committed Valkey change is applied to this core's pub/sub hub, Lua
/// registry and blocked-consumer wake gate, so no peer-to-peer RPC is needed:
/// a `PUBLISH` on another node reaches local subscribers, a `SCRIPT FLUSH`
/// invalidates the local cache and an append wakes a parked blocking read.
fn spawn_cdc_consumer(scope: &ModuleScope, server: &ValkeyServer, stop: &Shutdown) {
  let Some(cluster) = scope.valkey_plane.borrow().clone() else {
    return;
  };
  let cdc = server.cdc_handle();
  let worker_stop = stop.clone();
  spawn_local(async move {
    let Some(client) = cluster.keyspace().engine(EngineKind::Valkey) else {
      return;
    };
    let Ok(start_ts) = client.tso().await else {
      return;
    };
    let Ok(mut feed) = cluster.open_key_range_cdc(
      EngineKind::Valkey,
      Tso::new(start_ts),
      vec![0_u8],
      vec![0xFF_u8],
    ) else {
      return;
    };
    loop {
      match feed.next().await {
        Ok(Some(batch)) => {
          for change in &batch.change_li {
            cdc.apply_cdc_change(change);
          }
        }
        Ok(None) => {
          if let Either::Left(()) = select(worker_stop.wait(), sleep(CDC_IDLE_POLL)).await {
            return;
          }
        }
        Err(_) => return,
      }
    }
  });
}

/// Spawns the background store GC drain of every active tenant and database.
///
/// The task shares the listener backend, so it drains the same deferred expiry
/// queue the foreground commands fill instead of keeping a private store map.
fn spawn_store_gc(runtime: &ValkeyRuntime, batch: usize, node_id: u64, stop: &Shutdown) {
  let server = build_server(runtime, node_id);
  let worker_stop = stop.clone();
  spawn_local(async move {
    loop {
      let failed = server.drain_all_gc(batch).await;
      if failed > 0 {
        log::warn!("valkey store GC failed for {failed} tenant/database pairs");
      }
      if let Either::Left(()) = select(worker_stop.wait(), sleep(GC_INTERVAL)).await {
        return;
      }
    }
  });
}

/// Builds one server sharing the scope-local auth, backend and active-session registry.
fn build_server(runtime: &ValkeyRuntime, node_id: u64) -> ValkeyServer {
  valkey_server(
    Rc::clone(&runtime.auth),
    Rc::clone(&runtime.backend),
    Rc::clone(&runtime.active),
    runtime.usage.clone(),
    node_id,
  )
}

/// Assembles one Valkey server over explicit planes and binds `usage` to every session.
#[must_use]
pub fn valkey_server<B: KvClient + 'static>(
  auth: Rc<ValkeyAuthPlane<B>>,
  backend: Rc<ValkeyBackend<B>>,
  active: Rc<ActiveSessionTable>,
  usage: UsageSender,
  node_id: u64,
) -> ValkeyServer<B> {
  ValkeyServer::with_backend(auth, backend)
    .with_shared_active_table(active)
    .with_usage(usage)
    .with_node_id(node_id)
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
  let mut core = CoreServer::build(listener, server, hook, core_cfg(), worker_stop.clone())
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
