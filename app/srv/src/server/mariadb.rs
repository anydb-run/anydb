//! MariaDB listener assembly for one worker core.
//!
//! Each enabled listener binds its configured address and runs the generic
//! [`CoreServer`] over [`MariaDbServer`]. The login plane and the storage engine
//! are assembled once per [`ModuleScope`] through [`CoreClusterRuntime`], so the
//! MariaDB data keyspace, the `<prefix>_sys` control plane and the TiKV clients
//! follow the same resolution as every other engine instead of a private copy.
//! `TlsMode::Require` is rejected before the runtime is built, so a listener
//! without certificate material fails at the configuration boundary.

use core::cell::RefCell;
use std::{net::SocketAddr, rc::Rc};

use anydb::CoreClusterRuntime;
use anydb_base::EngineKind;
use anydb_mariadb_server::{
  DEFAULT_MARIADB_DATABASE, DEFAULT_MARIADB_ROLE, MariaDbAuth, MariaDbBootstrapReq, MariaDbServer,
  bootstrap_default_mariadb, core_cfg, engine::MariaDbEngine, ensure_default_database,
};
use anydb_net::{CoreServer, CoreStat as ServerStat, NetListener, Shutdown, TlsMode};
use anydb_tenant::DEFAULT_TENANT;
use hio::{current_net_core, spawn_local};

use super::{
  ModuleCtx,
  credential::{DEFAULT_BOOTSTRAP_PASSWORD, MARIADB_PASSWORD_ENV, env_password_or_default},
  lease_core_id, tls_acceptor,
};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  net_tune::listener_cfg,
  server::{
    bootstrap::ListenerHandle,
    lease::spawn_lease_renew_task,
    scope::{MariaDbRuntime, ModuleScope},
  },
};

/// Resident tenants one worker core keeps for MariaDB logins.
const AUTH_TENANT_CAP: usize = 64;

/// Returns the core-local shared auth plane and storage engine.
///
/// `mariadb_init` is held across the asynchronous connection window, so sibling
/// workers of one event loop never race into `CoreClusterRuntime::connect_real`
/// or build two split storage engines.
async fn shared_mariadb_runtime(
  scope: &ModuleScope,
  cfg: &DaemonCfg,
  cluster_node_id: u32,
  lease_slot: u32,
  stop: &Shutdown,
) -> Result<MariaDbRuntime> {
  let existing = scope.mariadb_runtime.borrow().clone();
  if let Some(existing) = existing {
    return Ok(existing);
  }
  let _guard = scope.mariadb_init.lock().await;
  let existing = scope.mariadb_runtime.borrow().clone();
  if let Some(existing) = existing {
    return Ok(existing);
  }
  let cluster = mariadb_plane(cfg).await?;
  let store = cluster.sys_tenant_store().map_err(Error::Engine)?;
  let codec = cluster
    .keyspace()
    .engine_codec(EngineKind::MariaDb)
    .ok_or_else(|| Error::Server(String::from("the MariaDB keyspace codec is missing")))?;
  let passwd = env_password_or_default(MARIADB_PASSWORD_ENV, DEFAULT_BOOTSTRAP_PASSWORD)?;
  let tenant_id = bootstrap_default_mariadb(
    &store,
    &MariaDbBootstrapReq {
      tenant_name: DEFAULT_TENANT,
      keyspace_id: codec.id(),
      role_name: DEFAULT_MARIADB_ROLE,
      password: &passwd,
      timeout_ceiling: cfg.engine.default_tenant_timeout,
    },
    stop,
  )
  .await
  .map_err(|err| Error::Server(err.to_string()))?;
  let auth =
    MariaDbAuth::with_tikv_node(AUTH_TENANT_CAP, store.clone(), cluster_node_id, lease_slot)
      .map_err(|err| Error::Server(err.to_string()))?;
  let client = cluster
    .keyspace()
    .engine(EngineKind::MariaDb)
    .ok_or_else(|| Error::Server(String::from("the MariaDB data keyspace was not resolved")))?
    .clone();
  let engine = MariaDbEngine::try_from_backend(client.clone(), client, store.clone())
    .ok_or_else(|| Error::Server(String::from("the MariaDB storage engine was not created")))?;
  ensure_default_database(&engine, tenant_id, DEFAULT_MARIADB_DATABASE, stop)
    .await
    .map_err(|err| Error::Server(err.to_string()))?;
  let runtime = MariaDbRuntime {
    auth: Rc::new(auth),
    engine: Rc::new(engine),
  };
  *scope.mariadb_plane.borrow_mut() = Some(cluster);
  spawn_lease_renew_task(Rc::clone(&runtime.auth), "mariadb", stop);
  *scope.mariadb_runtime.borrow_mut() = Some(runtime.clone());
  Ok(runtime)
}

/// Resolves the MariaDB data plane once per scope.
///
/// A real deployment reuses [`CoreClusterRuntime`] for the keyspace layout and
/// the TiKV clients, so an empty PD endpoint set is rejected instead of
/// silently serving an uninitialised store.
async fn mariadb_plane(cfg: &DaemonCfg) -> Result<Rc<CoreClusterRuntime>> {
  if cfg.engine.pd_endpoint_li.is_empty() {
    return Err(Error::Invalid(String::from(
      "pd_endpoint_li must not be empty",
    )));
  }
  let runtime = CoreClusterRuntime::connect_real(&cfg.engine, &[EngineKind::MariaDb])
    .await
    .map_err(Error::Engine)?;
  Ok(Rc::new(runtime))
}

/// Binds the plaintext and TLS listeners of the MariaDB engine.
pub(crate) async fn spawn_listener_li(ctx: ModuleCtx<'_>) -> Result<Vec<ListenerHandle>> {
  let ModuleCtx {
    cfg,
    engine_cfg,
    scope,
    cluster_node_id,
    core_id,
    stop,
    stat_li,
    ..
  } = ctx;
  // Reject missing TLS material before the runtime is built, so a failed
  // listener leaves no background task behind.
  if cfg.engine.tls_mode == TlsMode::Require
    && (cfg.engine.tls_cert.is_none() || cfg.engine.tls_key.is_none())
  {
    return Err(Error::Invalid(String::from(
      "TLS is required but tls_cert or tls_key is missing",
    )));
  }
  let lease_slot = lease_core_id(core_id, EngineKind::MariaDb)?;
  let runtime = shared_mariadb_runtime(scope, cfg, cluster_node_id, lease_slot, stop).await?;
  MariaDbServer::spawn_replication_driver(Rc::clone(&runtime.engine));
  let mut plain_server = build_server(&runtime, cluster_node_id);
  if cfg.engine.tls_mode == TlsMode::Require {
    plain_server = plain_server.with_tls(tls_acceptor(cfg, scope)?, false);
  }
  let mut listen_li = vec![(engine_cfg.plain_listen, plain_server)];
  if let Some(addr) = engine_cfg.tls_listen {
    let slot = tls_acceptor(cfg, scope)?;
    listen_li.push((
      addr,
      build_server(&runtime, cluster_node_id).with_tls(slot, true),
    ));
  }
  let mut handle_li = Vec::new();
  for (addr, server) in listen_li {
    handle_li.push(spawn_listener(addr, server, stop, stat_li)?);
  }
  Ok(handle_li)
}

/// Builds one server sharing the scope-local auth plane and storage engine.
fn build_server(runtime: &MariaDbRuntime, node_id: u32) -> MariaDbServer {
  MariaDbServer::from_shared(Rc::clone(&runtime.auth))
    .with_engine(Rc::clone(&runtime.engine))
    .with_default_tenant(DEFAULT_TENANT)
    .with_node_id(u64::from(node_id))
}

/// Serves one bound MariaDB listener until shutdown.
fn spawn_listener(
  addr: SocketAddr,
  server: MariaDbServer,
  stop: &Shutdown,
  stat_li: &Rc<RefCell<Vec<ServerStat>>>,
) -> Result<ListenerHandle> {
  let core = current_net_core();
  let listener = NetListener::bind_tcp(core, addr, listener_cfg()).map_err(Error::Net)?;
  let hook = server.hook();
  let worker_stop = stop.clone();
  let core = CoreServer::build(listener, server, hook, core_cfg(), worker_stop.clone())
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
