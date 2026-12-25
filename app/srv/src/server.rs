//! Per-core daemon assembly: engine listeners, admin endpoint and drain.

pub(crate) use anydb_base::cold_pin as pinned;
#[cfg(feature = "role-sql")]
use anydb_net::Shutdown;
#[cfg(feature = "role-sql")]
use anydb_plugin::builtin_plugin_set;
#[cfg(feature = "role-sql")]
use anydb_plugin_core::PluginSet;
use anydb_spi_proto::ServerModuleSet;
use hio_chan::{MAsyncRx, mpmc};

use crate::{
  config::DaemonCfg,
  error::Result,
  reload::ReloadHandle,
  role::{CompiledRoleMask, ResolvedRoles, validate_node_roles},
};

pub mod admin_uds;
pub mod bootstrap;
mod generic;
pub(crate) mod hook;
#[cfg(any(
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
pub mod kv_adapter;
#[cfg(any(
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
pub mod kv_remote;
pub mod lease;
mod module;
pub mod node;
#[cfg(any(
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
pub mod node_kv;
#[cfg(feature = "role-kv")]
mod node_kv_dispatch;
pub mod node_obj;
#[cfg(any(
  feature = "role-consensus",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
pub mod node_topo;
#[cfg(any(
  feature = "role-consensus",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
mod node_topo_sync;
pub mod node_witness;
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
pub mod obj_adapter;
#[cfg(feature = "role-sql")]
pub mod pg;
pub(crate) mod sched;
pub mod scope;
pub mod stat;

pub use bootstrap::ListenerHandle;
pub use generic::{
  ModuleCoreCtx, ModuleListener, ModuleServiceMask, RealModuleListener, cluster_node_id,
  lease_core_id, worker_node_id,
};
pub use lease::{LeaseAuth, spawn_lease_renew_task};
pub use node::core_io_ctx_cfg_for_core;
pub use node_witness::cluster_spi_node_id;
#[cfg(feature = "role-sql")]
pub use pg::serve_instance;
pub use scope::ModuleScope;

/// Runs the daemon until a shutdown signal or manual trigger with default built-in plugins.
///
/// # Errors
///
/// Returns the first listener or server failure.
#[cfg(feature = "role-sql")]
pub async fn run(cfg: DaemonCfg) -> Result<()> {
  let stop = Shutdown::new();
  if let Err(err) = stop.arm() {
    log::warn!("anydbd: SIGTERM handling is unavailable: {err}");
  }
  serve(cfg, stop).await
}

/// Runs non-SQL roles until a shutdown signal or manual trigger.
///
/// # Errors
///
/// Returns the first listener or server failure.
#[cfg(not(feature = "role-sql"))]
pub async fn run(cfg: DaemonCfg) -> Result<()> {
  let (_stop_close, stop_rx) = mpmc::null_async();
  generic::topology_until_with_mask(cfg, ModuleServiceMask::all_compiled(), stop_rx)
}

/// Boots the daemon on the pinned topology with default built-in plugins.
///
/// # Errors
///
/// Returns a topology, listener, server or admin failure.
#[cfg(feature = "role-sql")]
pub fn run_topology(cfg: DaemonCfg) -> Result<()> {
  let (_stop_close, stop_rx) = mpmc::null_async();
  run_topology_until(cfg, stop_rx)
}

/// Boots the SQL topology without hard OS CPU pinning for local multi-core tests.
#[cfg(feature = "role-sql")]
pub fn run_topology_unpinned(cfg: DaemonCfg) -> Result<()> {
  let (_stop_close, stop_rx) = mpmc::null_async();
  run_topology_until_unpinned(cfg, stop_rx)
}

/// Boots the SQL topology without hard OS CPU pinning until `stop_rx` closes.
#[cfg(feature = "role-sql")]
pub fn run_topology_until_unpinned(
  cfg: DaemonCfg,
  stop_rx: MAsyncRx<mpmc::Null>,
) -> Result<()> {
  let plugin_set = builtin_plugin_set();
  pg::topology_until_with_modules_unpinned(cfg, &plugin_set, RealModuleListener::default(), stop_rx)
}

/// Boots non-SQL roles on the pinned topology when PostgreSQL is excluded.
///
/// # Errors
///
/// Returns a topology, listener, server or admin failure.
#[cfg(not(feature = "role-sql"))]
pub fn run_topology(cfg: DaemonCfg) -> Result<()> {
  run_generic_topology(cfg)
}

/// Boots the daemon on the pinned topology applying `plugin_set` per worker core.
///
/// # Errors
///
/// Returns a topology, listener, server or admin failure.
#[cfg(feature = "role-sql")]
pub fn run_topology_with_plugin_set(cfg: DaemonCfg, plugin_set: &PluginSet) -> Result<()> {
  let (_stop_close, stop_rx) = mpmc::null_async();
  run_topology_until_with_plugin_set(cfg, plugin_set, stop_rx)
}

pub(crate) fn run_generic_topology_with_modules_and_roles<M: ServerModuleSet>(
  cfg: DaemonCfg,
  modules: &M,
  roles: ResolvedRoles,
) -> Result<()> {
  let (_stop_close, stop_rx) = mpmc::null_async();
  generic::topology_until_with_roles(cfg, ModuleServiceMask::from_set(modules), roles, stop_rx, true)
}

/// Boots the pinned topology without PostgreSQL using `modules` for non-PG services.
pub fn run_generic_topology_with_modules<M: ServerModuleSet>(
  cfg: DaemonCfg,
  modules: &M,
) -> Result<()> {
  let mask = ModuleServiceMask::from_set(modules);
  let mut engine_li = Vec::new();
  if mask.dns {
    engine_li.push(anydb_spi_type::EngineId::DNS);
  }
  if mask.mail {
    engine_li.push(anydb_spi_type::EngineId::MAIL);
  }
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &engine_li)?;
  let (_stop_close, stop_rx) = mpmc::null_async();
  generic::topology_until_with_roles(cfg, mask, roles, stop_rx, true)
}

/// Boots non-SQL roles on the pinned topology with all compiled service modules enabled.
pub fn run_generic_topology(cfg: DaemonCfg) -> Result<()> {
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;
  let (_stop_close, stop_rx) = mpmc::null_async();
  generic::topology_until_with_roles(cfg, ModuleServiceMask::all_compiled(), roles, stop_rx, true)
}

/// Boots non-SQL roles using an unpinned topology until `stop_rx` closes (for tests/dev tools).
pub fn run_generic_topology_until_unpinned(
  cfg: DaemonCfg,
  stop_rx: MAsyncRx<mpmc::Null>,
) -> Result<()> {
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;
  generic::topology_until_with_roles(cfg, ModuleServiceMask::all_compiled(), roles, stop_rx, false)
}

/// Boots non-SQL roles using an unpinned topology with a caller-supplied [`ReloadHandle`] factory.
pub fn run_generic_topology_until_unpinned_with_reload<F>(
  cfg: DaemonCfg,
  stop_rx: MAsyncRx<mpmc::Null>,
  make_reload: F,
) -> Result<()>
where
  F: FnOnce() -> ReloadHandle + Send + 'static,
{
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[])?;
  generic::topology_until_with_roles_and_reload(
    cfg,
    ModuleServiceMask::all_compiled(),
    roles,
    stop_rx,
    false,
    Some(Box::new(make_reload)),
  )
}

#[cfg(feature = "role-sql")]
pub(crate) fn run_topology_with_modules_and_roles<M: ServerModuleSet>(
  cfg: DaemonCfg,
  plugin_set: &PluginSet,
  modules: &M,
  roles: ResolvedRoles,
) -> Result<()> {
  let (_stop_close, stop_rx) = mpmc::null_async();
  pg::topology_until_with_modules_and_roles(
    cfg,
    plugin_set,
    RealModuleListener::from_set(modules),
    roles,
    stop_rx,
  )
}

/// Boots the daemon on the pinned topology applying `plugin_set` and `modules` per worker core.
///
/// # Errors
///
/// Returns a topology, listener, server or admin failure.
#[cfg(feature = "role-sql")]
pub fn run_topology_with_modules<M: ServerModuleSet>(
  cfg: DaemonCfg,
  plugin_set: &PluginSet,
  modules: &M,
) -> Result<()> {
  let mask = ModuleServiceMask::from_set(modules);
  let mut engine_li = vec![anydb_spi_type::EngineId::PG];
  if mask.dns {
    engine_li.push(anydb_spi_type::EngineId::DNS);
  }
  if mask.mail {
    engine_li.push(anydb_spi_type::EngineId::MAIL);
  }
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &engine_li)?;
  let (_stop_close, stop_rx) = mpmc::null_async();
  pg::topology_until_with_modules_and_roles(
    cfg,
    plugin_set,
    RealModuleListener::from_set(modules),
    roles,
    stop_rx,
  )
}

/// Boots the pinned topology and shuts down when `stop_rx` closes or a signal hits.
///
/// # Errors
///
/// Returns a topology, listener, server or admin failure.
#[cfg(feature = "role-sql")]
pub fn run_topology_until(cfg: DaemonCfg, stop_rx: MAsyncRx<mpmc::Null>) -> Result<()> {
  let plugin_set = builtin_plugin_set();
  run_topology_until_with_plugin_set(cfg, &plugin_set, stop_rx)
}

/// Boots the pinned topology with `plugin_set` and shuts down when `stop_rx` closes or a signal hits.
///
/// # Errors
///
/// Returns a topology, listener, server or admin failure.
#[cfg(feature = "role-sql")]
pub fn run_topology_until_with_plugin_set(
  cfg: DaemonCfg,
  plugin_set: &PluginSet,
  stop_rx: MAsyncRx<mpmc::Null>,
) -> Result<()> {
  pg::topology_until_with_plugin_set(cfg, plugin_set, stop_rx)
}

/// Serves the enabled engine listeners until `stop` becomes hit with default built-in plugins.
///
/// # Errors
///
/// Returns the first listener or server failure.
#[cfg(feature = "role-sql")]
pub async fn serve(cfg: DaemonCfg, stop: Shutdown) -> Result<()> {
  serve_with_plugin_set(cfg, builtin_plugin_set(), stop).await
}

/// Serves the enabled engine listeners applying `plugin_set` until `stop` hits.
///
/// # Errors
///
/// Returns the first listener or server failure.
#[cfg(feature = "role-sql")]
pub async fn serve_with_plugin_set(
  cfg: DaemonCfg,
  plugin_set: PluginSet,
  stop: Shutdown,
) -> Result<()> {
  pg::serve_with_plugin_set(cfg, plugin_set, stop).await
}
