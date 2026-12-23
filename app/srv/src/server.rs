//! Per-core daemon assembly: engine listeners, admin endpoint and drain.

pub(crate) use anydb_base::cold_pin as pinned;
use anydb_net::Shutdown;
use anydb_plugin::builtin_plugin_set;
use anydb_plugin_core::PluginSet;
use anydb_spi_proto::ServerModuleSet;
use hio_chan::{MAsyncRx, mpmc};

use crate::{config::DaemonCfg, error::Result};

pub mod admin_uds;
pub mod bootstrap;
mod generic;
pub(crate) mod hook;
pub mod lease;
pub mod pg;
pub mod scope;
pub mod stat;
pub use bootstrap::ListenerHandle;
pub use generic::{
  ModuleCoreCtx, ModuleListener, ModuleServiceMask, RealModuleListener, cluster_node_id,
  lease_core_id, worker_node_id,
};
pub use lease::{LeaseAuth, spawn_lease_renew_task};
pub use pg::serve_instance;
pub use scope::ModuleScope;

/// Runs the daemon until a shutdown signal or manual trigger with default built-in plugins.
///
/// # Errors
///
/// Returns the first listener or server failure.
pub async fn run(cfg: DaemonCfg) -> Result<()> {
  let stop = Shutdown::new();
  if let Err(err) = stop.arm() {
    log::warn!("anydbd: SIGTERM handling is unavailable: {err}");
  }
  serve(cfg, stop).await
}

/// Boots the daemon on the pinned topology with default built-in plugins.
///
/// # Errors
///
/// Returns a topology, listener, server or admin failure.
pub fn run_topology(cfg: DaemonCfg) -> Result<()> {
  let (_stop_close, stop_rx) = mpmc::null_async();
  run_topology_until(cfg, stop_rx)
}

/// Boots the daemon on the pinned topology applying `plugin_set` per worker core.
///
/// # Errors
///
/// Returns a topology, listener, server or admin failure.
pub fn run_topology_with_plugin_set(cfg: DaemonCfg, plugin_set: &PluginSet) -> Result<()> {
  let (_stop_close, stop_rx) = mpmc::null_async();
  run_topology_until_with_plugin_set(cfg, plugin_set, stop_rx)
}

/// Boots the pinned topology without PostgreSQL using `modules` for non-PG services.
pub fn run_generic_topology_with_modules<M: ServerModuleSet>(
  cfg: DaemonCfg,
  modules: &M,
) -> Result<()> {
  let (_stop_close, stop_rx) = mpmc::null_async();
  generic::topology_until_with_mask(cfg, ModuleServiceMask::from_set(modules), stop_rx)
}

pub fn run_generic_topology(cfg: DaemonCfg) -> Result<()> {
  let (_stop_close, stop_rx) = mpmc::null_async();
  generic::topology_until_with_mask(cfg, ModuleServiceMask::all_compiled(), stop_rx)
}

/// Boots the daemon on the pinned topology applying `plugin_set` and `modules` per worker core.
///
/// # Errors
///
/// Returns a topology, listener, server or admin failure.
pub fn run_topology_with_modules<M: ServerModuleSet>(
  cfg: DaemonCfg,
  plugin_set: &PluginSet,
  modules: &M,
) -> Result<()> {
  let (_stop_close, stop_rx) = mpmc::null_async();
  pg::topology_until_with_modules(
    cfg,
    plugin_set,
    RealModuleListener::from_set(modules),
    stop_rx,
  )
}

/// Boots the pinned topology and shuts down when `stop_rx` closes or a signal hits.
///
/// # Errors
///
/// Returns a topology, listener, server or admin failure.
pub fn run_topology_until(cfg: DaemonCfg, stop_rx: MAsyncRx<mpmc::Null>) -> Result<()> {
  let plugin_set = builtin_plugin_set();
  run_topology_until_with_plugin_set(cfg, &plugin_set, stop_rx)
}

/// Boots the pinned topology with `plugin_set` and shuts down when `stop_rx` closes or a signal hits.
///
/// # Errors
///
/// Returns a topology, listener, server or admin failure.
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
pub async fn serve(cfg: DaemonCfg, stop: Shutdown) -> Result<()> {
  serve_with_plugin_set(cfg, builtin_plugin_set(), stop).await
}

/// Serves the enabled engine listeners applying `plugin_set` until `stop` hits.
///
/// # Errors
///
/// Returns the first listener or server failure.
pub async fn serve_with_plugin_set(
  cfg: DaemonCfg,
  plugin_set: PluginSet,
  stop: Shutdown,
) -> Result<()> {
  pg::serve_with_plugin_set(cfg, plugin_set, stop).await
}
