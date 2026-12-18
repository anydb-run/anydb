//! Per-core daemon assembly: engine listeners, admin endpoint and drain.

pub(crate) use anydb_base::cold_pin as pinned;
use anydb_net::Shutdown;
use anydb_plugin::builtin_plugin_set;
use anydb_plugin_spi::PluginSet;
use hio::chan::{MAsyncRx, mpmc};

use crate::{config::DaemonCfg, error::Result};

pub mod bootstrap;
mod generic;
pub(crate) mod hook;
pub mod lease;
pub mod ledger;
pub mod pg;
mod policy;
pub mod scope;
pub mod stat;
pub mod usage;
pub use bootstrap::ListenerHandle;
pub use generic::{
  ModuleCoreCtx, ModuleListener, RealModuleListener, cluster_node_id, lease_core_id,
};
pub use lease::{LeaseAuth, spawn_lease_renew_task};
pub use pg::{TikvOpener, serve_instance};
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

/// Runs the daemon until a shutdown signal or manual trigger with custom `plugin_set`.
///
/// # Errors
///
/// Returns the first listener or server failure.
pub async fn run_with_plugin_set(cfg: DaemonCfg, plugin_set: PluginSet) -> Result<()> {
  let stop = Shutdown::new();
  if let Err(err) = stop.arm() {
    log::warn!("anydbd: SIGTERM handling is unavailable: {err}");
  }
  serve_with_plugin_set(cfg, plugin_set, stop).await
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

pub fn run_generic_topology(cfg: DaemonCfg) -> Result<()> {
  let (_stop_close, stop_rx) = mpmc::null_async();
  generic::topology_until(cfg, stop_rx)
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
