//! Per-core daemon assembly: engine listeners, admin endpoint and drain.
//!
//! The public entry points live here for every feature set. The PostgreSQL
//! feature adds the wire server in [`pg`], while [`generic`] binds the remaining
//! enabled engine module descriptors on their default ports so a `pg,valkey`
//! (or fully enabled) build serves every protocol from one shared `hio` event
//! loop.

use anydb_net::Shutdown;
use anydb_plugin::builtin_plugin_set;
use anydb_plugin_spi::PluginSet;
use hio::chan::{MAsyncRx, mpmc};

use crate::{config::DaemonCfg, error::Result};

mod generic;
#[cfg(feature = "pg")]
mod pg;
#[cfg(feature = "pg")]
pub use pg::TikvOpener;

/// Runs the daemon until a shutdown signal or manual trigger with default built-in plugins.
///
/// # Errors
///
/// Returns the first listener or server failure.
pub async fn run(cfg: DaemonCfg) -> Result<()> {
  run_with_plugin_set(cfg, builtin_plugin_set()).await
}

/// Runs the daemon until a shutdown signal or manual trigger with custom `plugin_set`.
///
/// # Errors
///
/// Returns the first listener or server failure.
pub async fn run_with_plugin_set(cfg: DaemonCfg, plugin_set: PluginSet) -> Result<()> {
  let stop = Shutdown::new();
  if !install_control(stop.clone()) {
    log::warn!("anydbd: no signal driver; SIGTERM handling is unavailable");
  }
  serve_with_plugin_set(cfg, plugin_set, stop).await
}

/// Boots the non-mock daemon on the pinned topology with default built-in plugins.
///
/// # Errors
///
/// Returns a topology, listener, server or admin failure.
pub fn run_topology(cfg: DaemonCfg) -> Result<()> {
  let plugin_set = builtin_plugin_set();
  run_topology_with_plugin_set(cfg, &plugin_set)
}

/// Boots the non-mock daemon on the pinned topology applying `plugin_set` per worker core.
///
/// # Errors
///
/// Returns a topology, listener, server or admin failure.
pub fn run_topology_with_plugin_set(cfg: DaemonCfg, plugin_set: &PluginSet) -> Result<()> {
  let (_stop_close, stop_rx) = mpmc::null_async();
  run_topology_until_with_plugin_set(cfg, plugin_set, stop_rx)
}

/// Boots the pinned topology with default plugins and shuts down when `stop_rx` closes or a signal hits.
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
  #[cfg(feature = "pg")]
  {
    pg::topology_until_with_plugin_set(cfg, plugin_set, stop_rx)
  }
  #[cfg(not(feature = "pg"))]
  {
    generic::topology_until_with_plugin_set(cfg, plugin_set, stop_rx)
  }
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
  #[cfg(feature = "pg")]
  {
    pg::serve_with_plugin_set(cfg, plugin_set, stop).await
  }
  #[cfg(not(feature = "pg"))]
  {
    generic::serve_with_plugin_set(cfg, &plugin_set, stop).await
  }
}

/// Arms the process shutdown signals on the current core.
///
/// One watch per process is enough: every worker observes the shared internal
/// stop broadcast, so a machine with more cores than signal wake descriptors
/// still stops cleanly. Returns `false` when no hio runtime is current.
pub(crate) fn install_control(stop: Shutdown) -> bool {
  stop.arm()
}
