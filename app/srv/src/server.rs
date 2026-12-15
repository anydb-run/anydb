//! Per-core daemon assembly: engine listeners, admin endpoint and drain.
//!
//! The public entry points live here for every feature set. Each build selects
//! exactly one core-level launcher: with the `pg` feature every configuration
//! runs the pinned `worker_core_cnt + 1` topology from [`pg`], whose workers
//! bind the PostgreSQL wire server when it is enabled and hand every other
//! engine module to [`generic`]; without `pg` the module-only topology of
//! [`generic`] binds the enabled engines on their default ports. A `pg,valkey`
//! (or fully enabled) build therefore serves every protocol from one topology
//! with one shared [`ServerBootstrap`] lifecycle.
//!
//! [`ServerBootstrap`]: bootstrap::ServerBootstrap

use anydb_net::Shutdown;
#[cfg(feature = "pg")]
use anydb_plugin::builtin_plugin_set;
#[cfg(feature = "pg")]
use anydb_plugin_spi::PluginSet;
use hio::chan::{MAsyncRx, mpmc};

use crate::{config::DaemonCfg, error::Result};

pub mod bootstrap;
mod generic;
#[cfg(any(feature = "pg", feature = "valkey", feature = "mariadb"))]
pub(crate) mod hook;
#[cfg(any(feature = "pg", feature = "valkey", feature = "mariadb"))]
pub mod lease;
#[cfg(feature = "valkey")]
pub mod mesh;
#[cfg(feature = "pg")]
pub mod pg;
#[cfg(any(feature = "pg", feature = "valkey"))]
mod policy;
pub mod scope;
pub mod stat;
#[cfg(any(feature = "pg", feature = "valkey", feature = "mariadb"))]
pub mod usage;
pub use bootstrap::ListenerHandle;
#[cfg(feature = "valkey")]
#[doc(hidden)]
pub use generic::gc_pace_until;
#[cfg(any(feature = "valkey", feature = "oracle"))]
pub use generic::tls_acceptor;
#[cfg(feature = "valkey")]
pub use generic::valkey_server;
pub use generic::{
  ModuleCoreCtx, ModuleListener, RealModuleListener, cluster_node_id, lease_core_id,
};
#[cfg(feature = "oracle")]
pub use generic::{spawn_placeholder_listener, spawn_placeholder_tls_listener};
#[cfg(any(feature = "pg", feature = "valkey", feature = "mariadb"))]
pub use lease::{LeaseAuth, spawn_lease_renew_task};
#[cfg(feature = "pg")]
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
#[cfg(feature = "pg")]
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
#[cfg(feature = "pg")]
pub fn run_topology_with_plugin_set(cfg: DaemonCfg, plugin_set: &PluginSet) -> Result<()> {
  let (_stop_close, stop_rx) = mpmc::null_async();
  run_topology_until_with_plugin_set(cfg, plugin_set, stop_rx)
}

/// Boots the pinned topology and shuts down when `stop_rx` closes or a signal hits.
///
/// # Errors
///
/// Returns a topology, listener, server or admin failure.
pub fn run_topology_until(cfg: DaemonCfg, stop_rx: MAsyncRx<mpmc::Null>) -> Result<()> {
  #[cfg(feature = "pg")]
  {
    let plugin_set = builtin_plugin_set();
    run_topology_until_with_plugin_set(cfg, &plugin_set, stop_rx)
  }
  #[cfg(not(feature = "pg"))]
  {
    generic::topology_until(cfg, stop_rx)
  }
}

/// Boots the pinned topology with `plugin_set` and shuts down when `stop_rx` closes or a signal hits.
///
/// # Errors
///
/// Returns a topology, listener, server or admin failure.
#[cfg(feature = "pg")]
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
  #[cfg(feature = "pg")]
  {
    serve_with_plugin_set(cfg, builtin_plugin_set(), stop).await
  }
  #[cfg(not(feature = "pg"))]
  {
    generic::serve(cfg, stop).await
  }
}

/// Serves the enabled engine listeners applying `plugin_set` until `stop` hits.
///
/// # Errors
///
/// Returns the first listener or server failure.
#[cfg(feature = "pg")]
pub async fn serve_with_plugin_set(
  cfg: DaemonCfg,
  plugin_set: PluginSet,
  stop: Shutdown,
) -> Result<()> {
  pg::serve_with_plugin_set(cfg, plugin_set, stop).await
}
