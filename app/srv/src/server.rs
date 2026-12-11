//! Per-core daemon assembly: engine listeners, admin endpoint and drain.
//!
//! The public entry points live here for every feature set. Every engine
//! combination shares one [`ServerBootstrap`] lifecycle: the PostgreSQL feature
//! adds the wire server in [`pg`], while [`generic`] binds the remaining enabled
//! engine module descriptors on their default ports so a `pg,valkey` (or fully
//! enabled) build serves every protocol from one shared `hio` event loop.
//!
//! [`ServerBootstrap`]: bootstrap::ServerBootstrap

#[cfg(feature = "pg")]
use anydb_base::EngineKind;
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
pub mod lease;
#[cfg(feature = "pg")]
pub mod pg;
pub mod scope;
pub mod stat;
#[cfg(any(feature = "pg", feature = "valkey"))]
pub mod usage;
pub use bootstrap::ListenerHandle;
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
  if !install_control(stop.clone()) {
    log::warn!("anydbd: no signal driver; SIGTERM handling is unavailable");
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
  if !install_control(stop.clone()) {
    log::warn!("anydbd: no signal driver; SIGTERM handling is unavailable");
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
    if pg_listener_enabled(&cfg) {
      let plugin_set = builtin_plugin_set();
      return run_topology_until_with_plugin_set(cfg, &plugin_set, stop_rx);
    }
    generic::topology_until(cfg, stop_rx)
  }
  #[cfg(not(feature = "pg"))]
  {
    generic::topology_until(cfg, stop_rx)
  }
}

/// Whether this build and configuration should assemble the PostgreSQL path.
#[cfg(feature = "pg")]
fn pg_listener_enabled(cfg: &DaemonCfg) -> bool {
  cfg
    .engine_cfg(EngineKind::Pg)
    .is_some_and(|cfg| cfg.enabled)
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
    if pg_listener_enabled(&cfg) {
      return serve_with_plugin_set(cfg, builtin_plugin_set(), stop).await;
    }
    generic::serve(cfg, stop).await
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

/// Arms the process shutdown signals on the current core.
///
/// One watch per process is enough: every worker observes the shared internal
/// stop broadcast, so a machine with more cores than signal wake descriptors
/// still stops cleanly. Returns `false` when no hio runtime is current.
pub(crate) fn install_control(stop: Shutdown) -> bool {
  stop.arm()
}
