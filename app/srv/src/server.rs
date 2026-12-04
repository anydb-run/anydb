//! Per-core daemon assembly: engine listeners, admin endpoint and drain.
//!
//! The public entry points live here for every feature set. The PostgreSQL
//! feature adds the wire server and admin endpoint in [`pg`], while
//! [`generic`] binds the remaining enabled [`EngineModuleSpi`] descriptors on
//! their default ports so a `pg,valkey` (or fully enabled) build serves every
//! protocol from one shared `hio` event loop.
//!
//! [`EngineModuleSpi`]: anydb_engine_spi::EngineModuleSpi

use core::cell::Cell;
use std::rc::Rc;

use anydb::plugin::builtin_plugin_set;
use anydb_net::Shutdown;
use anydb_plugin_spi::PluginSet;
use hio::{
  chan::{MAsyncRx, mpmc},
  signal::{Control, ControlEvent},
  spawn_local, try_current_driver,
};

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
  run_with_plugins(cfg, builtin_plugin_set()).await
}

/// Runs the daemon until a shutdown signal or manual trigger with custom `plugin_set`.
///
/// # Errors
///
/// Returns the first listener or server failure.
pub async fn run_with_plugins(cfg: DaemonCfg, plugin_set: PluginSet) -> Result<()> {
  let stop = Shutdown::new();
  let reload_gen = Rc::new(Cell::new(0_u64));
  if !install_control(stop.clone(), Rc::clone(&reload_gen)) {
    log::warn!("anydbd: no signal driver; SIGTERM handling is unavailable");
  }
  serve_with_plugins(cfg, plugin_set, stop).await
}

/// Boots the non-mock daemon on the pinned topology with default built-in plugins.
///
/// # Errors
///
/// Returns a topology, listener, server or admin failure.
pub fn run_topology(cfg: DaemonCfg) -> Result<()> {
  let plugins = builtin_plugin_set();
  run_topology_with_plugins(cfg, &plugins)
}

/// Boots the non-mock daemon on the pinned topology applying `plugin_set` per worker core.
///
/// # Errors
///
/// Returns a topology, listener, server or admin failure.
pub fn run_topology_with_plugins(cfg: DaemonCfg, plugin_set: &PluginSet) -> Result<()> {
  let (_stop_close, stop_rx) = mpmc::null_async();
  run_topology_until_with_plugins(cfg, plugin_set, stop_rx)
}

/// Boots the pinned topology with default plugins and shuts down when `stop_rx` closes or a signal hits.
///
/// # Errors
///
/// Returns a topology, listener, server or admin failure.
pub fn run_topology_until(cfg: DaemonCfg, stop_rx: MAsyncRx<mpmc::Null>) -> Result<()> {
  let plugins = builtin_plugin_set();
  run_topology_until_with_plugins(cfg, &plugins, stop_rx)
}

/// Boots the pinned topology with `plugin_set` and shuts down when `stop_rx` closes or a signal hits.
///
/// # Errors
///
/// Returns a topology, listener, server or admin failure.
pub fn run_topology_until_with_plugins(
  cfg: DaemonCfg,
  plugin_set: &PluginSet,
  stop_rx: MAsyncRx<mpmc::Null>,
) -> Result<()> {
  #[cfg(feature = "pg")]
  {
    pg::topology_until_with_plugins(cfg, plugin_set, stop_rx)
  }
  #[cfg(not(feature = "pg"))]
  {
    generic::topology_until_with_plugins(cfg, plugin_set, stop_rx)
  }
}

/// Serves the enabled engine listeners until `stop` becomes hit with default built-in plugins.
///
/// # Errors
///
/// Returns the first listener or server failure.
pub async fn serve(cfg: DaemonCfg, stop: Shutdown) -> Result<()> {
  serve_with_plugins(cfg, builtin_plugin_set(), stop).await
}

/// Serves the enabled engine listeners applying `plugin_set` until `stop` hits.
///
/// # Errors
///
/// Returns the first listener or server failure.
pub async fn serve_with_plugins(
  cfg: DaemonCfg,
  plugin_set: PluginSet,
  stop: Shutdown,
) -> Result<()> {
  #[cfg(feature = "pg")]
  {
    pg::serve_with_plugins(cfg, plugin_set, stop).await
  }
  #[cfg(not(feature = "pg"))]
  {
    generic::serve_with_plugins(cfg, &plugin_set, stop).await
  }
}

/// Bridges process signals into `stop`, bumping `reload_gen` on `SIGHUP`.
///
/// The control channel keeps shutdown and reload on one entry point for the
/// single-runtime and pinned-topology paths. Returns `false` when neither the
/// control channel nor the raw signal handler could be installed.
pub(crate) fn install_control(stop: Shutdown, reload_gen: Rc<Cell<u64>>) -> bool {
  match try_current_driver().and_then(|driver| Control::open(driver).ok()) {
    Some(control) => {
      spawn_local(async move {
        loop {
          match control.recv().await {
            Ok(ControlEvent::Shutdown(_)) => {
              stop.trigger();
              break;
            }
            Ok(ControlEvent::Reload) => {
              reload_gen.set(reload_gen.get().saturating_add(1));
            }
            Err(_) => break,
          }
        }
      });
      true
    }
    None => stop.arm(),
  }
}
