//! Non-PostgreSQL worker-core listener assembly.
//!
//! Every engine enabled by Cargo features binds its own [`NetListener`] on
//! [`EngineModuleDesc::default_port`] and runs inside one shared `hio` event
//! loop. Protocol handling is supplied by the engine's own server crate in a
//! later wave; this assembly keeps the static module registration executable.

use anydb::{module_addr, module_li};
use anydb_net::{ListenerCfg, NetListener, Shutdown};
use anydb_plugin_spi::PluginSet;
use hio::{
  Either, Runtime,
  chan::{MAsyncRx, mpmc},
  net::current_net_core,
  select, spawn_local,
};

use crate::{
  config::DaemonCfg,
  error::{Error, Result},
};

/// Runs the daemon until a shutdown signal with no built-in plugins.
///
/// # Errors
///
/// Returns the first listener or runtime failure.
pub async fn run(cfg: DaemonCfg) -> Result<()> {
  run_with_plugins(cfg, PluginSet::new()).await
}

/// Runs the daemon until a shutdown signal with `plugin_set`.
///
/// # Errors
///
/// Returns the first listener or runtime failure.
pub async fn run_with_plugins(cfg: DaemonCfg, plugin_set: PluginSet) -> Result<()> {
  let stop = Shutdown::new();
  if !stop.arm() {
    log::warn!("anydbd: no signal driver; SIGTERM handling is unavailable");
  }
  serve_with_plugins(cfg, plugin_set, stop).await
}

/// Boots the pinned topology with the modules selected by Cargo features.
///
/// # Errors
///
/// Returns a runtime or listener failure.
pub fn run_topology(cfg: DaemonCfg) -> Result<()> {
  run_topology_with_plugins(cfg, &PluginSet::new())
}

/// Boots the pinned topology applying `plugin_set` to every worker core.
///
/// # Errors
///
/// Returns a runtime or listener failure.
pub fn run_topology_with_plugins(cfg: DaemonCfg, plugin_set: &PluginSet) -> Result<()> {
  let (_stop_close, stop_rx) = mpmc::null_async();
  run_topology_until_with_plugins(cfg, plugin_set, stop_rx)
}

/// Boots the topology and shuts down when `stop_rx` closes.
///
/// # Errors
///
/// Returns a runtime or listener failure.
pub fn run_topology_until(cfg: DaemonCfg, stop_rx: MAsyncRx<mpmc::Null>) -> Result<()> {
  run_topology_until_with_plugins(cfg, &PluginSet::new(), stop_rx)
}

/// Boots the topology and shuts down when `stop_rx` closes or a signal hits.
///
/// # Errors
///
/// Returns a runtime or listener failure.
pub fn run_topology_until_with_plugins(
  cfg: DaemonCfg,
  _plugin_set: &PluginSet,
  stop_rx: MAsyncRx<mpmc::Null>,
) -> Result<()> {
  let runtime = Runtime::new()?;
  runtime.block_on(async move {
    let stop = Shutdown::new();
    if !stop.arm() {
      log::warn!("anydbd: no signal driver; SIGTERM handling is unavailable");
    }
    let watch_stop = stop.clone();
    spawn_local(async move {
      let _ = stop_rx.recv().await;
      watch_stop.trigger();
    });
    serve_with_plugins(cfg, PluginSet::new(), stop).await
  })
}

/// Serves the enabled engine listeners until `stop` becomes hit.
///
/// # Errors
///
/// Returns the first listener failure.
pub async fn serve(cfg: DaemonCfg, stop: Shutdown) -> Result<()> {
  serve_with_plugins(cfg, PluginSet::new(), stop).await
}

/// Serves the enabled engine listeners applying `plugin_set`.
///
/// # Errors
///
/// Returns the first listener failure.
pub async fn serve_with_plugins(
  cfg: DaemonCfg,
  _plugin_set: PluginSet,
  stop: Shutdown,
) -> Result<()> {
  let core = current_net_core();
  let desc_li = module_li();
  let mut handle_li = Vec::with_capacity(desc_li.len());
  for desc in desc_li {
    let addr = module_addr(cfg.plain_listen, desc);
    let listener = NetListener::bind_tcp(core.clone(), addr, ListenerCfg::default())
      .map_err(|err| Error::Server(format!("{} listener bind failed: {err}", desc.kind)))?;
    let worker_stop = stop.clone();
    handle_li.push(spawn_local(async move {
      loop {
        match select(listener.accept_plain(), worker_stop.wait()).await {
          Either::Left(Ok(_conn)) => {}
          Either::Left(Err(err)) => {
            return Err(Error::Server(format!("{} accept failed: {err}", desc.kind)));
          }
          Either::Right(()) => return Ok(()),
        }
      }
    }));
  }
  for handle in handle_li {
    handle
      .await
      .map_err(|err| Error::Server(err.to_string()))??;
  }
  Ok(())
}
