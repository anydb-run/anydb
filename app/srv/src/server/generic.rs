//! Non-PostgreSQL engine listener assembly.
//!
//! Every engine enabled by Cargo features binds its own [`NetListener`] on its
//! [`EngineModuleDesc::default_port`], and all enabled protocols share one `hio`
//! event loop. Protocol handling is supplied by the engine's own server crate in
//! a later wave; this assembly keeps the static module registration executable.

#[cfg(not(feature = "pg"))]
use core::cell::Cell;
use std::net::SocketAddr;
#[cfg(not(feature = "pg"))]
use std::rc::Rc;

use anydb::{EngineModuleDesc, module_li};
use anydb_base::EngineKind;
use anydb_net::{ListenerCfg, NetListener, Shutdown};
#[cfg(not(feature = "pg"))]
use anydb_plugin_spi::PluginSet;
use hio::{Either, JoinHandle, net::current_net_core, select, spawn_local};
#[cfg(not(feature = "pg"))]
use hio::{
  chan::{MAsyncRx, mpmc},
  topo::Placement,
};

use crate::{
  config::DaemonCfg,
  error::{Error, Result},
};

/// Binds one placeholder listener for `desc` on its default protocol port.
pub(crate) fn spawn_listener(
  addr: SocketAddr,
  desc: EngineModuleDesc,
  stop: &Shutdown,
) -> Result<JoinHandle<Result<()>>> {
  let core = current_net_core();
  let listener = NetListener::bind_tcp(core, addr, ListenerCfg::default())
    .map_err(|err| Error::Server(format!("{} listener bind failed: {err}", desc.kind)))?;
  let worker_stop = stop.clone();
  Ok(spawn_local(async move {
    loop {
      match select(listener.accept_plain(), worker_stop.wait()).await {
        Either::Left(Ok(conn)) => drop(conn),
        Either::Left(Err(err)) => {
          return Err(Error::Server(format!("{} accept failed: {err}", desc.kind)));
        }
        Either::Right(()) => return Ok(()),
      }
    }
  }))
}

/// Binds one listener per enabled engine module, skipping the PostgreSQL module
/// because its wire server owns that port.
pub(crate) fn spawn_module_listener_li(
  cfg: &DaemonCfg,
  stop: &Shutdown,
) -> Result<Vec<JoinHandle<Result<()>>>> {
  let mut handle_li = Vec::new();
  for desc in module_li() {
    if desc.kind == EngineKind::Pg {
      continue;
    }
    let Some(engine_cfg) = cfg.engine_cfg(desc.kind) else {
      continue;
    };
    if !engine_cfg.enabled {
      continue;
    }
    handle_li.push(spawn_listener(engine_cfg.plain_listen, desc, stop)?);
  }
  Ok(handle_li)
}

#[cfg(not(feature = "pg"))]
/// Binds one `SO_REUSEPORT` listener per enabled engine and serves them until
/// `stop` becomes hit.
async fn serve_core(cfg: &DaemonCfg, stop: &Shutdown) -> Result<()> {
  let handle_li = match spawn_module_listener_li(cfg, stop) {
    Ok(handle_li) => handle_li,
    Err(err) => {
      stop.trigger();
      return Err(err);
    }
  };
  let mut failure = None;
  for handle in handle_li {
    match handle.await {
      Ok(Ok(())) => {}
      Ok(Err(err)) => {
        stop.trigger();
        failure.get_or_insert(err);
      }
      Err(err) => {
        stop.trigger();
        failure.get_or_insert_with(|| Error::Server(err.to_string()));
      }
    }
  }
  match failure {
    Some(err) => Err(err),
    None => Ok(()),
  }
}

#[cfg(not(feature = "pg"))]
/// Serves every enabled engine listener until `stop` becomes hit.
///
/// Each configured worker core gets its own `SO_REUSEPORT` listener per
/// protocol, mirroring the PostgreSQL worker layout.
pub(crate) async fn serve_with_plugins(
  cfg: DaemonCfg,
  plugin_set: &PluginSet,
  stop: Shutdown,
) -> Result<()> {
  if !plugin_set.is_empty() {
    log::warn!(
      "anydbd: {} Rust plugin entries require the pg feature and are not applied",
      plugin_set.len()
    );
  }
  let worker_cnt = cfg.engine.worker_core_cnt.max(1);
  let mut handle_li = Vec::with_capacity(worker_cnt);
  for _ in 0..worker_cnt {
    let worker_cfg = cfg.clone();
    let worker_stop = stop.clone();
    handle_li.push(spawn_local(async move {
      serve_core(&worker_cfg, &worker_stop).await
    }));
  }
  let mut failure = None;
  for handle in handle_li {
    match handle.await {
      Ok(Ok(())) => {}
      Ok(Err(err)) => {
        stop.trigger();
        failure.get_or_insert(err);
      }
      Err(err) => {
        stop.trigger();
        failure.get_or_insert_with(|| Error::Server(err.to_string()));
      }
    }
  }
  match failure {
    Some(err) => Err(err),
    None => Ok(()),
  }
}

#[cfg(not(feature = "pg"))]
/// Boots one pinned worker core per `worker_core_cnt` and serves the enabled
/// engine listeners until `stop_rx` closes or a signal hits.
pub(crate) fn topology_until_with_plugins(
  cfg: DaemonCfg,
  plugin_set: &PluginSet,
  stop_rx: MAsyncRx<mpmc::Null>,
) -> Result<()> {
  let worker_cnt = cfg.engine.worker_core_cnt.max(1);
  let place = if cfg.engine.pin_cpu_li.is_empty() {
    Placement::Auto
  } else {
    Placement::PinList(cfg.engine.pin_cpu_li.clone())
  };
  let outcome_li = hio::run_each(worker_cnt, place, move |_ctx| {
    let worker_cfg = cfg.clone();
    let worker_stop = stop_rx.clone();
    async move {
      let stop = Shutdown::new();
      if !super::install_control(stop.clone(), Rc::new(Cell::new(0_u64))) {
        log::warn!("anydbd: no signal driver; SIGTERM handling is unavailable");
      }
      let watch = stop.clone();
      spawn_local(async move {
        let _ = worker_stop.recv().await;
        watch.trigger();
      });
      if !plugin_set.is_empty() {
        log::warn!(
          "anydbd: {} Rust plugin entries require the pg feature and are not applied",
          plugin_set.len()
        );
      }
      serve_core(&worker_cfg, &stop)
        .await
        .map_err(|err| err.to_string())
    }
  })
  .map_err(|err| Error::Server(format!("topology boot failed: {err}")))?;
  for outcome in outcome_li {
    if let Err(err) = outcome {
      return Err(Error::Server(err));
    }
  }
  Ok(())
}
