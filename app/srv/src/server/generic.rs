//! Non-PostgreSQL engine listener assembly.
//!
//! Every engine enabled by Cargo features binds its own [`NetListener`] on its
//! [`EngineModuleDesc::default_port`], and all enabled protocols share one `hio`
//! event loop. Protocol handling is supplied by the engine's own server crate in
//! a later wave; this assembly keeps the static module registration executable.

use std::net::SocketAddr;
#[cfg(not(feature = "pg"))]
use std::process;
#[cfg(not(feature = "pg"))]
use std::rc::Rc;

#[cfg(not(feature = "pg"))]
use anydb::RuntimeMetric;
use anydb::module_li;
use anydb_base::EngineKind;
use anydb_net::{ListenerCfg, NetListener, Shutdown, TlsAcceptorSlot, TlsSource};
use hio::{Either, net::current_net_core, select, spawn_local};
#[cfg(not(feature = "pg"))]
use hio::{
  chan::{MAsyncRx, mpmc},
  topo::Placement,
};

#[cfg(not(feature = "pg"))]
use crate::{
  admin::{CoreStatReport, http::AdminState},
  server::{
    bootstrap::{ServerBootstrap, spawn_signal_fanout, spawn_stop_bridge},
    stat::spawn_stat_reporter,
  },
};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  net_tune::listener_cfg,
  server::bootstrap::ListenerHandle,
};

#[cfg(feature = "mariadb")]
#[path = "mariadb.rs"]
mod mariadb;

#[cfg(feature = "valkey")]
#[path = "valkey.rs"]
mod valkey;

/// Number of per-engine lease slots reserved for one worker core.
const LEASE_SLOT_CNT: u32 = 4;

/// Cluster node identifier stamped into durable quota slices.
///
/// An explicit `node_id` wins. Otherwise a process-wide non-zero value keeps
/// independent compute nodes from silently sharing the default identity.
#[cfg(not(feature = "pg"))]
pub(super) fn cluster_node_id(cfg: &DaemonCfg) -> u32 {
  cfg.engine.node_id.unwrap_or_else(|| process::id().max(1))
}

/// Encodes one worker core and engine into a process-unique lease slot.
///
/// Each engine of a core owns a fixed slot, so the encoded value feeds
/// `worker_node_id` with a distinct low half per engine. A multi-engine or
/// multi-core daemon therefore never shares one `SYS_CONN_LEASE` slice key
/// between two listeners.
///
/// # Errors
///
/// Returns [`Error::Invalid`] when `core_id * LEASE_SLOT_CNT` overflows.
pub fn lease_core_id(core_id: u32, engine: EngineKind) -> Result<u32> {
  core_id
    .checked_mul(LEASE_SLOT_CNT)
    .and_then(|base| base.checked_add(engine as u32))
    .ok_or_else(|| {
      Error::Invalid(String::from(
        "worker core id overflows the connection lease slot space",
      ))
    })
}

/// Binds one placeholder listener on its protocol port.
pub(crate) fn spawn_listener(addr: SocketAddr, stop: &Shutdown) -> Result<ListenerHandle> {
  spawn_plain_listener(addr, listener_cfg(), stop)
}

/// Binds one plaintext placeholder listener with explicit socket tuning.
fn spawn_plain_listener(
  addr: SocketAddr,
  cfg: ListenerCfg,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  let core = current_net_core();
  let listener = NetListener::bind_tcp(core, addr, cfg).map_err(Error::Net)?;
  let worker_stop = stop.clone();
  Ok(spawn_local(async move {
    let result = loop {
      match select(listener.accept_plain(), worker_stop.wait()).await {
        Either::Left(Ok(conn)) => drop(conn),
        Either::Left(Err(err)) => break Err(Error::Net(err)),
        Either::Right(()) => break Ok(()),
      }
    };
    if result.is_err() {
      worker_stop.trigger();
    }
    result
  }))
}

/// Binds one dedicated TLS placeholder listener.
fn spawn_tls_listener(
  addr: SocketAddr,
  slot: TlsAcceptorSlot,
  stop: &Shutdown,
) -> Result<ListenerHandle> {
  let core = current_net_core();
  let listener = NetListener::bind_tcp(core, addr, listener_cfg()).map_err(Error::Net)?;
  let worker_stop = stop.clone();
  Ok(spawn_local(async move {
    let result = loop {
      match select(listener.accept_tls(&slot), worker_stop.wait()).await {
        Either::Left(Ok(conn)) => drop(conn),
        Either::Left(Err(err)) => break Err(Error::Net(err)),
        Either::Right(()) => break Ok(()),
      }
    };
    if result.is_err() {
      worker_stop.trigger();
    }
    result
  }))
}

/// Builds the certificate source shared by every enabled engine.
fn tls_source(cfg: &DaemonCfg) -> Result<TlsSource> {
  match (&cfg.engine.tls_cert, &cfg.engine.tls_key) {
    (Some(cert), Some(key)) => Ok(TlsSource::pem(
      cert.to_string_lossy().into_owned(),
      key.to_string_lossy().into_owned(),
    )),
    _ => Err(Error::Invalid(String::from(
      "a TLS listener requires tls_cert and tls_key",
    ))),
  }
}

/// Returns the acceptor slot shared by every TLS listener of this core.
///
/// The certificate material is identical across engines, so the SIGHUP reload
/// watch is armed exactly once per core.
pub(crate) fn tls_acceptor(
  cfg: &DaemonCfg,
  slot: &mut Option<TlsAcceptorSlot>,
) -> Result<TlsAcceptorSlot> {
  if let Some(slot) = slot {
    return Ok(slot.clone());
  }
  let acceptor = TlsAcceptorSlot::new(tls_source(cfg)?).map_err(Error::Net)?;
  if let Err(err) = acceptor.arm_reload() {
    log::warn!("anydbd: TLS hot reload is unavailable: {err}");
  }
  *slot = Some(acceptor.clone());
  Ok(acceptor)
}

/// Binds one listener per enabled engine module, skipping the PostgreSQL module
/// because its wire server owns that port.
pub(crate) async fn spawn_module_listener_li(
  cfg: &DaemonCfg,
  cluster_node_id: u32,
  core_id: u32,
  stop: &Shutdown,
) -> Result<Vec<ListenerHandle>> {
  #[cfg(not(any(feature = "mariadb", feature = "valkey")))]
  {
    let _ = cluster_node_id;
    let _ = core_id;
  }
  let mut handle_li = Vec::new();
  let mut tls_slot: Option<TlsAcceptorSlot> = None;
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
    #[cfg(feature = "mariadb")]
    if desc.kind == EngineKind::MariaDb {
      handle_li.extend(mariadb::spawn_listener_li(
        cfg,
        engine_cfg,
        &mut tls_slot,
        cluster_node_id,
        core_id,
        stop,
      )?);
      continue;
    }
    #[cfg(feature = "valkey")]
    if desc.kind == EngineKind::Valkey {
      handle_li.extend(
        valkey::spawn_listener_li(
          cfg,
          engine_cfg,
          &mut tls_slot,
          cluster_node_id,
          core_id,
          stop,
        )
        .await?,
      );
      continue;
    }
    handle_li.push(spawn_listener(engine_cfg.plain_listen, stop)?);
    if let Some(addr) = engine_cfg.tls_listen {
      let slot = tls_acceptor(cfg, &mut tls_slot)?;
      handle_li.push(spawn_tls_listener(addr, slot, stop)?);
    }
  }
  Ok(handle_li)
}

#[cfg(not(feature = "pg"))]
/// Binds one `SO_REUSEPORT` listener per enabled engine and serves them until
/// `stop` becomes hit.
async fn serve_core(cfg: &DaemonCfg, core_id: u32, stop: &Shutdown) -> Result<()> {
  let handle_li = match spawn_module_listener_li(cfg, cluster_node_id(cfg), core_id, stop).await {
    Ok(handle_li) => handle_li,
    Err(err) => {
      stop.trigger();
      return Err(err);
    }
  };
  crate::server::bootstrap::await_listener_li(stop, handle_li).await
}

#[cfg(not(feature = "pg"))]
/// Serves every enabled engine listener until `stop` becomes hit.
///
/// Each configured worker core gets its own `SO_REUSEPORT` listener per
/// protocol, mirroring the PostgreSQL worker layout.
pub(crate) async fn serve(cfg: DaemonCfg, stop: Shutdown) -> Result<()> {
  let boot = ServerBootstrap::new(&cfg, stop.clone(), Rc::new(RuntimeMetric::new()));
  boot.spawn_admin(
    cfg.admin_listen,
    AdminState::new(
      boot.snapshot(cfg.engine.node_id.unwrap_or(0), 0),
      Some(Rc::clone(boot.metric())),
      Some(Rc::clone(boot.stat_li())),
      None,
      None,
    ),
  );
  let failure = boot.failure_handle();
  let mut handle_li = Vec::with_capacity(boot.worker_cnt());
  for core_idx in 0..boot.worker_cnt() {
    let worker_cfg = cfg.clone();
    let worker_stop = stop.clone();
    let worker_failure = Rc::clone(&failure);
    handle_li.push(spawn_local(async move {
      if let Err(err) = serve_core(
        &worker_cfg,
        u32::try_from(core_idx).unwrap_or(0),
        &worker_stop,
      )
      .await
      {
        worker_stop.trigger();
        let mut slot = worker_failure.borrow_mut();
        if slot.is_none() {
          *slot = Some(err);
        }
      }
    }));
  }
  boot.drain_under_grace(handle_li).await;
  if let Some(err) = boot.take_failure() {
    return Err(err);
  }
  match boot.take_admin_error() {
    Some(err) => Err(err),
    None => Ok(()),
  }
}

#[cfg(not(feature = "pg"))]
/// Boots one pinned worker core per `worker_core_cnt` and serves the enabled
/// engine listeners until `stop_rx` closes or a signal hits.
pub(crate) fn topology_until(cfg: DaemonCfg, stop_rx: MAsyncRx<mpmc::Null>) -> Result<()> {
  let worker_cnt = cfg.engine.worker_core_cnt.max(1);
  let mut stop_tx_li = Vec::with_capacity(worker_cnt);
  let mut stop_pair_li = Vec::with_capacity(worker_cnt);
  for _ in 0..worker_cnt {
    let (tx, rx) = mpmc::bounded_async::<()>(1);
    stop_tx_li.push(tx);
    stop_pair_li.push(rx);
  }
  let stop_tx_share = stop_tx_li.clone();
  // Every worker publishes its own runtime metrics to the core that owns the
  // admin endpoint, so `/metrics` aggregates the live topology.
  let (stat_tx, stat_rx) =
    mpmc::bounded_async::<CoreStatReport>(worker_cnt.saturating_mul(16).max(16));
  let place = if cfg.engine.pin_cpu_li.is_empty() {
    Placement::Auto
  } else {
    Placement::PinList(cfg.engine.pin_cpu_li.clone())
  };
  let outcome_li = hio::run_each(worker_cnt, place, move |ctx| {
    let worker_cfg = cfg.clone();
    let external_rx = stop_rx.clone();
    let my_rx = stop_pair_li[ctx.core_idx].clone();
    let signal_tx_li = stop_tx_share.clone();
    let stat_tx = stat_tx.clone();
    let stat_rx = stat_rx.clone();
    async move {
      let boot = ServerBootstrap::new(&worker_cfg, Shutdown::new(), Rc::new(RuntimeMetric::new()));
      if ctx.core_idx == 0 {
        spawn_signal_fanout(signal_tx_li.clone());
        boot.spawn_admin(
          worker_cfg.admin_listen,
          AdminState::new(
            // The admin core renders the reports published by every worker,
            // so it needs neither a private metric nor a private stat list.
            boot.snapshot(worker_cfg.engine.node_id.unwrap_or(0), 0),
            None,
            None,
            Some(stat_rx),
            None,
          ),
        );
      } else {
        drop(stat_rx);
      }
      spawn_stop_bridge(boot.stop().clone(), Some(my_rx), external_rx);
      spawn_stat_reporter(
        ctx.core_idx + 1,
        boot.metric(),
        boot.stat_li(),
        stat_tx,
        boot.stop(),
      );
      let result = serve_core(
        &worker_cfg,
        u32::try_from(ctx.core_idx).unwrap_or(0),
        boot.stop(),
      )
      .await;
      if result.is_err() {
        for tx in &signal_tx_li {
          let _ = tx.try_send(());
        }
      }
      let admin_failure = boot.take_admin_error();
      match (result, admin_failure) {
        (Err(err), _) => Err(err.to_string()),
        (Ok(()), Some(err)) => Err(err.to_string()),
        (Ok(()), None) => Ok(()),
      }
    }
  })
  .map_err(|err| Error::Server(format!("topology boot failed: {err}")))?;
  let mut failure = None;
  for outcome in outcome_li {
    if let Err(err) = outcome {
      failure.get_or_insert_with(|| Error::Server(err));
    }
  }
  match failure {
    Some(err) => Err(err),
    None => Ok(()),
  }
}
