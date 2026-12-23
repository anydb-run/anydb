//! Pinned `N + 1` topology: one Infra core plus PostgreSQL SQL workers.

use core::time::Duration;
use std::rc::Rc;

use anydb_catalog::CatalogInvalidation;
use anydb_net::{CancelHub, CancelPort, CancelRegistry, PID_CORE_CNT, Shutdown};
use anydb_pg_engine::{
  KvOpener,
  cluster::{EmbedClusterHook, PeerDbReq},
};
use anydb_pg_server::CancelCfg;
use anydb_plugin_core::PluginSet;
use anydb_spi_type::EngineId;
use hio::{Either, select, try_spawn_local_in};
use hio_chan::{MAsyncRx, mpmc};

use super::{
  sched::{BACKGROUND_GROUP, install_default_share},
  worker::{PeerDbBus, WorkerCtx, auth_of, net_cfg, serve_worker, tls_listener_cfg},
};
#[cfg(feature = "worker_workerd")]
use crate::admin::http::deploy_channel;
use crate::{
  admin::http::AdminState,
  config::DaemonCfg,
  error::{Error, Result},
  reload::spawn_reload_watcher,
  server::{
    admin_uds::{BootGate, ensure_startup_bootstrap, spawn_admin_uds_task},
    bootstrap::{
      ServerBootstrap, finalize_core_outcome, spawn_signal_fanout, spawn_stop_bridge, stat_bus,
      stop_bus,
    },
    generic::RealModuleListener,
    lease::spawn_lease_renew_task,
    pinned,
    scope::ModuleScope,
    stat::spawn_stat_reporter,
  },
};

/// Cancel port layout of one SQL worker core.
pub(super) struct WorkerCancel {
  /// Plaintext listener inbox.
  pub(super) plain: Option<CancelCfg>,
  /// Dedicated TLS listener inbox.
  pub(super) tls: Option<CancelCfg>,
  /// Local socket inbox.
  pub(super) uds: Option<CancelCfg>,
  /// Shared router installed on every listener of this core.
  pub(super) hub: Option<CancelHub>,
}

/// Number of dedicated cancel inboxes one worker core needs.
pub(super) fn worker_server_cnt(pg_enabled: bool, tls_enabled: bool, uds_enabled: bool) -> usize {
  if pg_enabled {
    1 + usize::from(tls_enabled) + usize::from(uds_enabled)
  } else {
    0
  }
}

/// Rejects a listener count the fixed core field of a wire pid cannot address.
pub(super) fn check_cancel_core_cnt(server_cnt: usize) -> Result<()> {
  if server_cnt > PID_CORE_CNT {
    return Err(Error::Server(format!(
      "{server_cnt} listeners exceed the {PID_CORE_CNT} pid core field"
    )));
  }
  Ok(())
}

/// Cancel-inbox layout of the whole topology.
pub(super) struct CancelPlan {
  /// Shared router installed on every PostgreSQL listener.
  pub(super) hub: CancelHub,
  /// One inbox per listener instance, taken when its worker claims it.
  pub(super) port_li: Vec<Option<CancelPort>>,
  /// Configured worker core count.
  pub(super) worker_cnt: usize,
  /// Whether PostgreSQL listeners are enabled.
  pub(super) pg_enabled: bool,
  /// Whether a dedicated TLS listener exists.
  pub(super) tls_enabled: bool,
  /// Whether the first worker owns a local socket.
  pub(super) uds_enabled: bool,
}

impl CancelPlan {
  /// Assigns non-overlapping cancel inboxes to one worker's listeners.
  ///
  /// The port of each listener is taken exactly once, so the unique receive
  /// handle of an inbox can never be duplicated across worker cores.
  pub(super) fn for_worker(&mut self, local: usize) -> WorkerCancel {
    if !self.pg_enabled {
      return WorkerCancel {
        plain: None,
        tls: None,
        uds: None,
        hub: None,
      };
    }
    let hub = self.hub.clone();
    let plain = self.take_port(local).map(|port| CancelCfg {
      hub: hub.clone(),
      port: Some(port),
      core: local,
    });
    let tls = if self.tls_enabled {
      let tls_index = self.worker_cnt + local;
      self.take_port(tls_index).map(|port| CancelCfg {
        hub: hub.clone(),
        port: Some(port),
        core: tls_index,
      })
    } else {
      None
    };
    // Only the first worker opens the local socket, so it owns its inbox.
    let uds = if self.uds_enabled && local == 0 {
      let uds_index = self.worker_cnt * (1 + usize::from(self.tls_enabled));
      self.take_port(uds_index).map(|port| CancelCfg {
        hub: hub.clone(),
        port: Some(port),
        core: uds_index,
      })
    } else {
      None
    };
    WorkerCancel {
      plain,
      tls,
      uds,
      hub: Some(hub),
    }
  }

  /// Takes one listener inbox out of the plan.
  fn take_port(&mut self, idx: usize) -> Option<CancelPort> {
    self.port_li.get_mut(idx).and_then(Option::take)
  }
}

/// Boots the `N + 1` topology applying `plugin_set` and shuts down when `stop_rx` closes or a signal hits.
///
/// Core zero owns the Infra/CDC/GC loop through
/// [`anydb_pg_engine::run_topology`]; every SQL worker binds its own `SO_REUSEPORT`
/// listener plus the placeholder listeners of the other enabled engines.
///
/// # Errors
///
/// Returns a topology, listener, server or admin failure.
pub(crate) fn topology_until_with_plugin_set(
  cfg: DaemonCfg,
  plugin_set: &PluginSet,
  stop_rx: MAsyncRx<mpmc::Null>,
) -> Result<()> {
  topology_until_with_modules(cfg, plugin_set, RealModuleListener::default(), stop_rx)
}

pub(crate) fn topology_until_with_modules(
  cfg: DaemonCfg,
  plugin_set: &PluginSet,
  module: RealModuleListener,
  stop_rx: MAsyncRx<mpmc::Null>,
) -> Result<()> {
  let worker_cnt = cfg.engine.worker_core_cnt.max(1);
  let pg_enabled = cfg
    .engine_cfg(EngineId::PG)
    .is_some_and(|cfg| cfg.enabled);
  let tls_enabled = pg_enabled
    && cfg
      .engine_cfg(EngineId::PG)
      .and_then(|cfg| cfg.tls_listen)
      .is_some();
  let uds_enabled = pg_enabled && cfg.uds_path().is_some();
  let server_cnt = (worker_cnt * worker_server_cnt(pg_enabled, tls_enabled, uds_enabled)).max(1);
  check_cancel_core_cnt(server_cnt)?;
  let (hub, port_li) = CancelHub::new(server_cnt).map_err(|err| Error::Server(err.to_string()))?;
  let mut plan = CancelPlan {
    hub,
    port_li: port_li.into_iter().map(Some).collect(),
    worker_cnt,
    pg_enabled,
    tls_enabled,
    uds_enabled,
  };
  // Every worker claims its unique inboxes before the topology starts; the
  // one-slot handoff moves that ownership into the worker closure, so a
  // receive handle is never cloned or shared across cores.
  let mut cancel_recv_li = Vec::with_capacity(worker_cnt);
  for local in 0..worker_cnt {
    let (tx, rx) = mpmc::one_async::<WorkerCancel>();
    tx.try_send(plan.for_worker(local))
      .map_err(|_| Error::Server(String::from("cancel inbox routing failed")))?;
    cancel_recv_li.push(rx);
  }
  // Retained on `mpmc::bounded_async`: `PeerDbHook::new` in `cluster/db_session.rs`
  // currently requires `MAsyncTx<mpmc::Ring<PeerDbReq>>`.
  let mut peer_db_mailboxes = Vec::with_capacity(worker_cnt);
  for _ in 0..worker_cnt {
    peer_db_mailboxes.push(mpmc::bounded_async::<PeerDbReq>(64));
  }
  let mut peer_db_slot_li = Vec::with_capacity(worker_cnt);
  for local in 0..worker_cnt {
    let peer_tx_li = peer_db_mailboxes
      .iter()
      .enumerate()
      .filter(|(idx, _)| *idx != local)
      .map(|(_, (tx, _))| tx.clone())
      .collect();
    let my_rx = peer_db_mailboxes[local].1.clone();
    let (slot_tx, slot_rx) = mpmc::one_async::<PeerDbBus>();
    slot_tx
      .try_send(PeerDbBus { peer_tx_li, my_rx })
      .map_err(|_| Error::Server(String::from("peer database bus routing failed")))?;
    peer_db_slot_li.push(slot_rx);
  }
  // One stop bus per worker: a failure on any core wakes every sibling without
  // registering a signal watch on each of them.
  let (stop_tx_li, stop_rx_li) = stop_bus(worker_cnt);
  let stop_tx_share = stop_tx_li.clone();
  // Retained on `mpmc::bounded_async`: `EngineCtx::set_invalidation_tx` currently
  // requires `MAsyncTx<mpmc::Ring<CatalogInvalidation>>`.
  let (src_tx, src_rx) = mpmc::bounded_async::<CatalogInvalidation>(64);
  let (stat_tx, stat_rx) = stat_bus(worker_cnt);
  let mut boot_tx_li = Vec::with_capacity(worker_cnt);
  let mut boot_rx_li = Vec::with_capacity(worker_cnt);
  for _ in 0..worker_cnt {
    let (tx, rx) = mpmc::one_async::<()>();
    boot_tx_li.push(tx);
    boot_rx_li.push(rx);
  }
  let engine_cfg = cfg.engine.clone();
  let infra_stop_rx = stop_rx.clone();
  let boot_li = anydb_pg_engine::run_topology_with_plugin_set(
    engine_cfg,
    plugin_set,
    &infra_stop_rx,
    &src_rx,
    move |idx, engine, inv| {
      let worker_cfg = cfg.clone();
      let cancel_recv_li = cancel_recv_li.clone();
      let peer_db_slot_li = peer_db_slot_li.clone();
      let src_tx = src_tx.clone();
      let stat_tx = stat_tx.clone();
      let stat_rx = stat_rx.clone();
      let boot_tx_li = boot_tx_li.clone();
      let boot_rx = idx.checked_sub(1).and_then(|local| boot_rx_li.get(local).cloned());
      let external_rx = stop_rx.clone();
      let my_stop_rx = stop_rx_li.get(idx.saturating_sub(1)).cloned();
      let stop_tx_li = stop_tx_share.clone();
      async move {
        let _ = install_default_share();
        let boot = ServerBootstrap::new(&worker_cfg, Shutdown::new(), Rc::clone(&engine.metric));
        let stop = boot.stop().clone();
        if idx == 1 {
          spawn_signal_fanout(stop.clone(), stop_tx_li.clone());
          spawn_reload_watcher(
            stop.clone(),
            stop_tx_li.clone(),
            Duration::from_millis(worker_cfg.shutdown_grace_ms),
          );
        }
        spawn_stop_bridge(stop.clone(), my_stop_rx, external_rx);
        let core_stop_tx_li = stop_tx_li.clone();
        let result = match idx.checked_sub(1) {
          Some(local) => {
            pinned(|| async move {
              engine.set_invalidation_tx(src_tx);
              let cancel = cancel_recv_li
                .get(local)
                .and_then(|rx| rx.try_recv().ok())
                .ok_or_else(|| {
                  Error::Server(String::from(
                    "cancel inbox was not routed to this worker core",
                  ))
                })?;
              // One engine context per worker core, so every listener of this
              // core shares its cancel registry and its notification pipeline.
              let registry = CancelRegistry::new().map_err(|err| Error::Server(err.to_string()))?;
              // Sibling cores share the node id but are distinct engines, so
              // the notice echo of one core is not suppressed on another.
              engine
                .set_core_id(local)
                .map_err(|err| Error::Server(err.to_string()))?;
              let (net, tls) = if pg_enabled {
                let net = net_cfg(&worker_cfg, engine.node_id_wire())?;
                let tls = tls_listener_cfg(&worker_cfg, &net, engine.node_id_wire())?;
                (Some(net), tls)
              } else {
                (None, None)
              };
              let worker_core_id = u32::try_from(local).unwrap_or(0);
              let auth = auth_of(&engine, worker_core_id)?;
              spawn_lease_renew_task(Rc::new(auth.clone()), "pg", &stop);
              let boot_gate = if local == 0 {
                let ready = ensure_startup_bootstrap(engine.tenant_plane()).await?;
                let gate = BootGate::new(ready || worker_cfg.admin_uds.is_none());
                if let Some(admin_uds_path) = worker_cfg.admin_uds.clone() {
                  spawn_admin_uds_task(
                    Rc::clone(engine.tenant_plane()),
                    admin_uds_path,
                    worker_cfg.node_key.clone(),
                    gate.clone(),
                    &stop,
                  )?;
                }
                let gate_share = gate.clone();
                let gate_stop = stop.clone();
                if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
                  if gate_share.wait_ready(&gate_stop).await {
                    for tx in boot_tx_li.into_iter().skip(1) {
                      let _ = tx.try_send(());
                    }
                  }
                }) {
                  log::debug!("anydbd: failed to spawn boot-gate relay task: {err}");
                }
                gate
              } else if worker_cfg.admin_uds.is_some() {
                let gate = BootGate::new(false);
                if let Some(rx) = boot_rx {
                  let gate_share = gate.clone();
                  let gate_stop = stop.clone();
                  if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
                    if matches!(select(gate_stop.wait(), rx.recv()).await, Either::Right(Ok(()))) {
                      gate_share.mark_ready();
                    }
                  }) {
                    log::debug!("anydbd: failed to spawn boot-gate waiter task: {err}");
                  }
                }
                gate
              } else {
                BootGate::new(true)
              };
              let scope = Rc::new(ModuleScope::new());
              #[cfg(feature = "worker_workerd")]
              let (deploy_tx, worker_deploy_rx) = if local == 0 {
                let (tx, rx) = deploy_channel();
                (Some(tx), Some(rx))
              } else {
                (None, None)
              };
              #[cfg(not(feature = "worker_workerd"))]
              let (deploy_tx, worker_deploy_rx) = (None, None);
              if local == 0 {
                let mut admin_state = AdminState::new(
                  boot.snapshot(engine.node_id_wire(), 1),
                  None,
                  None,
                  Some(stat_rx),
                )
                .with_boot_ready(boot_gate.ready_flag());
                if let Some(tx) = deploy_tx {
                  admin_state = admin_state.with_deploy(tx);
                }
                boot.spawn_admin(worker_cfg.admin_listen, admin_state);
              } else {
                drop(stat_rx);
              }
              spawn_stat_reporter(local + 1, boot.metric(), boot.stat_li(), stat_tx, &stop);
              let stop_engine = Rc::clone(&engine);
              let result = pinned(|| {
                serve_worker(WorkerCtx {
                  cfg: worker_cfg,
                  engine,
                  auth,
                  worker_core_id,
                  net_cfg: net,
                  tls_cfg: tls,
                  cancel,
                  registry,
                  scope: Rc::clone(&scope),
                  // Each worker core owns a distinct engine context here.
                  notify: true,
                  stop: stop.clone(),
                  stat_li: Rc::clone(boot.stat_li()),
                  inv: Some(inv),
                  peer_db: peer_db_slot_li.get(local).and_then(|rx| rx.try_recv().ok()),
                  is_first: local == 0,
                  stop_auth_on_exit: true,
                  opener: |engine| KvOpener::<_>::new(engine).map_err(Error::Engine),
                  hook: |engine| EmbedClusterHook::new(engine),
                  module,
                  deploy_rx: worker_deploy_rx,
                  boot_gate,
                })
              })
              .await;
              // The worker owns this engine, so its subscriptions stop once
              // its listeners have drained.
              stop_engine.stop_all_subscription();
              finalize_core_outcome(&boot, result, &core_stop_tx_li)
            })
            .await
          }
          None => Err(Error::Server(String::from("invalid SQL worker core index"))),
        };
        if result.is_err() {
          for tx in &stop_tx_li {
            if tx.try_send(()).is_err() {
              // Every full or closed sibling stop bus already carries a
              // pending shutdown, so the failure is diagnostic only.
              log::warn!("anydbd: a worker stop bus rejected the shutdown notice");
            }
          }
        }
        result.map_err(|err| err.to_string())
      }
    },
  )
  .map_err(|err| Error::Server(err.to_string()))?;
  log::info!("anydbd: topology booted on {} cores", boot_li.len());
  Ok(())
}
