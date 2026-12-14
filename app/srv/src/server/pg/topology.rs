//! Pinned `N + 1` topology: one Infra core plus PostgreSQL SQL workers.

use std::rc::Rc;

use anydb::cluster::{EmbedClusterHook, PeerDbReq};
use anydb_base::EngineKind;
use anydb_catalog::CatalogInvalidation;
use anydb_net::{CancelHub, CancelPort, CancelRegistry, PID_CORE_CNT, Shutdown};
use anydb_pg_server::CancelCfg;
use anydb_plugin_spi::PluginSet;
use anydb_usage::{UsageReceiver, channel_pair};
use hio::chan::{MAsyncRx, mpmc};
#[cfg(feature = "valkey")]
use hio::r#trait::IoDriver as _;

use super::{
  opener::TikvOpener,
  worker::{PeerDbBus, WorkerCtx, auth_of, net_cfg, serve_worker, tls_listener_cfg},
};
#[cfg(feature = "valkey")]
use crate::server::mesh::{placed_core_cnt, resolve_wake_mesh, ring_li};
use crate::{
  admin::http::AdminState,
  config::DaemonCfg,
  error::{Error, Result},
  server::{
    bootstrap::{
      ServerBootstrap, finalize_core_outcome, spawn_signal_fanout, spawn_stop_bridge, stat_bus,
      stop_bus,
    },
    generic::RealModuleListener,
    lease::spawn_lease_renew_task,
    lease_core_id,
    scope::ModuleScope,
    stat::spawn_stat_reporter,
    usage::spawn_usage_rollup_task,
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
/// [`anydb::run_topology`]; every SQL worker binds its own `SO_REUSEPORT`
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
  let worker_cnt = cfg.engine.worker_core_cnt.max(1);
  let pg_enabled = cfg
    .engine_cfg(EngineKind::Pg)
    .is_some_and(|cfg| cfg.enabled);
  let tls_enabled = pg_enabled
    && cfg
      .engine_cfg(EngineKind::Pg)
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
  // one-slot channel moves that ownership into the worker closure, so a
  // receive handle is never cloned or shared across cores.
  let mut cancel_send_li = Vec::with_capacity(worker_cnt);
  let mut cancel_recv_li = Vec::with_capacity(worker_cnt);
  for local in 0..worker_cnt {
    let (tx, rx) = mpmc::bounded_async::<WorkerCancel>(1);
    tx.try_send(plan.for_worker(local))
      .map_err(|_| Error::Server(String::from("cancel inbox routing failed")))?;
    cancel_send_li.push(tx);
    cancel_recv_li.push(rx);
  }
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
    let (slot_tx, slot_rx) = mpmc::bounded_async::<PeerDbBus>(1);
    slot_tx
      .try_send(PeerDbBus { peer_tx_li, my_rx })
      .map_err(|_| Error::Server(String::from("peer database bus routing failed")))?;
    peer_db_slot_li.push(slot_rx);
  }
  // One stop bus per worker: a failure on any core wakes every sibling without
  // registering a signal watch on each of them.
  let (stop_tx_li, stop_rx_li) = stop_bus(worker_cnt);
  let stop_tx_share = stop_tx_li.clone();
  let (src_tx, src_rx) = mpmc::bounded_async::<CatalogInvalidation>(64);
  let (stat_tx, stat_rx) = stat_bus(worker_cnt);
  let (usage_sender, usage_receiver) = channel_pair(4096);
  // Every non-PostgreSQL engine of a worker core reports into the same ring,
  // so the module scope is handed the sender before it is moved into the
  // topology runner.
  #[cfg(feature = "valkey")]
  let valkey_usage = usage_sender.clone();
  let (usage_recv_tx, usage_recv_rx) = mpmc::bounded_async::<UsageReceiver>(1);
  usage_recv_tx
    .try_send(usage_receiver)
    .map_err(|_| Error::Server(String::from("usage receiver routing failed")))?;
  let engine_cfg = cfg.engine.clone();
  let infra_stop_rx = stop_rx.clone();
  // The SQL worker cores of the pinned topology host the Valkey listeners, so
  // they must start with a complete cross-core wake mesh. One rendezvous ring
  // per worker core is built before the topology starts; the count replicates
  // the placement filter the engine launcher applies, so no ring ever waits
  // for a worker that will not start.
  #[cfg(feature = "valkey")]
  let sql_core_cnt = placed_core_cnt(worker_cnt + 1, &cfg.engine.pin_cpu_li)?.saturating_sub(1);
  #[cfg(feature = "valkey")]
  let wake_pair_li = ring_li(sql_core_cnt);
  let boot_li = anydb::run_topology_with_plugin_set_and_usage(
    engine_cfg,
    plugin_set,
    &infra_stop_rx,
    &src_rx,
    Some(usage_sender),
    move |idx, engine, inv| {
      let worker_cfg = cfg.clone();
      let cancel_recv_li = cancel_recv_li.clone();
      let peer_db_slot_li = peer_db_slot_li.clone();
      let src_tx = src_tx.clone();
      let stat_tx = stat_tx.clone();
      let stat_rx = stat_rx.clone();
      let usage_recv_rx = usage_recv_rx.clone();
      let external_rx = stop_rx.clone();
      let my_stop_rx = stop_rx_li.get(idx.saturating_sub(1)).cloned();
      let stop_tx_li = stop_tx_share.clone();
      #[cfg(feature = "valkey")]
      let worker_valkey_usage = valkey_usage.clone();
      #[cfg(feature = "valkey")]
      let wake_pair_li = wake_pair_li.clone();
      async move {
        let boot = ServerBootstrap::new(&worker_cfg, Shutdown::new(), Rc::clone(&engine.metric));
        let stop = boot.stop().clone();
        if idx == 1 {
          spawn_signal_fanout(stop.clone(), stop_tx_li.clone());
        }
        spawn_stop_bridge(stop.clone(), my_stop_rx, external_rx);
        // Only the first SQL worker owns the admin endpoint, so only that core
        // consumes the single-slot usage receiver.
        let usage_receiver = if idx == 1 {
          usage_recv_rx.try_recv().ok()
        } else {
          None
        };
        let core_stop_tx_li = stop_tx_li.clone();
        let result = match idx.checked_sub(1) {
          Some(local) => {
            async move {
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
              let auth = auth_of(&engine, lease_core_id(worker_core_id, EngineKind::Pg)?)?;
              spawn_lease_renew_task(Rc::new(auth.clone()), "pg", &stop);
              if local == 0 {
                let receiver = usage_receiver.ok_or_else(|| {
                  Error::Server(String::from(
                    "usage receiver was not routed to the first SQL worker",
                  ))
                })?;
                let usage_rollup = spawn_usage_rollup_task(&worker_cfg, receiver, &stop);
                boot.spawn_admin(
                  worker_cfg.admin_listen,
                  AdminState::new(
                    boot.snapshot(engine.node_id_wire(), 1),
                    None,
                    None,
                    Some(stat_rx),
                    Some(usage_rollup),
                  ),
                );
              } else {
                drop(stat_rx);
              }
              spawn_stat_reporter(local + 1, boot.metric(), boot.stat_li(), stat_tx, &stop);
              let stop_engine = Rc::clone(&engine);
              // This core runs on its own pinned event loop, so its module
              // scope is released when the worker returns.
              let scope = Rc::new(ModuleScope::new());
              // Module-engine sessions of this core report into the topology
              // usage ring instead of a private one, so billing stays
              // observable.
              #[cfg(feature = "valkey")]
              scope.set_module_usage(worker_valkey_usage);
              // Complete this core's wake mesh before any listener starts, so
              // the Valkey fan-out covers every sibling SQL worker of the
              // topology whether PostgreSQL is enabled or not.
              #[cfg(feature = "valkey")]
              let wake_mesh = if sql_core_cnt > 1 {
                let wake = hio::try_current_driver()
                  .map(|driver| driver.local_wake())
                  .ok_or_else(|| {
                    Error::Server(String::from(
                      "the worker core has no active hio driver for its wake mesh",
                    ))
                  })?;
                Some(resolve_wake_mesh(wake, local, sql_core_cnt, &wake_pair_li, &stop).await?)
              } else {
                None
              };
              let result = serve_worker(WorkerCtx {
                cfg: worker_cfg,
                engine,
                auth,
                worker_core_id,
                net_cfg: net,
                tls_cfg: tls,
                cancel,
                registry,
                scope,
                // Each worker core owns a distinct engine context here.
                notify: true,
                stop: stop.clone(),
                stat_li: Rc::clone(boot.stat_li()),
                inv: Some(inv),
                peer_db: peer_db_slot_li.get(local).and_then(|rx| rx.try_recv().ok()),
                is_first: local == 0,
                #[cfg(feature = "valkey")]
                wake_mesh,
                opener: |engine| TikvOpener::new(engine).map_err(Error::Engine),
                hook: |engine| EmbedClusterHook::new(engine),
                module: RealModuleListener,
              })
              .await;
              // The worker owns this engine, so its subscriptions stop once
              // its listeners have drained.
              stop_engine.stop_all_subscription();
              finalize_core_outcome(&boot, result, &core_stop_tx_li)
            }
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
