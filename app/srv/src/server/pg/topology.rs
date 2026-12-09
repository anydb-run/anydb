//! Pinned `N + 1` topology: one Infra core plus PostgreSQL SQL workers.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::EngineKind;
use anydb_catalog::CatalogInvalidation;
use anydb_net::{CancelHub, CancelPort, CancelRegistry, Shutdown};
use anydb_pg_server::CancelCfg;
use anydb_plugin_spi::PluginSet;
use anydb_usage::{UsageReceiver, channel_pair};
use hio::{
  chan::{MAsyncRx, mpmc},
  select, spawn_local,
};

use super::{
  report::{AdminCtx, admin_snapshot, spawn_admin, spawn_usage_rollup_task},
  worker::{
    PeerDbBus, PeerDbReq, WorkerCtx, auth_of, net_cfg, serve_worker, spawn_lease_renew_task,
    tls_listener_cfg,
  },
};
use crate::{
  admin::CoreStatReport,
  config::DaemonCfg,
  error::{Error, Result},
  server::{lease_core_id, stat::spawn_stat_reporter},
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
  let (hub, port_li) = CancelHub::new(server_cnt);
  let mut plan = CancelPlan {
    hub,
    port_li: port_li.into_iter().map(Some).collect(),
    worker_cnt,
    pg_enabled,
    tls_enabled,
    uds_enabled,
  };
  let cancel_core_cnt = plan.hub.core_cnt();
  // Every worker claims its unique inboxes before the topology starts; the
  // one-slot channel moves that ownership into the worker closure, so a
  // receive handle is never cloned or shared across cores.
  let mut cancel_send_li = Vec::with_capacity(worker_cnt);
  let mut cancel_recv_li = Vec::with_capacity(worker_cnt);
  for local in 0..worker_cnt {
    let (tx, rx) = mpmc::bounded_async::<WorkerCancel>(1);
    let _ = tx.try_send(plan.for_worker(local));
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
    let _ = slot_tx.try_send(PeerDbBus { peer_tx_li, my_rx });
    peer_db_slot_li.push(slot_rx);
  }
  // One stop bus per worker: a failure on any core wakes every sibling without
  // registering a signal watch on each of them.
  let mut stop_tx_li = Vec::with_capacity(worker_cnt);
  let mut stop_rx_li = Vec::with_capacity(worker_cnt);
  for _ in 0..worker_cnt {
    let (tx, rx) = mpmc::bounded_async::<()>(1);
    stop_tx_li.push(tx);
    stop_rx_li.push(rx);
  }
  let stop_tx_share = stop_tx_li.clone();
  let (src_tx, src_rx) = mpmc::bounded_async::<CatalogInvalidation>(64);
  let (stat_tx, stat_rx) =
    mpmc::bounded_async::<CoreStatReport>(worker_cnt.saturating_mul(16).max(16));
  let (usage_sender, usage_receiver) = channel_pair(4096);
  let (usage_recv_tx, usage_recv_rx) = mpmc::bounded_async::<UsageReceiver>(1);
  let _ = usage_recv_tx.try_send(usage_receiver);
  let engine_cfg = cfg.engine.clone();
  let infra_stop_rx = stop_rx.clone();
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
      async move {
        let stop = Shutdown::new();
        if idx == 1 {
          let tx_li = stop_tx_li.clone();
          spawn_local(async move {
            let signal = Shutdown::new();
            if !signal.arm() {
              log::warn!("anydbd: core {idx} could not arm the shutdown signal");
            }
            signal.wait().await;
            for tx in &tx_li {
              let _ = tx.try_send(());
            }
          });
        }
        let local_stop = stop.clone();
        let mut internal = my_stop_rx;
        let external = external_rx;
        spawn_local(async move {
          select(
            async {
              if let Some(rx) = internal.as_mut() {
                let _ = rx.recv().await;
              }
            },
            async {
              let _ = external.recv().await;
            },
          )
          .await;
          local_stop.trigger();
        });
        // Only the first SQL worker owns the admin endpoint, so only that core
        // consumes the single-slot usage receiver.
        let usage_receiver = if idx == 1 {
          usage_recv_rx.try_recv().ok()
        } else {
          None
        };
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
              // Let cluster listeners decode wire pids allocated by this
              // node's cancel hub.
              engine.set_pid_route_core_cnt(cancel_core_cnt);
              // Sibling cores share the node id but are distinct engines, so
              // the notice echo of one core is not suppressed on another.
              engine.set_core_id(local);
              let (net, tls) = if pg_enabled {
                let net = net_cfg(&worker_cfg, engine.node_id)?;
                let tls = tls_listener_cfg(&worker_cfg, &net, engine.node_id)?;
                (Some(net), tls)
              } else {
                (None, None)
              };
              let worker_core_id = u32::try_from(local).unwrap_or(0);
              let auth = auth_of(&engine, lease_core_id(worker_core_id, EngineKind::Pg)?)?;
              spawn_lease_renew_task(auth.clone(), &stop);
              let stat_li = Rc::new(RefCell::new(Vec::new()));
              let mut admin_error = None;
              if local == 0 {
                let receiver = usage_receiver.ok_or_else(|| {
                  Error::Server(String::from(
                    "usage receiver was not routed to the first SQL worker",
                  ))
                })?;
                let usage_rollup = spawn_usage_rollup_task(&worker_cfg, receiver, &stop);
                let error = Rc::new(RefCell::new(None));
                spawn_admin(AdminCtx {
                  admin_addr: worker_cfg.admin_listen,
                  snapshot: admin_snapshot(&worker_cfg, &engine, 1, worker_cnt),
                  engine: Rc::clone(&engine),
                  stat_li: Rc::clone(&stat_li),
                  report_rx: stat_rx,
                  usage_rollup,
                  stop: stop.clone(),
                  error: Rc::clone(&error),
                });
                admin_error = Some(error);
              } else {
                drop(stat_rx);
              }
              spawn_stat_reporter(local + 1, &engine.metric, &stat_li, stat_tx, &stop);
              let stop_engine = Rc::clone(&engine);
              let result = serve_worker(WorkerCtx {
                cfg: worker_cfg,
                engine,
                auth,
                worker_core_id,
                net_cfg: net,
                tls_cfg: tls,
                cancel,
                registry,
                // Each worker core owns a distinct engine context here.
                notify: true,
                stop: stop.clone(),
                stat_li,
                inv: Some(inv),
                peer_db: peer_db_slot_li.get(local).and_then(|rx| rx.try_recv().ok()),
                is_first: local == 0,
              })
              .await;
              // The worker owns this engine, so its subscriptions stop once
              // its listeners have drained.
              stop_engine.stop_all_subscription();
              let admin_failure = admin_error.and_then(|slot| slot.borrow_mut().take());
              match (result, admin_failure) {
                (Err(err), _) => Err(err),
                (Ok(()), Some(err)) => Err(err),
                (Ok(()), None) => Ok(()),
              }
            }
            .await
          }
          None => Err(Error::Server(String::from("invalid SQL worker core index"))),
        };
        if result.is_err() {
          for tx in &stop_tx_li {
            let _ = tx.try_send(());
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
