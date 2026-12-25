//! Per-SQL-worker startup lifecycle and execution driver.

use core::{cell::Cell, result::Result as CoreResult, time::Duration};
use std::rc::Rc;

use anydb_catalog::CatalogInvalidation;
use anydb_net::{CancelRegistry, Shutdown};
use anydb_pg_engine::{EngineCtx, KvOpener, cluster::EmbedClusterHook, instance::InvalidationRx};
use anydb_runtime::RuntimeMetric;
use hio::try_spawn_local_in;
use hio_chan::{MAsyncTx, mpmc};
use sd_reload::DrainGate;

use super::{
  bus::{CoreBootHandoff, WorkerExitGuard, send_stop_all},
  cancel::WorkerCancel,
  core0_relay::{
    Core0RelayCfg, bridge_worker_shutdown, init_worker_boot_gate, spawn_core0_boot_relay,
    wait_local_listeners_bound,
  },
};
#[cfg(feature = "worker_workerd")]
use crate::admin::http::deploy_channel;
use crate::{
  admin::http::AdminState,
  config::DaemonCfg,
  error::{Error, Result},
  reload::{ReloadHandle, arm_reload_watcher, spawn_core_drain_agent},
  role::ResolvedRoles,
  server::{
    bootstrap::{
      ServerBootstrap, StatRx, StatTx, StopTx, finalize_core_outcome, spawn_signal_fanout,
    },
    generic::{
      CoreModuleListener, RealModuleListener,
      coord::{ControlChannels, CoordControlRoute},
    },
    kv_adapter::NodeKvBackend,
    lease::spawn_lease_renew_task,
    node_witness::WitnessCtrlTx,
    pg::{
      sched::{BACKGROUND_GROUP, install_default_share},
      worker::{PeerDbBus, WorkerCtx, auth_of, net_cfg, serve_worker, tls_listener_cfg},
    },
    pinned,
    scope::ModuleScope,
    stat::spawn_stat_reporter,
  },
};

/// Shared configuration flags forwarded from topology assembly into each SQL worker.
#[derive(Clone, Copy)]
pub(super) struct WorkerTopoFlags {
  pub(super) worker_cnt: usize,
  pub(super) pg_enabled: bool,
  pub(super) tls_enabled: bool,
  pub(super) uds_enabled: bool,
  pub(super) roles: ResolvedRoles,
}

/// Per-worker channel handles extracted before entering the SQL worker async body.
pub(super) struct SqlWorkerInputs {
  pub(super) cfg: DaemonCfg,
  pub(super) flags: WorkerTopoFlags,
  pub(super) module: RealModuleListener,
  pub(super) route: Result<CoordControlRoute>,
  pub(super) cancel: Option<WorkerCancel>,
  pub(super) peer_db: Option<PeerDbBus>,
  pub(super) handoff: Option<CoreBootHandoff>,
  pub(super) src_tx: MAsyncTx<mpmc::Ring<CatalogInvalidation>>,
  pub(super) stat_tx: StatTx,
  pub(super) stat_rx: StatRx,
  pub(super) stop_tx_li: Vec<StopTx>,
  pub(super) witness_ctrl_tx: Option<WitnessCtrlTx>,
}

/// Drives one SQL worker core from `boot_gate` through `serve_worker` to graceful drain.
pub(super) async fn drive_sql_worker(
  idx: usize,
  engine: Rc<EngineCtx<NodeKvBackend>>,
  inv: InvalidationRx,
  inputs: SqlWorkerInputs,
) -> CoreResult<(), String> {
  let _ = install_default_share();
  let SqlWorkerInputs {
    cfg,
    flags,
    module,
    route,
    cancel,
    peer_db,
    handoff,
    src_tx,
    stat_tx,
    stat_rx,
    stop_tx_li,
    witness_ctrl_tx,
  } = inputs;

  let Some(handoff) = handoff else {
    send_stop_all(&stop_tx_li, false);
    return Err(String::from(
      "SQL worker lifecycle state was not initialized by boot",
    ));
  };
  let _worker_exit_guard = WorkerExitGuard(handoff.w_exit_tx);
  let core_stop = Shutdown::new();
  if let Err(err) = bridge_worker_shutdown(&core_stop, handoff.boot_stop_rx, handoff.worker_stop_tx)
  {
    send_stop_all(&stop_tx_li, true);
    return Err(err.to_string());
  }

  let route = match route {
    Ok(route) => match route.into_worker_channels("SQL worker") {
      Ok(ch) => ch,
      Err(err) => {
        send_stop_all(&stop_tx_li, false);
        return Err(err.to_string());
      }
    },
    Err(err) => {
      send_stop_all(&stop_tx_li, false);
      return Err(err.to_string());
    }
  };
  let ControlChannels {
    boot_tx_li,
    boot_rx,
    ready_tx,
    ready_rx_li,
    drain_tx_li,
    drain_rx,
    reexec,
  } = route;

  let boot = ServerBootstrap::new(&cfg, core_stop, Rc::new(RuntimeMetric::new()))
    .with_worker_cnt(flags.worker_cnt);
  let stop = boot.stop().clone();
  let reload_handle: Option<ReloadHandle> = (idx == 1).then(|| {
    spawn_signal_fanout(stop.clone(), stop_tx_li.clone());
    arm_reload_watcher(
      stop.clone(),
      stop_tx_li.clone(),
      drain_tx_li,
      Duration::from_millis(cfg.shutdown_grace_ms),
      reexec,
      Some(Rc::clone(boot.stat_li())),
    )
  });

  let local_opt = idx.checked_sub(1);
  let core_stop_tx_li = stop_tx_li.clone();
  let result = match local_opt {
    Some(local) => {
      pinned(|| async move {
        engine.set_invalidation_tx(src_tx);
        let cancel = cancel.ok_or_else(|| {
          Error::Server(String::from(
            "cancel inbox was not routed to this worker core",
          ))
        })?;
        let registry = CancelRegistry::new().map_err(|err| Error::Server(err.to_string()))?;
        engine
          .set_core_id(local)
          .map_err(|err| Error::Server(err.to_string()))?;
        let (net, tls) = if flags.pg_enabled {
          let net = net_cfg(&cfg, engine.node_id_wire())?;
          let tls = tls_listener_cfg(&cfg, &net, engine.node_id_wire())?;
          (Some(net), tls)
        } else {
          (None, None)
        };
        let worker_core_id = u32::try_from(local).unwrap_or(0);
        let auth = auth_of(&engine);
        spawn_lease_renew_task(Rc::new(auth.clone()), "pg", &stop);

        let module_bound = Rc::new(Cell::new(false));
        let drain_gate = if let Some(rh) = reload_handle.as_ref() {
          Some(rh.gate().clone())
        } else {
          drain_rx.map(|rx| {
            let gate = DrainGate::new();
            spawn_core_drain_agent(
              gate.clone(),
              Some(Rc::clone(boot.stat_li())),
              rx,
              stop.clone(),
            );
            gate
          })
        };
        let mut module = CoreModuleListener::new(module).with_bound_flag(Rc::clone(&module_bound));
        if let Some(gate) = drain_gate {
          module = module.with_drain_gate(gate);
        }
        let expected_pg_stat_cnt = usize::from(flags.pg_enabled)
          * (1 + usize::from(flags.tls_enabled) + usize::from(flags.uds_enabled && local == 0));

        let boot_gate =
          init_worker_boot_gate(local, &cfg, &engine, &module, boot_rx, &stop).await?;
        let scope = Rc::new(ModuleScope::new());
        #[cfg(feature = "worker_workerd")]
        let (deploy_tx, worker_deploy_rx) = if local == 0 && flags.roles.worker {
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
          if let Some(wtx) = witness_ctrl_tx {
            admin_state = admin_state.with_witness(wtx);
          }
          boot.spawn_admin(cfg.admin_listen, admin_state);
          spawn_core0_boot_relay(Core0RelayCfg {
            cfg: cfg.clone(),
            #[cfg(any(feature = "role-compact", feature = "role-s3"))]
            roles: flags.roles,
            expected_pg_stat_cnt,
            boot_gate: boot_gate.clone(),
            stop: stop.clone(),
            failure: boot.failure_handle(),
            stat_li: Rc::clone(boot.stat_li()),
            module_bound: Rc::clone(&module_bound),
            reload_handle,
            boot_tx_li,
            ready_rx_li,
            #[cfg(any(feature = "role-compact", feature = "role-s3"))]
            obj: engine.backend.obj(),
            #[cfg(feature = "role-s3")]
            kv: engine.backend.clone(),
            engine: Rc::clone(&engine),
          })?;
        } else {
          drop(stat_rx);
          let (r_stop, r_gate, r_bound, r_stat, r_tx) = (
            stop.clone(),
            boot_gate.clone(),
            Rc::clone(&module_bound),
            Rc::clone(boot.stat_li()),
            ready_tx,
          );
          if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
            if wait_local_listeners_bound(&r_stop, &r_gate, &r_bound, &r_stat, expected_pg_stat_cnt)
              .await
              && let Some(tx) = r_tx
            {
              let _ = tx.try_send(true);
            }
          }) {
            stop.trigger();
            return Err(Error::Server(format!(
              "failed to spawn listener readiness notifier: {err}"
            )));
          }
        }

        spawn_stat_reporter(local + 1, boot.metric(), boot.stat_li(), stat_tx, &stop);
        let stop_engine = Rc::clone(&engine);
        #[cfg(any(
          feature = "role-obj",
          feature = "role-kv",
          feature = "role-s3",
          feature = "role-worker",
          feature = "role-compact",
          feature = "mail_send"
        ))]
        let node_obj = engine.backend.obj();
        #[cfg(not(any(
          feature = "role-obj",
          feature = "role-kv",
          feature = "role-s3",
          feature = "role-worker",
          feature = "role-compact",
          feature = "mail_send"
        )))]
        let _ = &engine.backend;
        #[cfg(feature = "worker_workerd")]
        let commit_wake = engine.backend.commit_wake();

        let worker_res = pinned(|| {
          serve_worker(WorkerCtx {
            cfg,
            engine,
            auth,
            worker_core_id,
            net_cfg: net,
            tls_cfg: tls,
            cancel,
            registry,
            scope: Rc::clone(&scope),
            notify: true,
            stop: stop.clone(),
            stat_li: Rc::clone(boot.stat_li()),
            inv: Some(inv),
            peer_db,
            is_first: local == 0,
            stop_auth_on_exit: true,
            opener: |engine| Ok(KvOpener::<_>::new(engine)),
            hook: |engine| EmbedClusterHook::new(engine),
            module,
            deploy_rx: worker_deploy_rx,
            #[cfg(any(
              feature = "role-obj",
              feature = "role-kv",
              feature = "role-s3",
              feature = "role-worker",
              feature = "role-compact",
              feature = "mail_send"
            ))]
            obj: node_obj,
            #[cfg(feature = "worker_workerd")]
            commit_wake,
            roles: flags.roles,
            boot_gate,
          })
        })
        .await;
        let result = match (worker_res, handoff.extra_watch_rx) {
          (Err(err), Some(watch_rx)) => {
            stop.trigger();
            let _ = watch_rx.recv().await;
            Err(err)
          }
          (Err(err), None) => Err(err),
          (Ok(()), Some(watch_rx)) => watch_rx.recv().await.unwrap_or_else(|_| {
            Err(Error::Server(String::from(
              "backend listener watcher dropped",
            )))
          }),
          (Ok(()), None) => Ok(()),
        };
        stop_engine.stop_all_subscription();
        if local == 0 {
          boot.drain_under_grace(Vec::new()).await;
        }
        finalize_core_outcome(&boot, result, &core_stop_tx_li)
      })
      .await
    }
    None => Err(Error::Server(String::from("invalid SQL worker core index"))),
  };

  if result.is_err() {
    send_stop_all(&stop_tx_li, true);
  }
  result.map_err(|err| err.to_string())
}
