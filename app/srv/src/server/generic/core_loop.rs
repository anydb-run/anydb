//! Per-core execution loop for non-PostgreSQL server topologies.

use core::{result::Result as CoreResult, time::Duration};
use std::{path::PathBuf, rc::Rc};

use anydb_net::Shutdown;
use anydb_runtime::RuntimeMetric;
#[cfg(any(
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
use anydb_tenant::TenantPlane;
use hio::{Either, rt::CoreCtx, select};
use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
use sd_reload::DrainGate;

#[cfg(feature = "worker_workerd")]
use super::worker::spawn_generic_worker_loop;
use crate::{
  admin::http::AdminState,
  config::DaemonCfg,
  error::Error,
  reload::{
    DrainRx, DrainTx, ReloadHandle, UnpinnedReexecClient, arm_reload_watcher,
    spawn_core_drain_agent,
  },
  role::{ResolvedRoles, install_raw_dev_cache},
  server::{
    admin_uds::BootGate,
    bootstrap::{
      ServerBootstrap, StatRx, StatTx, StopRx, StopTx, await_listener_li, finalize_core_outcome,
      spawn_signal_fanout, spawn_stop_bridge,
    },
    generic::{ModuleCoreCtx, ModuleServiceMask, RealModuleListener},
    node, pinned,
    scope::ModuleScope,
    stat::spawn_stat_reporter,
  },
};
#[cfg(feature = "worker_workerd")]
use crate::admin::http::{DeployRx, deploy_channel};
#[cfg(any(
  feature = "role-kv",
  feature = "role-sql",
  feature = "role-s3",
  feature = "role-compact",
  feature = "role-cron",
  feature = "role-worker",
  feature = "dns",
  feature = "mail_send"
))]
use crate::server::{
  admin_uds::{ensure_startup_bootstrap_wait, spawn_admin_uds_task, spawn_bootstrap_poll_watcher},
  node_kv::{KvNodeMesh, NodeKvBootOpts},
};
#[cfg(all(
  feature = "role-consensus",
  not(any(
    feature = "role-kv",
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-compact",
    feature = "role-cron",
    feature = "role-worker",
    feature = "dns",
    feature = "mail_send"
  ))
))]
use crate::server::node_witness::WitnessRelayMesh;
#[cfg(any(feature = "dns", feature = "mail_send"))]
use crate::service::PreloadedServices;

pub(super) struct GenericCoreArgs {
  pub(super) worker_cfg: DaemonCfg,
  pub(super) roles: ResolvedRoles,
  pub(super) mask: ModuleServiceMask,
  pub(super) actual_cnt: usize,
  pub(super) node_id: u32,
  pub(super) my_rx: Option<StopRx>,
  pub(super) external_rx: MAsyncRx<mpmc::Null>,
  pub(super) signal_tx_li: Vec<StopTx>,
  pub(super) stat_tx: StatTx,
  pub(super) stat_rx: StatRx,
  pub(super) boot_tx_li: Vec<MAsyncTx<mpmc::One<bool>>>,
  pub(super) boot_rx: Option<MAsyncRx<mpmc::One<bool>>>,
  pub(super) ready_tx: Option<MAsyncTx<mpmc::One<bool>>>,
  pub(super) ready_rx_li: Vec<MAsyncRx<mpmc::One<bool>>>,
  pub(super) drain_tx_li: Vec<DrainTx>,
  pub(super) drain_rx: Option<DrainRx>,
  pub(super) reexec: Option<UnpinnedReexecClient>,
  pub(super) raw_dev_cache: Vec<(PathBuf, bool)>,
  #[cfg(any(
    feature = "role-kv",
    feature = "role-sql",
    feature = "role-s3",
    feature = "role-compact",
    feature = "role-cron",
    feature = "role-worker",
    feature = "dns",
    feature = "mail_send"
  ))]
  pub(super) kv_mesh: KvNodeMesh,
  #[cfg(all(
    feature = "role-consensus",
    not(any(
      feature = "role-kv",
      feature = "role-sql",
      feature = "role-s3",
      feature = "role-compact",
      feature = "role-cron",
      feature = "role-worker",
      feature = "dns",
      feature = "mail_send"
    ))
  ))]
  pub(super) witness_relay: WitnessRelayMesh,
  #[cfg(any(feature = "dns", feature = "mail_send"))]
  pub(super) preloaded_services: PreloadedServices,
}

pub(super) async fn drive_generic_core(ctx: CoreCtx, args: GenericCoreArgs) -> CoreResult<(), String> {
  let GenericCoreArgs {
    worker_cfg,
    roles,
    mask,
    actual_cnt,
    node_id,
    my_rx,
    external_rx,
    signal_tx_li,
    stat_tx,
    stat_rx,
    boot_tx_li,
    boot_rx,
    ready_tx,
    ready_rx_li,
    drain_tx_li,
    drain_rx,
    reexec,
    raw_dev_cache,
    #[cfg(any(
      feature = "role-kv",
      feature = "role-sql",
      feature = "role-s3",
      feature = "role-compact",
      feature = "role-cron",
      feature = "role-worker",
      feature = "dns",
      feature = "mail_send"
    ))]
    kv_mesh,
    #[cfg(all(
      feature = "role-consensus",
      not(any(
        feature = "role-kv",
        feature = "role-sql",
        feature = "role-s3",
        feature = "role-compact",
        feature = "role-cron",
        feature = "role-worker",
        feature = "dns",
        feature = "mail_send"
      ))
    ))]
    witness_relay,
    #[cfg(any(feature = "dns", feature = "mail_send"))]
    preloaded_services,
  } = args;
  #[cfg(not(feature = "worker_workerd"))]
  if roles.worker {
    return Err(String::from(
      "worker role requested without a compiled worker runtime",
    ));
  }
  #[cfg(not(feature = "role-cron"))]
  if roles.cron {
    return Err(String::from(
      "cron role requested without role-cron compiled",
    ));
  }
  install_raw_dev_cache(&raw_dev_cache);
  let boot = ServerBootstrap::new(&worker_cfg, Shutdown::new(), Rc::new(RuntimeMetric::new()))
    .with_worker_cnt(actual_cnt);
  let scope = Rc::new(ModuleScope::new());
  let stop = boot.stop().clone();
  let boot_gate = BootGate::new(false);
  spawn_stop_bridge(stop.clone(), my_rx, external_rx);
  #[cfg(feature = "worker_workerd")]
  let mut worker_deploy_rx: Option<DeployRx> = None;
  let mut reload_handle: Option<ReloadHandle> = if ctx.core_idx == 0 {
    spawn_signal_fanout(stop.clone(), signal_tx_li.clone());
    let handle = arm_reload_watcher(
      stop.clone(),
      signal_tx_li.clone(),
      drain_tx_li,
      Duration::from_millis(worker_cfg.shutdown_grace_ms),
      reexec,
      Some(Rc::clone(boot.stat_li())),
    );
    let admin_state = AdminState::new(boot.snapshot(node_id, 0), None, None, Some(stat_rx))
      .with_boot_ready(boot_gate.ready_flag());
    #[cfg(any(
      feature = "role-kv",
      feature = "role-sql",
      feature = "role-s3",
      feature = "role-compact",
      feature = "role-cron",
      feature = "role-worker",
      feature = "dns",
      feature = "mail_send"
    ))]
    let admin_state = if roles.consensus || roles.kv {
      admin_state.with_witness(kv_mesh.witness_ctrl_tx())
    } else {
      admin_state
    };
    #[cfg(all(
      feature = "role-consensus",
      not(any(
        feature = "role-kv",
        feature = "role-sql",
        feature = "role-s3",
        feature = "role-compact",
        feature = "role-cron",
        feature = "role-worker",
        feature = "dns",
        feature = "mail_send"
      ))
    ))]
    let admin_state = if roles.consensus {
      admin_state.with_witness(witness_relay.ctrl_tx())
    } else {
      admin_state
    };
    #[cfg(feature = "worker_workerd")]
    let admin_state = if roles.worker {
      let (tx, rx) = deploy_channel();
      worker_deploy_rx = Some(rx);
      admin_state.with_deploy(tx)
    } else {
      admin_state
    };
    boot.spawn_admin(worker_cfg.admin_listen, admin_state);
    Some(handle)
  } else {
    drop(stat_rx);
    None
  };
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
  spawn_stat_reporter(
    ctx.core_idx + 1,
    boot.metric(),
    boot.stat_li(),
    stat_tx,
    boot.stop(),
  );
  let result = pinned(|| async {
    #[cfg(any(
      feature = "role-obj",
      feature = "role-kv",
      feature = "role-sql",
      feature = "role-s3",
      feature = "role-consensus",
      feature = "role-worker",
      feature = "role-cron",
      feature = "role-compact",
      feature = "dns",
      feature = "mail_send"
    ))]
    let mut handle_li = Vec::new();
    #[cfg(not(any(
      feature = "role-obj",
      feature = "role-kv",
      feature = "role-sql",
      feature = "role-s3",
      feature = "role-consensus",
      feature = "role-worker",
      feature = "role-cron",
      feature = "role-compact",
      feature = "dns",
      feature = "mail_send"
    )))]
    let handle_li = Vec::new();

    #[cfg(any(
      feature = "role-obj",
      feature = "role-kv",
      feature = "role-sql",
      feature = "role-s3",
      feature = "role-worker",
      feature = "role-compact",
      feature = "mail_send"
    ))]
    let node_obj = {
      let (obj, obj_handles) = node::boot_node_obj(&worker_cfg, roles, ctx.core_idx, &stop).await?;
      handle_li.extend(obj_handles);
      obj
    };

    #[cfg(feature = "role-consensus")]
    {
      #[cfg(any(
        feature = "role-kv",
        feature = "role-sql",
        feature = "role-s3",
        feature = "role-compact",
        feature = "role-cron",
        feature = "role-worker",
        feature = "dns",
        feature = "mail_send"
      ))]
      let relay = Some(kv_mesh.witness.clone());
      #[cfg(not(any(
        feature = "role-kv",
        feature = "role-sql",
        feature = "role-s3",
        feature = "role-compact",
        feature = "role-cron",
        feature = "role-worker",
        feature = "dns",
        feature = "mail_send"
      )))]
      let relay = Some(witness_relay.clone());
      if let Some(witness_handle) =
        node::boot_node_witness_with_relay(&worker_cfg, roles, node_id, ctx.core_idx, relay, &stop)
          .await?
      {
        handle_li.push(witness_handle);
      }
    }

    #[cfg(any(
      feature = "role-kv",
      feature = "role-sql",
      feature = "role-s3",
      feature = "role-compact",
      feature = "role-cron",
      feature = "role-worker",
      feature = "dns",
      feature = "mail_send"
    ))]
    let node_kv = {
      let (kv, kv_handles) = node::boot_node_kv_with_mesh(
        &worker_cfg,
        roles,
        NodeKvBootOpts {
          node_id,
          core_idx: ctx.core_idx,
          #[cfg(any(
            feature = "role-obj",
            feature = "role-kv",
            feature = "role-sql",
            feature = "role-s3",
            feature = "role-worker",
            feature = "role-compact",
            feature = "mail_send"
          ))]
          obj: node_obj.clone(),
          mesh: Some(kv_mesh.clone()),
        },
        &stop,
      )
      .await?;
      handle_li.extend(kv_handles);
      kv
    };

    #[cfg(any(
      feature = "role-kv",
      feature = "role-sql",
      feature = "role-s3",
      feature = "role-compact",
      feature = "role-cron",
      feature = "role-worker",
      feature = "dns",
      feature = "mail_send"
    ))]
    let has_kv = node_kv.is_some();
    #[cfg(not(any(
      feature = "role-kv",
      feature = "role-sql",
      feature = "role-s3",
      feature = "role-compact",
      feature = "role-cron",
      feature = "role-worker",
      feature = "dns",
      feature = "mail_send"
    )))]
    let has_kv = false;

    let initialized = if stop.hit() {
      for tx in &boot_tx_li {
        let _ = tx.try_send(false);
      }
      false
    } else if ctx.core_idx == 0 {
      #[cfg(any(
        feature = "role-kv",
        feature = "role-sql",
        feature = "role-s3",
        feature = "role-compact",
        feature = "role-cron",
        feature = "role-worker",
        feature = "dns",
        feature = "mail_send"
      ))]
      if let Some(kv_backend) = node_kv.as_ref() {
        let plane = Rc::new(
          TenantPlane::new(kv_backend.clone())
            .map_err(|err| Error::Server(format!("tenant plane init failed: {err}")))?,
        );
        if let Some(admin_uds_path) = worker_cfg.admin_uds.clone() {
          spawn_admin_uds_task(
            Rc::clone(&plane),
            admin_uds_path,
            worker_cfg.node_key.clone(),
            boot_gate.clone(),
            &stop,
          )
          .await?;
        }
        spawn_bootstrap_poll_watcher(&plane, &boot_gate, &stop)?;
        match ensure_startup_bootstrap_wait(
          &plane,
          worker_cfg.node.consensus_peer_li.len() > 1,
          &stop,
        )
        .await
        {
          Ok(true) => boot_gate.mark_ready(),
          Ok(false) => {}
          Err(_) if stop.hit() => {}
          Err(err) => return Err(err),
        }
        if let Some(rh) = reload_handle.as_ref() {
          rh.notify_pre_init_if_needed(
            worker_cfg.admin_uds.is_some(),
            boot_gate.is_ready(),
            &stop,
          );
        }
        let ok = boot_gate.wait_ready(&stop).await;
        for tx in &boot_tx_li {
          let _ = tx.try_send(ok);
        }
        ok
      } else {
        boot_gate.mark_ready();
        for tx in &boot_tx_li {
          let _ = tx.try_send(true);
        }
        true
      }
      #[cfg(not(any(
        feature = "role-kv",
        feature = "role-sql",
        feature = "role-s3",
        feature = "role-compact",
        feature = "role-cron",
        feature = "role-worker",
        feature = "dns",
        feature = "mail_send"
      )))]
      {
        boot_gate.mark_ready();
        for tx in &boot_tx_li {
          let _ = tx.try_send(true);
        }
        true
      }
    } else if let Some(rx) = boot_rx {
      let ok = matches!(
        select(stop.wait(), rx.recv()).await,
        Either::Right(Ok(true))
      );
      if ok {
        boot_gate.mark_ready();
      }
      ok
    } else if !has_kv {
      boot_gate.mark_ready();
      true
    } else {
      false
    };

    if !initialized {
      return await_listener_li(&stop, handle_li).await;
    }

    #[cfg(feature = "role-compact")]
    if let Some(compact_handle) =
      node::spawn_compact_worker(&worker_cfg, roles, ctx.core_idx, node_obj.clone(), &stop)?
    {
      handle_li.push(compact_handle);
    }

    #[cfg(feature = "role-s3")]
    if roles.s3 && ctx.core_idx == 0 {
      handle_li.extend(node::spawn_s3_gateway(
        &worker_cfg,
        roles,
        ctx.core_idx,
        node_kv.as_ref(),
        node_obj.clone(),
        &stop,
      )?);
    }

    #[cfg(any(
      feature = "role-kv",
      feature = "role-sql",
      feature = "role-s3",
      feature = "role-compact",
      feature = "role-cron",
      feature = "role-worker",
      feature = "dns",
      feature = "mail_send"
    ))]
    if let Some(kv_backend) = node_kv {
      #[cfg(feature = "worker_workerd")]
      if roles.worker {
        let worker_obj = node_obj.clone().ok_or_else(|| {
          Error::Invalid(String::from(
            "worker runtime requires a configured local or remote ObjStore",
          ))
        })?;
        handle_li.push(spawn_generic_worker_loop(
          kv_backend.clone(),
          worker_obj,
          roles.cron && ctx.core_idx == 0,
          node_id,
          stop.clone(),
          worker_deploy_rx.take(),
        )?);
      } else {
        let _ = worker_deploy_rx.take();
        #[cfg(feature = "role-cron")]
        if roles.cron && ctx.core_idx == 0 {
          handle_li.push(node::spawn_generic_cron_loop(&kv_backend, node_id, &stop)?);
        }
      }
      #[cfg(not(feature = "worker_workerd"))]
      {
        #[cfg(feature = "role-cron")]
        if roles.cron && ctx.core_idx == 0 {
          handle_li.push(node::spawn_generic_cron_loop(&kv_backend, node_id, &stop)?);
        }
      }
      let module = RealModuleListener::with_mask(mask);
      #[cfg(any(feature = "dns", feature = "mail_send"))]
      let module = module.with_preloaded(preloaded_services);
      let mctx = ModuleCoreCtx {
        cfg: &worker_cfg,
        backend: &kv_backend,
        scope: &scope,
        node_id,
        core_id: u32::try_from(ctx.core_idx).unwrap_or(0),
        stop: &stop,
        stat_li: boot.stat_li(),
      };
      #[cfg(any(
        feature = "role-obj",
        feature = "role-kv",
        feature = "role-sql",
        feature = "role-s3",
        feature = "role-worker",
        feature = "role-compact",
        feature = "mail_send"
      ))]
      let extra = module
        .spawn_li_with_obj_gated(mctx, node_obj, drain_gate.as_ref())
        .await?;
      #[cfg(not(any(
        feature = "role-obj",
        feature = "role-kv",
        feature = "role-sql",
        feature = "role-s3",
        feature = "role-worker",
        feature = "role-compact",
        feature = "mail_send"
      )))]
      let extra = module.spawn_li_gated(mctx, drain_gate.as_ref()).await?;
      handle_li.extend(extra);
    }

    #[cfg(not(any(
      feature = "role-kv",
      feature = "role-sql",
      feature = "role-s3",
      feature = "role-compact",
      feature = "role-cron",
      feature = "role-worker",
      feature = "dns",
      feature = "mail_send"
    )))]
    {
      #[cfg(feature = "role-obj")]
      let _ = &node_obj;
      let _ = (&scope, roles, mask);
    }

    if let Some(tx) = ready_tx {
      let _ = tx.try_send(true);
    }
    if let Some(rh) = reload_handle.take() {
      let mut all_ready = !stop.hit();
      for rx in ready_rx_li {
        if !matches!(
          select(stop.wait(), rx.recv()).await,
          Either::Right(Ok(true))
        ) {
          all_ready = false;
          break;
        }
      }
      if all_ready && !stop.hit() {
        let _ = rh.notify_status_ready("ready");
      }
    }

    await_listener_li(&stop, handle_li).await
  })
  .await;
  if result.is_err() {
    stop.trigger();
    for tx in &signal_tx_li {
      let _ = tx.try_send(());
    }
  }
  if ctx.core_idx == 0 {
    boot.drain_under_grace(Vec::new()).await;
  }
  finalize_core_outcome(&boot, result, &signal_tx_li).map_err(|err| err.to_string())
}
