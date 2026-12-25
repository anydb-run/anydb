//! Per-core execution loop for non-PostgreSQL server topologies.

use core::{result::Result as CoreResult, time::Duration};
use std::rc::Rc;

use anydb_net::Shutdown;
use anydb_runtime::RuntimeMetric;
use hio::{Either, rt::CoreCtx, select};
use hio_chan::{MAsyncRx, mpmc};
use sd_reload::DrainGate;

use super::{
  ModuleServiceMask,
  coord::{ControlChannels, CoreCoordRoute},
  kv_gate::{
    AdminDeployHandle, CoreBootCtx, KvBootstrapArgs, KvHandle, KvServiceArgs, MeshHandle,
    ObjHandle, ServicePreload, broadcast_boot,
  },
};
use crate::{
  admin::http::AdminState,
  config::DaemonCfg,
  reload::{ReloadHandle, arm_reload_watcher, spawn_core_drain_agent},
  role::{RawDevCache, ResolvedRoles},
  server::{
    admin_uds::BootGate,
    bootstrap::{
      ListenerHandle, ServerBootstrap, await_listener_li, finalize_core_outcome,
      spawn_signal_fanout, spawn_stop_bridge,
    },
    pinned,
    scope::ModuleScope,
    stat::spawn_stat_reporter,
  },
};

pub(super) struct GenericCoreArgs {
  pub(super) worker_cfg: DaemonCfg,
  pub(super) roles: ResolvedRoles,
  pub(super) mask: ModuleServiceMask,
  pub(super) actual_cnt: usize,
  pub(super) node_id: u32,
  pub(super) coord: CoreCoordRoute,
  pub(super) external_rx: MAsyncRx<mpmc::Null>,
  pub(super) raw_dev_cache: RawDevCache,
  pub(super) mesh: MeshHandle,
  pub(super) preloaded: ServicePreload,
}

pub(super) async fn drive_generic_core(
  ctx: CoreCtx,
  args: GenericCoreArgs,
) -> CoreResult<(), String> {
  let GenericCoreArgs {
    worker_cfg,
    roles,
    mask,
    actual_cnt,
    node_id,
    coord,
    external_rx,
    raw_dev_cache,
    mesh,
    preloaded,
  } = args;
  let CoreCoordRoute {
    stop_rx,
    stop_tx_li: signal_tx_li,
    stat_tx,
    stat_rx,
    control,
  } = coord;
  let ControlChannels {
    boot_tx_li,
    boot_rx,
    ready_tx,
    ready_rx_li,
    drain_tx_li,
    drain_rx,
    reexec,
  } = control
    .into_worker_channels("generic topology")
    .map_err(|err| err.to_string())?;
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
  let boot = ServerBootstrap::new(&worker_cfg, Shutdown::new(), Rc::new(RuntimeMetric::new()))
    .with_worker_cnt(actual_cnt);
  let scope = Rc::new(ModuleScope::new());
  let stop = boot.stop().clone();
  let boot_gate = BootGate::new(false);
  spawn_stop_bridge(stop.clone(), Some(stop_rx), external_rx);
  let mut deploy_handle = None;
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
    let admin_state = mesh.attach_witness(admin_state, roles);
    let (admin_state, deploy) = AdminDeployHandle::attach(admin_state, roles);
    deploy_handle = Some(deploy);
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
    let mut handle_li: Vec<ListenerHandle> = Vec::new();
    let core_boot = CoreBootCtx {
      cfg: &worker_cfg,
      roles,
      node_id,
      core_idx: ctx.core_idx,
      stop: &stop,
    };
    let node_obj =
      ObjHandle::boot_with_cache(core_boot, Some(&raw_dev_cache), &mut handle_li).await?;
    mesh.boot_witness(core_boot, &mut handle_li).await?;
    let node_kv = KvHandle::boot(core_boot, &node_obj, &mesh, &mut handle_li).await?;

    let initialized = if stop.hit() {
      broadcast_boot(&boot_tx_li, false);
      false
    } else if ctx.core_idx == 0 {
      let ok = node_kv
        .wait_bootstrap(KvBootstrapArgs {
          cfg: &worker_cfg,
          boot_gate: &boot_gate,
          stop: &stop,
          reload_handle: reload_handle.as_ref(),
          obj: &node_obj,
          preloaded: &preloaded,
        })
        .await?;
      broadcast_boot(&boot_tx_li, ok);
      ok
    } else if let Some(rx) = boot_rx {
      let ok = matches!(
        select(stop.wait(), rx.recv()).await,
        Either::Right(Ok(true))
      );
      if ok {
        boot_gate.mark_ready();
      }
      ok
    } else if !node_kv.has_kv() {
      boot_gate.mark_ready();
      true
    } else {
      false
    };

    if !initialized {
      return await_listener_li(&stop, handle_li).await;
    }

    node_obj.spawn_compact(core_boot, &mut handle_li)?;
    node_kv.spawn_s3(core_boot, &node_obj, &mut handle_li)?;
    let deploy = deploy_handle
      .take()
      .unwrap_or_else(AdminDeployHandle::empty);
    node_kv
      .spawn_services(KvServiceArgs {
        boot: core_boot,
        mask,
        scope: &scope,
        stat_li: boot.stat_li(),
        obj: &node_obj,
        drain_gate: drain_gate.as_ref(),
        preloaded,
        deploy,
        handle_li: &mut handle_li,
      })
      .await?;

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
