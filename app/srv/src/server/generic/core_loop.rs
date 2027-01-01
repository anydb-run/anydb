//! Per-core execution loop for non-PostgreSQL server topologies.

use core::{
  cell::{Cell, RefCell},
  result::Result as CoreResult,
  time::Duration,
};
use std::rc::Rc;

use anydb_net::Shutdown;
use hio::rt::CoreCtx;
use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
use hio_exec::{Either, JoinHandle, cold_pin, select, try_spawn_local_in};
use sd_reload::DrainGate;

#[cfg(feature = "role-s3")]
use super::S3Handoff;
use super::{
  ModuleServiceMask,
  coord::{ControlChannels, CoreCoordRoute},
  kv_gate::{CoreBootCtx, MeshHandle, ServicePreload, broadcast_boot},
};
#[cfg(feature = "worker_workerd")]
use crate::admin::http::{DeployRx, deploy_channel};
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use crate::admin::worker_secret_channel;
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
use crate::server::node_topo::ClusterDrainCtx;
#[cfg(not(feature = "worker_workerd"))]
use crate::server::stat::spawn_stat_reporter;
#[cfg(feature = "worker_workerd")]
use crate::server::stat::{OutboxProbeSlot, spawn_stat_reporter_with_outbox};
use crate::{
  RuntimeMetric,
  admin::http::{AdminAuthPlaneSlot, AdminState},
  config::DaemonCfg,
  error::Error,
  reload::{ReloadHandle, arm_reload_watcher, spawn_core_drain_agent},
  role::{RawDevCache, ResolvedRoles},
  server::{
    admin_uds::BootGate,
    bootstrap::{
      ListenerHandle, ServerBootstrap, await_listener_li, finalize_core_outcome,
      prefer_primary_error, spawn_signal_fanout, spawn_stop_bridge,
    },
    hook::AllocReclaimGuard,
    sched::BACKGROUND_GROUP,
    scope::ModuleScope,
  },
};

#[path = "core_loop/boot.rs"]
mod boot;

/// Optional per-core `workerd` deploy channel pair.
pub(super) struct AdminDeployHandle {
  #[cfg(feature = "worker_workerd")]
  pub(super) rx: Option<DeployRx>,
}

impl AdminDeployHandle {
  pub(super) const fn empty() -> Self {
    Self {
      #[cfg(feature = "worker_workerd")]
      rx: None,
    }
  }

  pub(super) fn attach(admin_state: AdminState, roles: ResolvedRoles) -> (AdminState, Self) {
    #[cfg(feature = "worker_workerd")]
    if roles.worker {
      let (tx, rx) = deploy_channel();
      return (admin_state.with_deploy(tx), Self { rx: Some(rx) });
    }
    #[cfg(not(feature = "worker_workerd"))]
    let _ = roles;
    (admin_state, Self::empty())
  }
}

pub(super) struct GenericCoreArgs {
  pub(super) worker_cfg: DaemonCfg,
  pub(super) roles: ResolvedRoles,
  pub(super) mask: ModuleServiceMask,
  pub(super) actual_cnt: usize,
  pub(super) node_id: u32,
  pub(super) boot_inc: u64,
  pub(super) coord: CoreCoordRoute,
  pub(super) external_rx: MAsyncRx<mpmc::Null>,
  pub(super) raw_dev_cache: RawDevCache,
  pub(super) mesh: MeshHandle,
  pub(super) preloaded: ServicePreload,
  pub(super) service_done_tx: Option<MAsyncTx<mpmc::Ring<()>>>,
  pub(super) service_done_rx: Option<MAsyncRx<mpmc::Ring<()>>>,
  pub(super) backend_release_tx_li: Vec<MAsyncTx<mpmc::One<()>>>,
  pub(super) backend_release_rx: Option<MAsyncRx<mpmc::One<()>>>,
  #[cfg(feature = "role-s3")]
  pub(super) s3_handoff: Option<S3Handoff>,
}

/// Releases every sibling backend gate once when the coordinator core leaves the
/// boot path, including early failures and unwinds, so siblings parked in
/// `select(backend_stop.wait(), rx.recv())` are never left waiting forever.
pub(super) struct BackendReleaseGuard(pub(super) Vec<MAsyncTx<mpmc::One<()>>>);

impl BackendReleaseGuard {
  /// Drains the retained senders, waking every listening sibling gate once.
  pub(super) fn release(&mut self) {
    for tx in self.0.drain(..) {
      let _ = tx.try_send(());
    }
  }
}

impl Drop for BackendReleaseGuard {
  fn drop(&mut self) {
    self.release();
  }
}

#[inline(never)]
fn spawn_boot_shutdown_watch(
  stop: &Shutdown,
  backend_stop: &Shutdown,
  early_boot_done: &Shutdown,
) -> CoreResult<JoinHandle<()>, Error> {
  let (early_stop, early_backend_stop, early_done) =
    (stop.clone(), backend_stop.clone(), early_boot_done.clone());
  try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      if matches!(
        select(early_stop.wait(), early_done.wait()).await,
        Either::Left(())
      ) {
        early_backend_stop.trigger();
      }
    }),
  )
  .map_err(|err| Error::Server(format!("failed to spawn boot shutdown watcher: {err}")))
}

#[inline(never)]
fn spawn_backend_listener_watch(
  backend_stop: &Shutdown,
  stop: &Shutdown,
  backend_handles: Vec<ListenerHandle>,
  backend_err: &Rc<RefCell<Option<Error>>>,
) -> CoreResult<JoinHandle<()>, Error> {
  let bstop = backend_stop.clone();
  let sstop = stop.clone();
  let berr = Rc::clone(backend_err);
  try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      if let Err(err) = await_listener_li(&bstop, backend_handles).await {
        sstop.trigger();
        bstop.trigger();
        let mut slot = berr.borrow_mut();
        if slot.is_none() {
          *slot = Some(err);
        }
      }
    }),
  )
  .map_err(|err| {
    Error::Server(format!(
      "failed to spawn generic backend listener watcher: {err}"
    ))
  })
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
    boot_inc,
    coord,
    external_rx,
    raw_dev_cache,
    mesh,
    preloaded,
    service_done_tx,
    service_done_rx,
    backend_release_tx_li,
    backend_release_rx,
    #[cfg(feature = "role-s3")]
    s3_handoff,
  } = args;
  let mut backend_release_guard = BackendReleaseGuard(backend_release_tx_li);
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
  let _alloc_reclaim = AllocReclaimGuard::register();
  let scope = Rc::new(ModuleScope::new());
  let stop = boot.stop().clone();
  let boot_gate = BootGate::new(false);
  // Shared readiness flag exposed through AdminState /healthz; flipped only
  // after every worker core finished spawning its services and listeners.
  let service_ready = Rc::new(Cell::new(false));
  spawn_stop_bridge(stop.clone(), Some(stop_rx), external_rx);
  #[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
  let mut worker_secret_rx = None;
  let mut deploy_handle = None;
  let (mut reload_handle, auth_plane_slot): (Option<ReloadHandle>, Option<AdminAuthPlaneSlot>) =
    if ctx.core_idx == 0 {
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
        .with_boot_ready(Rc::clone(&service_ready));
      #[cfg(any(
        feature = "role-sql",
        feature = "role-kv",
        feature = "role-s3",
        feature = "role-worker",
        feature = "role-cron",
        feature = "dns",
        feature = "mail_send"
      ))]
      let slot = Some(admin_state.auth_plane_slot());
      #[cfg(not(any(
        feature = "role-sql",
        feature = "role-kv",
        feature = "role-s3",
        feature = "role-worker",
        feature = "role-cron",
        feature = "dns",
        feature = "mail_send"
      )))]
      let slot = None;
      let admin_state = mesh.attach_witness(admin_state, roles);
      #[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
      let admin_state = {
        let (tx, rx) = worker_secret_channel();
        worker_secret_rx = Some(rx);
        admin_state.with_worker_secret(tx)
      };
      let (admin_state, deploy) = AdminDeployHandle::attach(admin_state, roles);
      deploy_handle = Some(deploy);
      boot.spawn_admin(worker_cfg.admin_listen, admin_state);
      (Some(handle), slot)
    } else {
      drop(stat_rx);
      (None, None)
    };
  let drain_gate = reload_handle
    .as_ref()
    .map(|rh| rh.gate().clone())
    .or_else(|| {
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
    });
  #[cfg(feature = "worker_workerd")]
  let outbox_probe: OutboxProbeSlot = Rc::new(RefCell::new(None));
  #[cfg(feature = "worker_workerd")]
  spawn_stat_reporter_with_outbox(
    ctx.core_idx + 1,
    boot.metric(),
    boot.stat_li(),
    stat_tx,
    boot.stop(),
    Rc::clone(&outbox_probe),
  );
  #[cfg(not(feature = "worker_workerd"))]
  spawn_stat_reporter(
    ctx.core_idx + 1,
    boot.metric(),
    boot.stat_li(),
    stat_tx,
    boot.stop(),
  );
  let result = cold_pin(|| async {
    let mut backend_handles = Vec::new();
    let (backend_stop, early_boot_done) = (Shutdown::new(), Shutdown::new());
    let early_watch = match spawn_boot_shutdown_watch(&stop, &backend_stop, &early_boot_done) {
      Ok(handle) => handle,
      Err(err) => {
        if ctx.core_idx == 0 {
          broadcast_boot(&boot_tx_li, false);
          backend_release_guard.release();
        } else if let Some(tx) = service_done_tx {
          let _ = tx.try_send(());
        }
        return Err(err);
      }
    };

    let backend_boot = CoreBootCtx {
      cfg: &worker_cfg,
      roles,
      node_id,
      core_idx: ctx.core_idx,
      stop: &backend_stop,
    };
    let service_boot = CoreBootCtx {
      stop: &stop,
      ..backend_boot
    };
    let backend_boot_res = boot::boot_backends(
      backend_boot,
      &raw_dev_cache,
      &mesh,
      auth_plane_slot.as_ref(),
      &mut backend_handles,
    )
    .await;
    let (node_obj, node_kv) = match backend_boot_res {
      Ok(pair) => pair,
      Err(err) => {
        early_boot_done.trigger();
        let _ = early_watch.await;
        backend_stop.trigger();
        if ctx.core_idx == 0 {
          broadcast_boot(&boot_tx_li, false);
        }
        backend_release_guard.release();
        let _ = cold_pin(|| await_listener_li(&backend_stop, backend_handles)).await;
        if let Some(tx) = service_done_tx {
          let _ = tx.try_send(());
        }
        return Err(err);
      }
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
    let drain_ctx: Option<ClusterDrainCtx> = if ctx.core_idx == 0 {
      Some(boot::resolve_drain_ctx(&worker_cfg, roles, node_id, &mesh, boot_inc).await)
    } else {
      None
    };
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
    let drain_ctx = {
      let _ = (&mesh, boot_inc, node_id, roles);
      None::<()>
    };
    let backend_err: Rc<RefCell<Option<Error>>> = Rc::new(RefCell::new(None));
    let backend_watch = if backend_handles.is_empty() {
      None
    } else {
      match spawn_backend_listener_watch(&backend_stop, &stop, backend_handles, &backend_err) {
        Ok(h) => Some(h),
        Err(err) => {
          early_boot_done.trigger();
          let _ = early_watch.await;
          backend_stop.trigger();
          if ctx.core_idx == 0 {
            broadcast_boot(&boot_tx_li, false);
          }
          backend_release_guard.release();
          if let Some(tx) = service_done_tx {
            let _ = tx.try_send(());
          }
          return Err(err);
        }
      }
    };

    let boot_res = boot::run_bootstrap_phase(boot::BootstrapPhaseArgs {
      cfg: &worker_cfg,
      roles,
      core_idx: ctx.core_idx,
      node_kv: &node_kv,
      node_obj: &node_obj,
      mesh: &mesh,
      boot_gate: &boot_gate,
      boot_tx_li: &boot_tx_li,
      boot_rx,
      reload_handle: reload_handle.as_ref(),
      preloaded: &preloaded,
      stop: &stop,
      #[cfg(feature = "role-s3")]
      s3_handoff: s3_handoff.as_ref(),
    })
    .await;
    early_boot_done.trigger();
    let _ = early_watch.await;
    let initialized = match boot_res {
      Ok(ok) => ok,
      Err(err) => {
        backend_release_guard.release();
        backend_stop.trigger();
        if let Some(w) = backend_watch {
          let _ = w.await;
        }
        return Err(err);
      }
    };

    let deploy = deploy_handle
      .take()
      .unwrap_or_else(AdminDeployHandle::empty);
    let service_res = boot::run_services_phase(boot::ServicesPhaseArgs {
      initialized,
      stop: &stop,
      signal_tx_li: &signal_tx_li,
      ready_tx,
      ready_rx_li,
      reload_handle: reload_handle.take(),
      service_ready: &service_ready,
      has_backend_watch: backend_watch.is_some(),
      spawn_args: boot::CoreSpawnArgs {
        boot: service_boot,
        node_obj: &node_obj,
        node_kv: &node_kv,
        mask,
        scope: &scope,
        stat_li: boot.stat_li(),
        drain_gate: drain_gate.as_ref(),
        preloaded,
        deploy,
        #[cfg(feature = "role-s3")]
        s3_handoff,
        #[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
        worker_secret_rx: worker_secret_rx.take(),
        #[cfg(feature = "worker_workerd")]
        outbox_probe,
      },
    })
    .await;
    if service_res.is_err() {
      stop.trigger();
      for tx in &signal_tx_li {
        let _ = tx.try_send(());
      }
    }
    let flush_err = service_res
      .as_ref()
      .err()
      .map_or(String::new(), ToString::to_string);
    let cluster_drain_res = boot::run_drain_phase(boot::DrainPhaseArgs {
      core_idx: ctx.core_idx,
      actual_cnt,
      initialized,
      service_ok: service_res.is_ok(),
      flush_err,
      backend_stop: &backend_stop,
      service_done_tx,
      service_done_rx,
      backend_release_guard: &mut backend_release_guard,
      backend_release_rx,
      drain_ctx,
    })
    .await;
    backend_stop.trigger();
    let watch_res = match backend_watch {
      Some(watch) => watch.await.map_err(Error::from),
      None => Ok(()),
    };
    let backend_failure = backend_err.borrow_mut().take();
    if let Err(err) = service_res {
      return Err(match backend_failure {
        Some(berr) => prefer_primary_error(err, berr),
        None => err,
      });
    }
    if let Some(err) = backend_failure {
      return Err(err);
    }
    watch_res?;
    cluster_drain_res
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
