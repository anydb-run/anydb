//! Per-core execution loop for non-PostgreSQL server topologies.

use core::{
  cell::{Cell, RefCell},
  result::Result as CoreResult,
  time::Duration,
};
use std::rc::Rc;

use anydb_net::Shutdown;
#[cfg(any(
  feature = "role-sql",
  feature = "role-kv",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-cron",
  feature = "dns",
  feature = "mail_send"
))]
use anydb_tenant::TenantPlane;
use hio::rt::CoreCtx;
use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
use hio_exec::{Either, cold_stack, select, try_spawn_local_in};
use sd_reload::DrainGate;

#[cfg(feature = "role-s3")]
use super::S3Handoff;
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
use super::boot_incarnation_now_ms;
use super::{
  ModuleServiceMask,
  coord::{ControlChannels, CoreCoordRoute},
  kv_gate::{
    CoreBootCtx, KvBootstrapArgs, KvHandle, KvServiceArgs, MeshHandle, ObjHandle, ServicePreload,
    broadcast_boot,
  },
};
#[cfg(feature = "worker_workerd")]
use crate::admin::http::{DeployRx, deploy_channel};
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use crate::admin::{serve_worker_secrets, worker_secret_channel};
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
use crate::server::node_topo::{ClusterDrainCtx, resolve_cluster_drain_ctx};
#[cfg(not(feature = "worker_workerd"))]
use crate::server::stat::spawn_stat_reporter;
#[cfg(feature = "worker_workerd")]
use crate::server::stat::{OutboxProbeSlot, spawn_stat_reporter_with_outbox};
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use crate::worker_runtime::load_worker_secret_keyring;
use crate::{
  RuntimeMetric,
  admin::http::AdminState,
  config::DaemonCfg,
  error::{Error, Result},
  reload::{ReloadHandle, arm_reload_watcher, spawn_core_drain_agent},
  role::{RawDevCache, ResolvedRoles},
  server::{
    admin_uds::BootGate,
    bootstrap::{
      ServerBootstrap, await_listener_li, finalize_core_outcome, prefer_primary_error,
      spawn_signal_fanout, spawn_stop_bridge,
    },
    sched::BACKGROUND_GROUP,
    scope::ModuleScope,
  },
};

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
struct BackendReleaseGuard(Vec<MAsyncTx<mpmc::One<()>>>);

impl BackendReleaseGuard {
  /// Drains the retained senders, waking every listening sibling gate once.
  fn release(&mut self) {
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

/// Returns whether any `ANYDB_INIT_*` password variable requests env-driven bootstrap.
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
fn bootstrap_env_configured() -> bool {
  use std::env::var_os;

  let set = |k| var_os(k).is_some_and(|v| !v.is_empty());
  set("ANYDB_INIT_PASSWORD_FILE") || set("ANYDB_INIT_PASSWORD") || set("ANYDB_INIT_ADMIN_PASSWORD")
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
  #[cfg(any(
    feature = "role-sql",
    feature = "role-kv",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-cron",
    feature = "dns",
    feature = "mail_send"
  ))]
  let mut auth_plane_slot = None;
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
    let () = {
      auth_plane_slot = Some(admin_state.auth_plane_slot());
    };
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
    Some(handle)
  } else {
    drop(stat_rx);
    None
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
  let result = cold_stack(async {
    let (mut service_handles, mut backend_handles) = (Vec::new(), Vec::new());
    let (backend_stop, early_boot_done) = (Shutdown::new(), Shutdown::new());
    let (early_stop, early_backend_stop, early_done) =
      (stop.clone(), backend_stop.clone(), early_boot_done.clone());
    let early_watch = match try_spawn_local_in(BACKGROUND_GROUP, async move {
      if matches!(
        select(early_stop.wait(), early_done.wait()).await,
        Either::Left(())
      ) {
        early_backend_stop.trigger();
      }
    }) {
      Ok(handle) => handle,
      Err(err) => {
        if ctx.core_idx == 0 {
          broadcast_boot(&boot_tx_li, false);
          backend_release_guard.release();
        } else if let Some(tx) = service_done_tx {
          let _ = tx.try_send(());
        }
        return Err(Error::Server(format!(
          "failed to spawn boot shutdown watcher: {err}"
        )));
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
    let backend_boot_res: Result<_> = Box::pin(async {
      let node_obj =
        ObjHandle::boot_with_cache(backend_boot, Some(&raw_dev_cache), &mut backend_handles)
          .await?;
      #[cfg(any(
        feature = "role-obj",
        feature = "role-kv",
        feature = "role-sql",
        feature = "role-s3",
        feature = "role-worker",
        feature = "role-compact",
        feature = "mail_send"
      ))]
      let witness_cluster_identity = node_obj
        .inner
        .as_ref()
        .and_then(|store| store.stable_cluster_identity());
      #[cfg(not(any(
        feature = "role-obj",
        feature = "role-kv",
        feature = "role-sql",
        feature = "role-s3",
        feature = "role-worker",
        feature = "role-compact",
        feature = "mail_send"
      )))]
      let witness_cluster_identity: Option<[u8; 16]> = None;
      Box::pin(mesh.boot_witness(backend_boot, witness_cluster_identity, &mut backend_handles))
        .await?;
      let node_kv = Box::pin(KvHandle::boot(
        backend_boot,
        &node_obj,
        &mesh,
        &mut backend_handles,
      ))
      .await?;
      #[cfg(any(
        feature = "role-sql",
        feature = "role-kv",
        feature = "role-s3",
        feature = "role-worker",
        feature = "role-cron",
        feature = "dns",
        feature = "mail_send"
      ))]
      if let Some(slot) = auth_plane_slot.as_ref()
        && let Some(backend) = node_kv.kv_backend()
      {
        let plane = TenantPlane::new(backend.clone())
          .map_err(|err| Error::Server(format!("admin auth tenant plane init failed: {err}")))?;
        slot.install(Rc::new(plane));
      }
      Ok((node_obj, node_kv))
    })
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
        let _ = await_listener_li(&backend_stop, backend_handles).await;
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
      Some(
        resolve_cluster_drain_ctx(
          &worker_cfg,
          roles,
          node_id,
          &mesh.kv_mesh,
          boot_inc.max(boot_incarnation_now_ms()),
        )
        .await,
      )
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
      let bstop = backend_stop.clone();
      let sstop = stop.clone();
      let berr = Rc::clone(&backend_err);
      match try_spawn_local_in(BACKGROUND_GROUP, async move {
        if let Err(err) = await_listener_li(&bstop, backend_handles).await {
          sstop.trigger();
          bstop.trigger();
          let mut slot = berr.borrow_mut();
          if slot.is_none() {
            *slot = Some(err);
          }
        }
      }) {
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
          return Err(Error::Server(format!(
            "failed to spawn generic backend listener watcher: {err}"
          )));
        }
      }
    };

    let initialized = if stop.hit() {
      broadcast_boot(&boot_tx_li, false);
      false
    } else if ctx.core_idx == 0 {
      let ok = match node_kv
        .wait_bootstrap(KvBootstrapArgs {
          cfg: &worker_cfg,
          witness_tx: roles.consensus.then(|| mesh.witness_ctrl_tx()).flatten(),
          boot_gate: &boot_gate,
          stop: &stop,
          reload_handle: reload_handle.as_ref(),
          obj: &node_obj,
          preloaded: &preloaded,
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
          needs_bootstrap: worker_cfg.admin_uds.is_some()
            || roles.sql
            || roles.s3
            || roles.worker
            || roles.cron
            || roles.dns
            || roles.mail
            || (roles.kv
              && (worker_cfg.node.consensus_peer_li.is_empty() || bootstrap_env_configured())),
        })
        .await
      {
        Ok(ok) => ok && !stop.hit(),
        Err(err) => {
          early_boot_done.trigger();
          let _ = early_watch.await;
          broadcast_boot(&boot_tx_li, false);
          backend_release_guard.release();
          backend_stop.trigger();
          if let Some(w) = backend_watch {
            let _ = w.await;
          }
          return Err(err);
        }
      };
      // Publish every descriptor before waking any sibling. A failed fan-out
      // must leave all workers gated, including those already holding a clone.
      #[cfg(feature = "role-s3")]
      if ok
        && let Some(route) = &s3_handoff
        && let Err(err) = route.publish(&worker_cfg)
      {
        early_boot_done.trigger();
        let _ = early_watch.await;
        broadcast_boot(&boot_tx_li, false);
        stop.trigger();
        node_kv.drain_admin_uds(&stop).await;
        backend_release_guard.release();
        backend_stop.trigger();
        if let Some(w) = backend_watch {
          let _ = w.await;
        }
        return Err(err);
      }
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
    early_boot_done.trigger();
    let _ = early_watch.await;

    let service_res = if !initialized || stop.hit() {
      #[cfg(feature = "role-s3")]
      {
        // Seal this core's empty handoff slot before leaving so a sibling still
        // accepting falls back to local adoption instead of queueing into a
        // core that will never serve.
        if let Some(handoff) = s3_handoff.as_ref() {
          let _ = handoff.route.seal();
        }
        drop(s3_handoff);
      }
      node_kv.drain_admin_uds(&stop).await;
      Ok(())
    } else {
      let spawn_res: Result<()> = async {
        node_obj.spawn_compact(service_boot, &mut service_handles)?;
        node_kv.spawn_s3(
          service_boot,
          &node_obj,
          &mut service_handles,
          #[cfg(feature = "role-s3")]
          s3_handoff.map(S3Handoff::take).transpose()?,
        )?;
        #[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
        if let Some(secret_rx) = worker_secret_rx.take()
          && let Some(backend) = node_kv.kv_backend()
        {
          let plane = TenantPlane::new(backend.clone())
            .map_err(|err| Error::Server(format!("tenant plane init failed: {err}")))?;
          let ring = load_worker_secret_keyring(&worker_cfg)?;
          let secret_stop = stop.clone();
          service_handles.push(
            try_spawn_local_in(BACKGROUND_GROUP, async move {
              serve_worker_secrets(plane, ring, secret_rx, secret_stop).await;
              Ok::<(), Error>(())
            })
            .map_err(|err| {
              Error::Server(format!("failed to spawn worker secret service: {err}"))
            })?,
          );
        }
        let deploy = deploy_handle
          .take()
          .unwrap_or_else(AdminDeployHandle::empty);
        Box::pin(node_kv.spawn_services(KvServiceArgs {
          boot: service_boot,
          mask,
          scope: &scope,
          stat_li: boot.stat_li(),
          obj: &node_obj,
          drain_gate: drain_gate.as_ref(),
          preloaded,
          deploy,
          #[cfg(feature = "worker_workerd")]
          outbox_probe,
          handle_li: &mut service_handles,
        }))
        .await?;
        Ok(())
      }
      .await;
      if let Err(err) = spawn_res {
        stop.trigger();
        for tx in &signal_tx_li {
          let _ = tx.try_send(());
        }
        node_kv.drain_admin_uds(&stop).await;
        let _ = await_listener_li(&stop, service_handles).await;
        Err(err)
      } else {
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
            service_ready.set(true);
            let _ = rh.notify_status_ready("ready");
          }
        }
        if service_handles.is_empty() {
          if backend_watch.is_some() {
            stop.wait().await;
          }
          Ok(())
        } else {
          await_listener_li(&stop, service_handles).await
        }
      }
    };
    if service_res.is_err() {
      stop.trigger();
      for tx in &signal_tx_li {
        let _ = tx.try_send(());
      }
    }
    let cluster_drain_res = if ctx.core_idx == 0 {
      if let Some(rx) = service_done_rx {
        for _ in 0..actual_cnt.saturating_sub(1) {
          if matches!(
            select(backend_stop.wait(), rx.recv()).await,
            Either::Left(()) | Either::Right(Err(_))
          ) {
            break;
          }
        }
      }
      let flush_err = service_res
        .as_ref()
        .err()
        .map_or(String::new(), ToString::to_string);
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
      let res = if let Some(ref dctx) = drain_ctx
        && initialized
        && !backend_stop.hit()
      {
        dctx
          .run_barrier(service_res.is_ok(), &flush_err, &backend_stop)
          .await
      } else {
        Ok(())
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
      let res = {
        let _ = (&drain_ctx, initialized, &backend_stop);
        if service_res.is_ok() {
          Ok(())
        } else {
          Err(Error::Server(flush_err))
        }
      };
      backend_release_guard.release();
      res
    } else {
      if let Some(tx) = service_done_tx {
        let _ = tx.try_send(());
      }
      // A sibling that never finished booting must not wait for a coordinator
      // release that this topology path will not drive.
      if initialized && let Some(rx) = backend_release_rx {
        let _ = select(backend_stop.wait(), rx.recv()).await;
      }
      Ok(())
    };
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
