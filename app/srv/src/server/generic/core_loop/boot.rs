//! Cold-boot stage helpers for the generic non-PostgreSQL core loop.

use core::{
  cell::{Cell, RefCell},
  future::Future,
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
use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
use hio_conn::CoreStat as ServerStat;
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use hio_exec::try_spawn_local_in;
use hio_exec::{Either, cold_pin, select};
use sd_reload::DrainGate;

#[cfg(feature = "role-s3")]
use super::super::S3Handoff;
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
use super::super::boot_incarnation_now_ms;
use super::{
  super::{
    ModuleServiceMask,
    coord::{OneBoolRx, OneBoolTx},
    kv_gate::{
      CoreBootCtx, KvBootstrapArgs, KvHandle, KvServiceArgs, MeshHandle, ObjHandle, ServicePreload,
      broadcast_boot,
    },
  },
  AdminDeployHandle, BackendReleaseGuard,
};
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use crate::admin::serve_worker_secrets;
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use crate::admin::worker_secret::WorkerSecretRx;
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
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use crate::server::sched::BACKGROUND_GROUP;
#[cfg(feature = "worker_workerd")]
use crate::server::stat::OutboxProbeSlot;
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use crate::worker_runtime::load_worker_secret_keyring;
use crate::{
  admin::http::AdminAuthPlaneSlot,
  config::DaemonCfg,
  error::Result,
  reload::ReloadHandle,
  role::{RawDevCache, ResolvedRoles},
  server::{
    admin_uds::BootGate,
    bootstrap::{ListenerHandle, StopTx, await_listener_li},
    scope::ModuleScope,
  },
};

pub(super) struct CoreSpawnArgs<'a> {
  pub(super) boot: CoreBootCtx<'a>,
  pub(super) node_obj: &'a ObjHandle,
  pub(super) node_kv: &'a KvHandle,
  pub(super) mask: ModuleServiceMask,
  pub(super) scope: &'a Rc<ModuleScope>,
  pub(super) stat_li: &'a Rc<RefCell<Vec<ServerStat>>>,
  pub(super) drain_gate: Option<&'a DrainGate>,
  pub(super) preloaded: ServicePreload,
  pub(super) deploy: AdminDeployHandle,
  #[cfg(feature = "role-s3")]
  pub(super) s3_handoff: Option<S3Handoff>,
  #[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
  pub(super) worker_secret_rx: Option<WorkerSecretRx>,
  #[cfg(feature = "worker_workerd")]
  pub(super) outbox_probe: OutboxProbeSlot,
}

/// Boots local/remote object, witness, and KV backends in isolated cold frames.
#[inline(never)]
pub(super) fn boot_backends<'a>(
  backend_boot: CoreBootCtx<'a>,
  raw_dev_cache: &'a RawDevCache,
  mesh: &'a MeshHandle,
  auth_plane_slot: Option<&'a AdminAuthPlaneSlot>,
  backend_handles: &'a mut Vec<ListenerHandle>,
) -> impl Future<Output = Result<(ObjHandle, KvHandle)>> + 'a {
  cold_pin(move || async move {
    let node_obj =
      cold_pin(|| ObjHandle::boot_with_cache(backend_boot, Some(raw_dev_cache), backend_handles))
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
    cold_pin(|| mesh.boot_witness(backend_boot, witness_cluster_identity, backend_handles)).await?;
    let node_kv =
      cold_pin(|| KvHandle::boot(backend_boot, &node_obj, mesh, backend_handles)).await?;
    #[cfg(any(
      feature = "role-sql",
      feature = "role-kv",
      feature = "role-s3",
      feature = "role-worker",
      feature = "role-cron",
      feature = "dns",
      feature = "mail_send"
    ))]
    if let Some(slot) = auth_plane_slot
      && let Some(backend) = node_kv.kv_backend()
    {
      let plane = TenantPlane::new(backend.clone()).map_err(|err| {
        crate::error::Error::Server(format!("admin auth tenant plane init failed: {err}"))
      })?;
      slot.install(Rc::new(plane));
    }
    #[cfg(not(any(
      feature = "role-sql",
      feature = "role-kv",
      feature = "role-s3",
      feature = "role-worker",
      feature = "role-cron",
      feature = "dns",
      feature = "mail_send"
    )))]
    let _ = auth_plane_slot;
    Ok((node_obj, node_kv))
  })
}

/// Resolves the core-0 cluster drain context outside the main core-loop frame.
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
#[inline(never)]
pub(super) fn resolve_drain_ctx<'a>(
  cfg: &'a DaemonCfg,
  roles: ResolvedRoles,
  node_id: u32,
  mesh: &'a MeshHandle,
  boot_inc: u64,
) -> impl Future<Output = ClusterDrainCtx> + 'a {
  cold_pin(move || {
    resolve_cluster_drain_ctx(
      cfg,
      roles,
      node_id,
      &mesh.kv_mesh,
      boot_inc.max(boot_incarnation_now_ms()),
    )
  })
}

/// Drives core-0 bootstrap and admin-UDS readiness in an isolated heap frame.
#[inline(never)]
pub(super) fn wait_kv_bootstrap<'a>(
  node_kv: &'a KvHandle,
  args: KvBootstrapArgs<'a>,
) -> impl Future<Output = Result<bool>> + 'a {
  cold_pin(move || node_kv.wait_bootstrap(args))
}

/// Spawns per-core compaction, S3, worker-secret, and protocol services off-stack.
#[inline(never)]
pub(super) fn spawn_core_services<'a>(
  args: CoreSpawnArgs<'a>,
  service_handles: &'a mut Vec<ListenerHandle>,
) -> impl Future<Output = Result<()>> + 'a {
  cold_pin(move || async move {
    let CoreSpawnArgs {
      boot,
      node_obj,
      node_kv,
      mask,
      scope,
      stat_li,
      drain_gate,
      preloaded,
      deploy,
      #[cfg(feature = "role-s3")]
      s3_handoff,
      #[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
      worker_secret_rx,
      #[cfg(feature = "worker_workerd")]
      outbox_probe,
    } = args;
    node_obj.spawn_compact(boot, service_handles)?;
    node_kv.spawn_s3(
      boot,
      node_obj,
      service_handles,
      #[cfg(feature = "role-s3")]
      s3_handoff.map(S3Handoff::take).transpose()?,
    )?;
    #[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
    if let Some(secret_rx) = worker_secret_rx
      && let Some(backend) = node_kv.kv_backend()
    {
      let plane = TenantPlane::new(backend.clone())
        .map_err(|err| crate::error::Error::Server(format!("tenant plane init failed: {err}")))?;
      let ring = load_worker_secret_keyring(boot.cfg)?;
      let secret_stop = boot.stop.clone();
      service_handles.push(
        try_spawn_local_in(
          BACKGROUND_GROUP,
          cold_pin(move || async move {
            serve_worker_secrets(plane, ring, secret_rx, secret_stop).await;
            Ok::<(), crate::error::Error>(())
          }),
        )
        .map_err(|err| {
          crate::error::Error::Server(format!("failed to spawn worker secret service: {err}"))
        })?,
      );
    }
    cold_pin(|| {
      node_kv.spawn_services(KvServiceArgs {
        boot,
        mask,
        scope,
        stat_li,
        obj: node_obj,
        drain_gate,
        preloaded,
        deploy,
        #[cfg(feature = "worker_workerd")]
        outbox_probe,
        handle_li: service_handles,
      })
    })
    .await?;
    Ok(())
  })
}

pub(super) struct BootstrapPhaseArgs<'a> {
  pub(super) cfg: &'a DaemonCfg,
  pub(super) roles: ResolvedRoles,
  pub(super) core_idx: usize,
  pub(super) node_kv: &'a KvHandle,
  pub(super) node_obj: &'a ObjHandle,
  pub(super) mesh: &'a MeshHandle,
  pub(super) boot_gate: &'a BootGate,
  pub(super) boot_tx_li: &'a [OneBoolTx],
  pub(super) boot_rx: Option<OneBoolRx>,
  pub(super) reload_handle: Option<&'a ReloadHandle>,
  pub(super) preloaded: &'a ServicePreload,
  pub(super) stop: &'a Shutdown,
  #[cfg(feature = "role-s3")]
  pub(super) s3_handoff: Option<&'a S3Handoff>,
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

/// Runs the core-0 bootstrap / sibling-wait phase in an isolated heap frame.
#[inline(never)]
pub(super) fn run_bootstrap_phase<'a>(
  args: BootstrapPhaseArgs<'a>,
) -> impl Future<Output = Result<bool>> + 'a {
  cold_pin(move || async move {
    let BootstrapPhaseArgs {
      cfg,
      roles,
      core_idx,
      node_kv,
      node_obj,
      mesh,
      boot_gate,
      boot_tx_li,
      boot_rx,
      reload_handle,
      preloaded,
      stop,
      #[cfg(feature = "role-s3")]
      s3_handoff,
    } = args;
    if stop.hit() {
      broadcast_boot(boot_tx_li, false);
      return Ok(false);
    }
    if core_idx == 0 {
      let ok = match wait_kv_bootstrap(
        node_kv,
        KvBootstrapArgs {
          cfg,
          witness_tx: roles.consensus.then(|| mesh.witness_ctrl_tx()).flatten(),
          boot_gate,
          stop,
          reload_handle,
          obj: node_obj,
          preloaded,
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
          needs_bootstrap: cfg.admin_uds.is_some()
            || roles.sql
            || roles.s3
            || roles.worker
            || roles.cron
            || roles.dns
            || roles.mail
            || (roles.kv && (cfg.node.consensus_peer_li.is_empty() || bootstrap_env_configured())),
        },
      )
      .await
      {
        Ok(ok) => ok && !stop.hit(),
        Err(err) => {
          broadcast_boot(boot_tx_li, false);
          return Err(err);
        }
      };
      #[cfg(feature = "role-s3")]
      if ok
        && let Some(route) = s3_handoff
        && let Err(err) = route.publish(cfg)
      {
        broadcast_boot(boot_tx_li, false);
        stop.trigger();
        node_kv.drain_admin_uds(stop).await;
        return Err(err);
      }
      broadcast_boot(boot_tx_li, ok);
      return Ok(ok);
    }
    if let Some(rx) = boot_rx {
      let ok = matches!(
        select(stop.wait(), rx.recv()).await,
        Either::Right(Ok(true))
      );
      if ok {
        boot_gate.mark_ready();
      }
      return Ok(ok);
    }
    if !node_kv.has_kv() {
      boot_gate.mark_ready();
      return Ok(true);
    }
    Ok(false)
  })
}

pub(super) struct ServicesPhaseArgs<'a> {
  pub(super) initialized: bool,
  pub(super) stop: &'a Shutdown,
  pub(super) signal_tx_li: &'a [StopTx],
  pub(super) ready_tx: Option<OneBoolTx>,
  pub(super) ready_rx_li: Vec<OneBoolRx>,
  pub(super) reload_handle: Option<ReloadHandle>,
  pub(super) service_ready: &'a Rc<Cell<bool>>,
  pub(super) has_backend_watch: bool,
  pub(super) spawn_args: CoreSpawnArgs<'a>,
}

/// Spawns and drives all per-core services in an isolated heap frame.
#[inline(never)]
pub(super) fn run_services_phase<'a>(
  args: ServicesPhaseArgs<'a>,
) -> impl Future<Output = Result<()>> + 'a {
  cold_pin(move || async move {
    let ServicesPhaseArgs {
      initialized,
      stop,
      signal_tx_li,
      ready_tx,
      ready_rx_li,
      mut reload_handle,
      service_ready,
      has_backend_watch,
      mut spawn_args,
    } = args;
    if !initialized || stop.hit() {
      #[cfg(feature = "role-s3")]
      {
        if let Some(handoff) = spawn_args.s3_handoff.as_ref() {
          let _ = handoff.route.seal();
        }
        drop(spawn_args.s3_handoff);
      }
      spawn_args.node_kv.drain_admin_uds(stop).await;
      return Ok(());
    }
    let node_kv = spawn_args.node_kv;
    let mut service_handles = Vec::new();
    if let Err(err) = spawn_core_services(spawn_args, &mut service_handles).await {
      stop.trigger();
      for tx in signal_tx_li {
        let _ = tx.try_send(());
      }
      node_kv.drain_admin_uds(stop).await;
      let _ = await_listener_li(stop, service_handles).await;
      return Err(err);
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
        service_ready.set(true);
        let _ = rh.notify_status_ready("ready");
      }
    }
    if service_handles.is_empty() {
      if has_backend_watch {
        stop.wait().await;
      }
      Ok(())
    } else {
      await_listener_li(stop, service_handles).await
    }
  })
}

pub(super) struct DrainPhaseArgs<'a> {
  pub(super) core_idx: usize,
  pub(super) actual_cnt: usize,
  pub(super) initialized: bool,
  pub(super) service_ok: bool,
  pub(super) flush_err: String,
  pub(super) backend_stop: &'a Shutdown,
  pub(super) service_done_tx: Option<MAsyncTx<mpmc::Ring<()>>>,
  pub(super) service_done_rx: Option<MAsyncRx<mpmc::Ring<()>>>,
  pub(super) backend_release_guard: &'a mut BackendReleaseGuard,
  pub(super) backend_release_rx: Option<MAsyncRx<mpmc::One<()>>>,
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
  pub(super) drain_ctx: Option<ClusterDrainCtx>,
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
  pub(super) drain_ctx: Option<()>,
}

/// Runs the post-service cluster drain barrier off-stack.
#[inline(never)]
pub(super) fn run_drain_phase<'a>(
  args: DrainPhaseArgs<'a>,
) -> impl Future<Output = Result<()>> + 'a {
  cold_pin(move || async move {
    let DrainPhaseArgs {
      core_idx,
      actual_cnt,
      initialized,
      service_ok,
      flush_err,
      backend_stop,
      service_done_tx,
      service_done_rx,
      backend_release_guard,
      backend_release_rx,
      drain_ctx,
    } = args;
    if core_idx == 0 {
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
        dctx.run_barrier(service_ok, &flush_err, backend_stop).await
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
        let _ = (&drain_ctx, initialized, backend_stop);
        if service_ok {
          Ok(())
        } else {
          Err(crate::error::Error::Server(flush_err))
        }
      };
      backend_release_guard.release();
      return res;
    }
    if let Some(tx) = service_done_tx {
      let _ = tx.try_send(());
    }
    if initialized && let Some(rx) = backend_release_rx {
      let _ = select(backend_stop.wait(), rx.recv()).await;
    }
    Ok(())
  })
}
