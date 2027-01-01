//! Cold-boot stage helpers for the generic non-PostgreSQL core loop.

use core::{cell::RefCell, future::Future};
use std::rc::Rc;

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
use hio_conn::CoreStat as ServerStat;
use hio_exec::cold_pin;
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use hio_exec::try_spawn_local_in;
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
    kv_gate::{
      CoreBootCtx, KvBootstrapArgs, KvHandle, KvServiceArgs, MeshHandle, ObjHandle, ServicePreload,
    },
  },
  AdminDeployHandle,
};
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use crate::admin::serve_worker_secrets;
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use crate::admin::worker_secret::WorkerSecretRx;
#[cfg(any(
  feature = "role-sql",
  feature = "role-kv",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-cron",
  feature = "dns",
  feature = "mail_send"
))]
use crate::error::Error;
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use crate::server::sched::BACKGROUND_GROUP;
#[cfg(feature = "worker_workerd")]
use crate::server::stat::OutboxProbeSlot;
#[cfg(all(feature = "worker_workerd", feature = "role-sql"))]
use crate::worker_runtime::load_worker_secret_keyring;
use crate::{
  admin::http::AdminAuthPlaneSlot,
  error::Result,
  role::RawDevCache,
  server::{bootstrap::ListenerHandle, scope::ModuleScope},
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
use crate::{
  config::DaemonCfg,
  role::ResolvedRoles,
  server::node_topo::{ClusterDrainCtx, resolve_cluster_drain_ctx},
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
      let plane = TenantPlane::new(backend.clone())
        .map_err(|err| Error::Server(format!("admin auth tenant plane init failed: {err}")))?;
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
        .map_err(|err| Error::Server(format!("tenant plane init failed: {err}")))?;
      let ring = load_worker_secret_keyring(boot.cfg)?;
      let secret_stop = boot.stop.clone();
      service_handles.push(
        try_spawn_local_in(BACKGROUND_GROUP, async move {
          serve_worker_secrets(plane, ring, secret_rx, secret_stop).await;
          Ok::<(), Error>(())
        })
        .map_err(|err| Error::Server(format!("failed to spawn worker secret service: {err}")))?,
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
