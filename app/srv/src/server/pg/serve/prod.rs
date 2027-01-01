//! Production PostgreSQL server bootstrap and storage-mesh wiring.

use core::{cell::RefCell, time::Duration};
use std::rc::Rc;

use anydb_base::Tso;
use anydb_catalog::MeshLockWake;
use anydb_net::Shutdown;
use anydb_pg_engine::{
  AnyDbBuilder, EngineCtx, Error as PgEngineError, KvOpener, cdc_feed::BackgroundCdcFeed,
  cluster::EmbedClusterHook,
};
use anydb_plugin_core::PluginSet;
use anydb_spi_type::EngineId;
use hio::{rt::PlatTopo, topo::pin_verify};
use hio_chan::oneshot;
use hio_exec::{Either, cold_pin, select, sleep, spawn_local, try_spawn_local_in};
use hio_sync::Notify;
use hio_trait::{Placement, Topology};

use super::{
  InstanceHooks, Plane, record_failure, register_module_static_schemas, serve_instance_inner,
};
#[cfg(any(feature = "dns", feature = "mail_send"))]
use crate::service::PreloadedServices;
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  role::{CompiledRoleMask, RawDevCache, validate_node_roles},
  server::{
    backup_root::{BackupRootOpener, runtime_backup_root_from_env},
    bootstrap::{await_listener_li, prefer_primary_error},
    drain::DrainTicket,
    generic::{ModuleServiceMask, RealModuleListener, cluster_node_id},
    kv_adapter::NodeKvBackend,
    node::now_ms,
    node_kv::KvNodeMesh,
    node_topo::resolve_cluster_drain_ctx,
    pg::{
      sched::BACKGROUND_GROUP,
      topology::{
        PgCoreBootCtx, boot_pg_core_backend, finish_serve_with_cluster_drain,
        pg_engine_cfg_for_daemon,
      },
    },
  },
};

// Each driver gets a child latch so dropping its caller wakes detached tasks without siblings.
pub(super) struct InstanceStop(pub(super) Shutdown);

impl Drop for InstanceStop {
  fn drop(&mut self) {
    self.0.trigger();
  }
}

/// Serves PostgreSQL and the admin endpoint applying `plugin_set` until `stop` hits.
///
/// # Errors
///
/// Returns the first listener or server failure.
pub(in crate::server) async fn serve_with_plugin_set(
  cfg: DaemonCfg,
  plugin_set: PluginSet,
  stop: Shutdown,
  drain: Option<DrainTicket>,
) -> Result<()> {
  // The builder and drain state form one large future; heap-allocate it so boot stays off the stack.
  let driver = InstanceStop(stop.child());
  let stop = driver.0.clone();
  let (tx, rx) = oneshot::channel();
  spawn_local(cold_pin(move || async move {
    let _ = tx.send(cold_pin(move || serve_production(cfg, plugin_set, stop, drain)).await);
  }));
  match rx.await {
    Ok(result) => result,
    Err(_) => Err(Error::Server("serve task exited unexpectedly".into())),
  }
}

/// Heap-boxed production body of [`serve_with_plugin_set`].
async fn serve_production(
  cfg: DaemonCfg,
  plugin_set: PluginSet,
  stop: Shutdown,
  drain: Option<DrainTicket>,
) -> Result<()> {
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[EngineId::PG])?;
  let node_id = cluster_node_id(&cfg)?;
  let boot_inc = now_ms().max(1);
  if !cfg.engine.shared.pin_cpu_li.is_empty() {
    let target = PlatTopo::probe()
      .map_err(Error::Hio)?
      .resolve_core_li(1, &Placement::PinList(cfg.engine.shared.pin_cpu_li.clone()))
      .map_err(|err| Error::Invalid(format!("CPU pin configuration rejected: {err}")))?[0];
    PlatTopo::pin_current(&target).map_err(Error::Hio)?;
    if !pin_verify(target.id) {
      return Err(Error::Server(format!(
        "CPU pin verification failed for cpu {}",
        target.id
      )));
    }
  }
  let orig_mask = RealModuleListener::default().mask();
  let effective_mask = ModuleServiceMask {
    dns: orig_mask.dns && roles.dns,
    mail: orig_mask.mail && roles.mail,
  };
  let module = RealModuleListener::with_mask(effective_mask);
  #[cfg(any(feature = "dns", feature = "mail_send"))]
  let module = {
    let preloaded = PreloadedServices::from_cfg(&cfg, effective_mask.dns, effective_mask.mail)?;
    module.with_preloaded(preloaded)
  };
  let kv_mesh = KvNodeMesh::new(1, cfg.node.shard_count.unwrap_or(1));
  #[cfg(feature = "role-kv")]
  if roles.kv
    && let Some(ref data_dir) = cfg.engine.shared.data_dir
  {
    kv_mesh.plan_cache_budget_for_dir(data_dir)?;
  }
  // Keep backend storage, witness, KV, and topology sync alive until PG
  // shutdown completes (`shared_auth.stop` and final usage flush), while
  // forwarding early boot-phase shutdowns immediately.
  let backend_stop = Shutdown::new();
  let early_boot_done = Shutdown::new();
  let early_stop = stop.clone();
  let early_backend_stop = backend_stop.clone();
  let early_done = early_boot_done.clone();
  let early_watch = try_spawn_local_in(
    BACKGROUND_GROUP,
    cold_pin(move || async move {
      if let Either::Left(()) = select(early_stop.wait(), early_done.wait()).await {
        early_backend_stop.trigger();
      }
    }),
  )
  .map_err(|err| Error::Server(format!("failed to spawn boot shutdown watcher: {err}")))?;

  #[cfg(feature = "role-kv")]
  let cache_ctrl = roles.kv.then(|| kv_mesh.cache_ctrl());
  let witness_ctrl_tx = (roles.consensus || roles.kv).then(|| kv_mesh.witness_ctrl_tx());
  let raw_cache = RawDevCache::preload(&cfg.node.nvme_li);
  let (kv_backend, extra_handles) = match cold_pin(|| {
    boot_pg_core_backend(PgCoreBootCtx {
      cfg: &cfg,
      roles,
      node_id,
      core_idx: 0,
      mesh: &kv_mesh,
      raw_cache: &raw_cache,
      stop: &backend_stop,
    })
  })
  .await
  {
    Ok(res) => res,
    Err(err) => {
      early_boot_done.trigger();
      let _ = early_watch.await;
      backend_stop.trigger();
      return Err(err);
    }
  };
  let backend_err = Rc::new(RefCell::new(None::<Error>));
  let backend_watch = if extra_handles.is_empty() {
    None
  } else {
    let bstop = backend_stop.clone();
    let sstop = stop.clone();
    let berr = Rc::clone(&backend_err);
    match try_spawn_local_in(
      BACKGROUND_GROUP,
      cold_pin(move || async move {
        if let Err(err) = await_listener_li(&bstop, extra_handles).await {
          sstop.trigger();
          bstop.trigger();
          record_failure(&berr, err);
        }
      }),
    ) {
      Ok(handle) => Some(handle),
      Err(err) => {
        early_boot_done.trigger();
        let _ = early_watch.await;
        backend_stop.trigger();
        return Err(Error::Server(format!(
          "failed to spawn backend listener watcher: {err}"
        )));
      }
    }
  };
  #[cfg(any(
    feature = "role-obj",
    feature = "role-kv",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-compact",
    feature = "mail_send"
  ))]
  let node_obj = kv_backend.obj();
  #[cfg(feature = "mail_send")]
  let mail_init = module.admin_mail_init_cfg(node_obj.clone());
  #[cfg(feature = "worker_workerd")]
  let commit_wake = kv_backend.commit_wake();
  #[cfg(feature = "role-s3")]
  let node_kv = roles.s3.then(|| kv_backend.clone());
  let pg_cfg = pg_engine_cfg_for_daemon(&cfg)?;
  let lock_wake = Rc::new(MeshLockWake::new().map_err(|err| Error::Server(err.to_string()))?);
  let plane = Rc::new(Plane::new(kv_backend.clone()).map_err(|e| Error::Server(e.to_string()))?);
  let seed = cfg.admin_uds.is_none();
  let build_res = async {
    let engine =
      EngineCtx::from_backend_with_wake_and_plane(kv_backend, plane, &pg_cfg, node_id, lock_wake)?;
    register_module_static_schemas(&engine);
    cold_pin(move || {
      AnyDbBuilder::new(pg_cfg)
        .with_plugin_set(plugin_set)
        // Production (`admin_uds.is_some()`) defers catalog creation until
        // bootstrap completes; `serve_instance_inner` then ensures
        // `DEFAULT_PG_DATABASE` under `TenantId::ROOT` before opening PG.
        .with_seed(seed)
        .build_with_engine::<_, Plane<NodeKvBackend>, BackgroundCdcFeed>(engine, Tso::ZERO)
    })
    .await
    .map_err(Error::from)
  }
  .await;
  early_boot_done.trigger();
  let _ = early_watch.await;
  let instance = match build_res {
    Ok(instance) => instance,
    Err(err) => {
      backend_stop.trigger();
      if let Some(bw) = backend_watch {
        let _ = bw.await;
      }
      return Err(match backend_err.borrow_mut().take() {
        Some(berr) => prefer_primary_error(berr, err),
        None => err,
      });
    }
  };
  let drain_ctx =
    cold_pin(|| resolve_cluster_drain_ctx(&cfg, roles, node_id, &kv_mesh, boot_inc)).await;
  let backup_root = runtime_backup_root_from_env()?;
  let serve_res = cold_pin(move || {
    serve_instance_inner(
      cfg,
      instance,
      stop,
      InstanceHooks {
        opener: move |engine| {
          Ok(BackupRootOpener::new(
            KvOpener::<_, _, BackgroundCdcFeed>::new(engine),
            backup_root.clone(),
          ))
        },
        hook: EmbedClusterHook::new,
        module,
        prod_roles: Some(roles),
        witness_ctrl_tx,
        #[cfg(feature = "role-kv")]
        cache_ctrl,
        #[cfg(any(
          feature = "role-obj",
          feature = "role-kv",
          feature = "role-s3",
          feature = "role-worker",
          feature = "role-compact",
          feature = "mail_send"
        ))]
        node_obj,
        #[cfg(feature = "mail_send")]
        mail_init,
        #[cfg(feature = "role-s3")]
        node_kv,
        #[cfg(feature = "worker_workerd")]
        commit_wake,
      },
    )
  })
  .await;
  cold_pin(|| {
    finish_serve_with_cluster_drain(
      serve_res,
      drain,
      &drain_ctx,
      &backend_stop,
      backend_watch,
      &backend_err,
    )
  })
  .await
}

/// Returns true only for recoverable transient `infra_tick` errors.
///
/// Structural, corrupt, config, and non-queue-full mesh errors remain fatal so
/// the Infra loop shuts down cleanly instead of masking invariant violations.
pub(super) fn is_transient_infra_err(err: &PgEngineError) -> bool {
  err.is_transient_infra()
}

/// Waits for the next `infra_tick` trigger or stop signal.
///
/// Transient errors wait a short fixed backoff before retrying so CDC recovery
/// does not spin on an immediately re-fired wakeup latch.
pub(super) async fn wait_next_infra_tick(
  stop: &Shutdown,
  wake: &Notify,
  heartbeat: Duration,
  transient: bool,
) -> bool {
  if transient {
    return matches!(
      select(stop.wait(), sleep(Duration::from_millis(50))).await,
      Either::Left(())
    );
  }
  let tick_wait = select(wake.notified(), sleep(heartbeat));
  matches!(select(stop.wait(), tick_wait).await, Either::Left(()))
}
