//! Single-process service assembly for an already built embedded instance.
//!
//! Tests can inject an instance to exercise the same listener and drain lifecycle.

use core::{cell::RefCell, time::Duration};
use std::rc::Rc;

use anydb_base::Tso;
use anydb_catalog::MeshLockWake;
use anydb_net::{CancelHub, CancelRegistry, Shutdown};
use anydb_pg_engine::{
  AnyDbBuilder, AnyDbInstance, EngineCtx, KvOpener,
  cdc_feed::{BackgroundCdcFeed, CdcFeedSpi, CdcOpen},
  cluster::EmbedClusterHook,
};
use anydb_pg_server::SessionOpenSpi;
use anydb_plugin_core::PluginSet;
use anydb_runtime::RuntimeMetric;
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_type::{DeadlineMs, EngineId};
use hio::{
  Either,
  rt::PlatTopo,
  select, spawn_local,
  topo::{Placement, Topology, pin_verify},
  try_spawn_local_in,
};
use hio_chan::oneshot;
use hio_exec::{sleep, timeout};
#[cfg(feature = "worker_workerd")]
use hio_sync::Notify;
use hio_sync::{AbortSource, Mutex as AsyncMutex};

use super::{
  NODE_LEASE_STOP_TIMEOUT,
  sched::{BACKGROUND_GROUP, OLTP_GROUP, install_default_share},
  topology::{
    CancelPlan, PgCoreBootCtx, boot_pg_core_backend, cancel_server_cnt, check_cancel_core_cnt,
    pg_engine_cfg,
  },
  worker::{WorkerCtx, auth_of, net_cfg, serve_worker, tls_listener_cfg},
};
#[cfg(feature = "worker_workerd")]
use crate::admin::http::deploy_channel;
#[cfg(not(feature = "mail_send"))]
use crate::server::admin_uds::spawn_admin_uds_task;
#[cfg(feature = "mail_send")]
use crate::server::admin_uds::{AdminMailInitCfg, spawn_admin_uds_task_with_mail};
#[cfg(any(feature = "role-compact", feature = "role-s3"))]
use crate::server::node;
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
use crate::server::obj_adapter::NodeObjStore;
#[cfg(any(feature = "dns", feature = "mail_send"))]
use crate::service::PreloadedServices;
use crate::{
  admin::http::AdminState,
  config::DaemonCfg,
  error::{Error, Result},
  role::{CompiledRoleMask, NodeRole, RawDevCache, ResolvedRoles, validate_node_roles},
  server::{
    admin_uds::{BootGate, ensure_startup_bootstrap_wait, spawn_bootstrap_poll_watcher},
    bootstrap::{ServerBootstrap, await_listener_li, finish_serve},
    generic::{ModuleListener, ModuleServiceMask, RealModuleListener, cluster_node_id},
    kv_adapter::NodeKvBackend,
    lease::spawn_lease_renew_task,
    node_kv::KvNodeMesh,
    node_witness::WitnessCtrlTx,
    pinned,
    scope::ModuleScope,
  },
};

/// Sole physical heartbeat of an otherwise idle infrastructure core.
///
/// The node lease must be renewed even when no client event arrives, so the
/// infra loop sleeps on this deadline when no committed CDC batch is ready.
/// Catalog readiness wakes it immediately, and the tick drains every batch
/// already queued instead of waiting one heartbeat per batch.
const INFRA_HEARTBEAT: Duration = Duration::from_secs(10);

/// Serves PostgreSQL and the admin endpoint applying `plugin_set` until `stop` hits.
///
/// # Errors
///
/// Returns the first listener or server failure.
pub(crate) async fn serve_with_plugin_set(
  cfg: DaemonCfg,
  plugin_set: PluginSet,
  stop: Shutdown,
) -> Result<()> {
  // The instance builder and drain state form one large future; run it as a
  // heap-allocated task so a default thread stack cannot overflow at boot.
  let (tx, rx) = oneshot::channel();
  spawn_local(async move {
    let _ = tx.send(pinned(|| serve_production(cfg, plugin_set, stop)).await);
  });
  match rx.await {
    Ok(result) => result,
    Err(_) => Err(Error::Server(String::from(
      "serve task exited unexpectedly",
    ))),
  }
}

/// Heap-boxed production body of [`serve_with_plugin_set`].
async fn serve_production(cfg: DaemonCfg, plugin_set: PluginSet, stop: Shutdown) -> Result<()> {
  let _ = cfg.engine.resource_group_policy()?;
  let roles = validate_node_roles(&cfg, CompiledRoleMask::current(), &[EngineId::PG])?;
  let node_id = cluster_node_id(&cfg)?;
  if !cfg.engine.pin_cpu_li.is_empty() {
    let topo = PlatTopo::probe().map_err(Error::Hio)?;
    let cpu_li = topo
      .resolve_core_li(1, &Placement::PinList(cfg.engine.pin_cpu_li.clone()))
      .map_err(|err| Error::Invalid(format!("CPU pin configuration rejected: {err}")))?;
    let target = cpu_li[0];
    PlatTopo::pin_current(&target).map_err(Error::Hio)?;
    if !pin_verify(target.id) {
      return Err(Error::Server(format!(
        "CPU pin verification failed for cpu {}",
        target.id
      )));
    }
  }
  let module = RealModuleListener::default();
  let orig_mask = module.mask();
  let effective_mask = ModuleServiceMask {
    dns: orig_mask.dns && roles.dns,
    mail: orig_mask.mail && roles.mail,
  };
  let module = RealModuleListener::with_mask(effective_mask);
  #[cfg(any(feature = "dns", feature = "mail_send"))]
  let module = {
    let preloaded =
      PreloadedServices::load(&cfg.conf_dir, effective_mask.dns, effective_mask.mail)?;
    module.with_preloaded(preloaded)
  };
  let _ = effective_mask;
  // Keep backend storage, witness, KV, and topology sync alive until PG
  // shutdown completes (`shared_auth.stop` and final usage flush), while
  // forwarding early boot-phase shutdowns immediately.
  let backend_stop = Shutdown::new();
  let early_boot_done = Shutdown::new();
  let early_stop = stop.clone();
  let early_backend_stop = backend_stop.clone();
  let early_done = early_boot_done.clone();
  let early_watch = try_spawn_local_in(BACKGROUND_GROUP, async move {
    if matches!(
      select(early_stop.wait(), early_done.wait()).await,
      Either::Left(())
    ) {
      early_backend_stop.trigger();
    }
  })
  .map_err(|err| Error::Server(format!("failed to spawn boot shutdown watcher: {err}")))?;

  let kv_mesh = KvNodeMesh::new(1, cfg.node.shard_count.unwrap_or(1));
  let witness_ctrl_tx = (roles.consensus || roles.kv).then(|| kv_mesh.witness_ctrl_tx());
  let raw_cache = RawDevCache::preload(&cfg.node.nvme_li);
  let (kv_backend, extra_handles) = match boot_pg_core_backend(PgCoreBootCtx {
    cfg: &cfg,
    roles,
    node_id,
    core_idx: 0,
    mesh: &kv_mesh,
    raw_cache: &raw_cache,
    stop: &backend_stop,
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
    match try_spawn_local_in(BACKGROUND_GROUP, async move {
      if let Err(err) = await_listener_li(&bstop, extra_handles).await {
        sstop.trigger();
        bstop.trigger();
        let mut slot = berr.borrow_mut();
        if slot.is_none() {
          *slot = Some(err);
        }
      }
    }) {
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
  let pg_cfg = pg_engine_cfg(&cfg.engine);
  let lock_wake = Rc::new(MeshLockWake::new().map_err(|err| Error::Server(err.to_string()))?);
  let build_res = async {
    let engine = EngineCtx::from_backend_with_wake(kv_backend, &pg_cfg, node_id, lock_wake)?;
    pinned(|| {
      AnyDbBuilder::new(pg_cfg)
        .with_plugin_set(plugin_set)
        .with_seed(cfg.admin_uds.is_none())
        .build_with_engine::<NodeKvBackend, BackgroundCdcFeed>(engine, Tso::ZERO)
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
      if let Some(berr) = backend_err.borrow_mut().take() {
        return Err(berr);
      }
      return Err(err);
    }
  };
  let serve_res = pinned(|| {
    serve_instance_inner(
      cfg,
      instance,
      stop,
      InstanceHooks {
        opener: |engine| Ok(KvOpener::<_>::new(engine)),
        hook: EmbedClusterHook::new,
        module,
        prod_roles: Some(roles),
        witness_ctrl_tx,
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
  backend_stop.trigger();
  if let Some(bw) = backend_watch {
    let _ = bw.await;
  }
  if let Some(berr) = backend_err.borrow_mut().take() {
    return serve_res.and(Err(berr));
  }
  serve_res
}

struct InstanceHooks<O, H, M> {
  opener: O,
  hook: H,
  module: M,
  prod_roles: Option<ResolvedRoles>,
  witness_ctrl_tx: Option<WitnessCtrlTx>,
  #[cfg(any(
    feature = "role-obj",
    feature = "role-kv",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-compact",
    feature = "mail_send"
  ))]
  node_obj: Option<NodeObjStore>,
  #[cfg(feature = "mail_send")]
  mail_init: AdminMailInitCfg<NodeObjStore>,
  #[cfg(feature = "role-s3")]
  node_kv: Option<NodeKvBackend>,
  #[cfg(feature = "worker_workerd")]
  commit_wake: Option<Rc<Notify>>,
}

/// Serves one built instance until `stop` hits.
///
/// The opener and hook factories let a caller inject its storage plane without
/// naming it in this crate, while the module listener supplies the remaining
/// enabled protocol engines of each worker core.
///
/// # Errors
///
/// Returns the first listener, server, bind or shutdown failure.
pub async fn serve_instance<B, S, Op, O, H, M>(
  cfg: DaemonCfg,
  instance: AnyDbInstance<B, S>,
  stop: Shutdown,
  opener: O,
  hook: H,
  module: M,
) -> Result<()>
where
  B: KvStore + CdcSource + Clone + 'static,
  S: CdcFeedSpi + CdcOpen<B> + 'static,
  Op: SessionOpenSpi + 'static,
  O: Fn(Rc<EngineCtx<B>>) -> Result<Op> + Clone + 'static,
  H: Fn(Rc<EngineCtx<B>>) -> EmbedClusterHook<B, S> + Clone + 'static,
  M: ModuleListener + Clone + 'static,
{
  serve_instance_inner(
    cfg,
    instance,
    stop,
    InstanceHooks {
      opener,
      hook,
      module,
      prod_roles: None,
      witness_ctrl_tx: None,
      #[cfg(any(
        feature = "role-obj",
        feature = "role-kv",
        feature = "role-s3",
        feature = "role-worker",
        feature = "role-compact",
        feature = "mail_send"
      ))]
      node_obj: None,
      #[cfg(feature = "mail_send")]
      mail_init: AdminMailInitCfg::default(),
      #[cfg(feature = "role-s3")]
      node_kv: None,
      #[cfg(feature = "worker_workerd")]
      commit_wake: None,
    },
  )
  .await
}

async fn serve_instance_inner<B, S, Op, O, H, M>(
  cfg: DaemonCfg,
  instance: AnyDbInstance<B, S>,
  stop: Shutdown,
  hooks: InstanceHooks<O, H, M>,
) -> Result<()>
where
  B: KvStore + CdcSource + Clone + 'static,
  S: CdcFeedSpi + CdcOpen<B> + 'static,
  Op: SessionOpenSpi + 'static,
  O: Fn(Rc<EngineCtx<B>>) -> Result<Op> + Clone + 'static,
  H: Fn(Rc<EngineCtx<B>>) -> EmbedClusterHook<B, S> + Clone + 'static,
  M: ModuleListener + Clone + 'static,
{
  let InstanceHooks {
    opener,
    hook,
    module,
    prod_roles,
    witness_ctrl_tx,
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
  } = hooks;
  let engine = instance.engine_handle();
  let _ = install_default_share();
  let infra_wake = instance.infra_wake();
  let scope = Rc::new(ModuleScope::new());
  let worker_cnt = instance.worker_core_cnt().max(1);
  let pg_enabled = cfg.engine_cfg(EngineId::PG).is_some_and(|cfg| cfg.enabled);
  let tls_enabled = pg_enabled
    && cfg
      .engine_cfg(EngineId::PG)
      .and_then(|cfg| cfg.tls_listen)
      .is_some();
  let uds_enabled = pg_enabled && cfg.uds_path().is_some();
  let server_cnt = cancel_server_cnt(worker_cnt, pg_enabled, tls_enabled, uds_enabled);
  check_cancel_core_cnt(server_cnt)?;
  let (hub, port_li) =
    CancelHub::new(server_cnt.max(1)).map_err(|err| Error::Server(err.to_string()))?;
  let mut plan = CancelPlan {
    hub,
    port_li: port_li.into_iter().map(Some).collect(),
    worker_cnt,
    pg_enabled,
    tls_enabled,
    uds_enabled,
  };
  let net = if pg_enabled {
    Some(net_cfg(&cfg, engine.node_id_wire())?)
  } else {
    None
  };
  let tls_cfg = match &net {
    Some(net) => tls_listener_cfg(&cfg, net, engine.node_id_wire())?,
    None => None,
  };
  let boot_ready = ensure_startup_bootstrap_wait(
    engine.tenant_plane(),
    cfg.node.consensus_peer_li.len() > 1,
    &stop,
  )
  .await?;
  let boot_gate = BootGate::new(boot_ready);
  spawn_bootstrap_poll_watcher(engine.tenant_plane(), &boot_gate, &stop)?;
  let boot = ServerBootstrap::new(&cfg, stop.clone(), Rc::new(RuntimeMetric::new()))
    .with_worker_cnt(worker_cnt);
  let admin_state = AdminState::new(
    boot.snapshot(
      engine.node_id_wire(),
      usize::from(instance.core_cnt() > instance.worker_core_cnt()),
    ),
    Some(Rc::clone(boot.metric())),
    Some(Rc::clone(boot.stat_li())),
    None,
  )
  .with_boot_ready(boot_gate.ready_flag());
  let admin_state = if let Some(wtx) = witness_ctrl_tx {
    admin_state.with_witness(wtx)
  } else {
    admin_state
  };
  #[cfg(feature = "worker_workerd")]
  let has_node_obj = node_obj.is_some();
  #[cfg(not(feature = "worker_workerd"))]
  let has_node_obj = false;
  let worker_roles = prod_roles.unwrap_or_else(|| {
    let explicit = !cfg.node.enabled_role_li.is_empty();
    let compiled = CompiledRoleMask::current();
    ResolvedRoles {
      sql: true,
      worker: compiled.worker
        && ((explicit && cfg.node.enabled_role_li.contains(&NodeRole::Worker))
          || (!explicit && cfg!(feature = "worker_workerd") && has_node_obj)),
      cron: cfg!(feature = "role-cron")
        && explicit
        && cfg.node.enabled_role_li.contains(&NodeRole::Cron),
      ..ResolvedRoles::default()
    }
  });
  #[cfg(feature = "worker_workerd")]
  let (admin_state, worker_deploy_rx) = if worker_roles.worker {
    let (tx, rx) = deploy_channel();
    (admin_state.with_deploy(tx), Some(rx))
  } else {
    (admin_state, None)
  };
  #[cfg(not(feature = "worker_workerd"))]
  let worker_deploy_rx = None;
  boot.spawn_admin(cfg.admin_listen, admin_state);
  if let Some(admin_uds_path) = cfg.admin_uds.clone() {
    #[cfg(feature = "mail_send")]
    spawn_admin_uds_task_with_mail(
      Rc::clone(engine.tenant_plane()),
      admin_uds_path,
      cfg.node_key.clone(),
      boot_gate.clone(),
      boot.stop(),
      mail_init,
    )
    .await?;
    #[cfg(not(feature = "mail_send"))]
    spawn_admin_uds_task(
      Rc::clone(engine.tenant_plane()),
      admin_uds_path,
      cfg.node_key.clone(),
      boot_gate.clone(),
      boot.stop(),
    )
    .await?;
  }
  let mut worker_deploy_rx = worker_deploy_rx;
  let instance = Rc::new(AsyncMutex::new(Some(instance)));
  let tick_inst = Rc::clone(&instance);
  let tick_stop = boot.stop().clone();
  let tick_handle = try_spawn_local_in(BACKGROUND_GROUP, async move {
    anydb_base::update_wall_clock();
    let mut first = true;
    loop {
      if !first {
        // A quiet cluster keeps one wake per lease heartbeat, while a committed
        // catalog batch wakes the loop as soon as its ready ring is filled.
        match select(
          tick_stop.wait(),
          select(infra_wake.notified(), sleep(INFRA_HEARTBEAT)),
        )
        .await
        {
          Either::Left(()) => break,
          Either::Right(_) => {}
        }
      }
      first = false;
      let mut guard = tick_inst.lock().await;
      match guard.as_mut() {
        Some(inst) => {
          if let Err(err) = pinned(|| inst.infra_tick()).await {
            log::debug!("anydbd: infra_tick failed: {err}");
          }
          anydb_base::update_wall_clock();
        }
        None => break,
      }
    }
  })
  .map_err(|err| Error::Server(format!("failed to spawn infra_tick task: {err}")))?;

  let shared_auth = auth_of(&engine);
  spawn_lease_renew_task(Rc::new(shared_auth.clone()), "pg", boot.stop());

  let failure = boot.failure_handle();
  let stat_li = Rc::clone(boot.stat_li());
  // Every worker of this instance shares one engine context, so their
  // listeners must share one cancel registry and one notification pipeline.
  let registry = CancelRegistry::new().map_err(|err| Error::Server(err.to_string()))?;
  let mut handle_li = Vec::with_capacity(boot.worker_cnt() + 1);
  if let Some(roles) = prod_roles {
    #[cfg(any(feature = "role-compact", feature = "role-s3"))]
    {
      let bg_cfg = cfg.clone();
      let bg_obj = node_obj.clone();
      #[cfg(feature = "role-s3")]
      let bg_kv = node_kv.clone();
      let bg_gate = boot_gate.clone();
      let bg_stop = boot.stop().clone();
      let bg_failure = Rc::clone(&failure);
      let bg_watch = try_spawn_local_in(BACKGROUND_GROUP, async move {
        if !bg_gate.wait_ready(&bg_stop).await {
          return;
        }
        let mut bg_handles = Vec::new();
        #[cfg(feature = "role-compact")]
        match node::spawn_compact_worker(&bg_cfg, roles, 0, bg_obj.clone(), &bg_stop) {
          Ok(Some(ch)) => bg_handles.push(ch),
          Ok(None) => {}
          Err(err) => {
            bg_stop.trigger();
            let mut slot = bg_failure.borrow_mut();
            if slot.is_none() {
              *slot = Some(err);
            }
            return;
          }
        }
        #[cfg(feature = "role-s3")]
        match node::spawn_s3_gateway(&bg_cfg, roles, 0, bg_kv.as_ref(), bg_obj, &bg_stop) {
          Ok(s3_li) => bg_handles.extend(s3_li),
          Err(err) => {
            bg_stop.trigger();
            let mut slot = bg_failure.borrow_mut();
            if slot.is_none() {
              *slot = Some(err);
            }
            return;
          }
        }
        if !bg_handles.is_empty()
          && let Err(err) = await_listener_li(&bg_stop, bg_handles).await
        {
          bg_stop.trigger();
          let mut slot = bg_failure.borrow_mut();
          if slot.is_none() {
            *slot = Some(err);
          }
        }
      })
      .map_err(|err| Error::Server(format!("failed to spawn gated background services: {err}")))?;
      handle_li.push(bg_watch);
    }
    #[cfg(not(any(feature = "role-compact", feature = "role-s3")))]
    let _ = roles;
  }
  for local in 0..boot.worker_cnt() {
    let cancel = plan.for_worker(local);
    let worker_core_id = u32::try_from(local).unwrap_or(0);
    let worker_cfg = cfg.clone();
    let worker_engine = Rc::clone(&engine);
    let worker_auth = shared_auth.clone();
    let worker_registry = registry.clone();
    let worker_stop = boot.stop().clone();
    let worker_stat = Rc::clone(&stat_li);
    let worker_failure = Rc::clone(&failure);
    let worker_scope = Rc::clone(&scope);
    let worker_net = net.clone();
    let worker_tls = tls_cfg.clone();
    let worker_opener = opener.clone();
    let worker_hook = hook.clone();
    let worker_module = module.clone();
    let worker_gate = boot_gate.clone();
    #[cfg(any(
      feature = "role-obj",
      feature = "role-kv",
      feature = "role-s3",
      feature = "role-worker",
      feature = "role-compact",
      feature = "mail_send"
    ))]
    let worker_obj = node_obj.clone();
    #[cfg(feature = "worker_workerd")]
    let worker_commit_wake = commit_wake.clone();
    let worker_deploy_rx = if local == 0 {
      worker_deploy_rx.take()
    } else {
      None
    };
    let worker_handle = try_spawn_local_in(OLTP_GROUP, async move {
      let result = pinned(|| {
        serve_worker(WorkerCtx {
          cfg: worker_cfg,
          engine: worker_engine,
          auth: worker_auth,
          worker_core_id,
          net_cfg: worker_net,
          tls_cfg: worker_tls,
          cancel,
          registry: worker_registry,
          scope: worker_scope,
          // All workers share one engine, so only the first owns the pipeline.
          notify: local == 0,
          stop: worker_stop.clone(),
          stat_li: worker_stat,
          inv: None,
          peer_db: None,
          is_first: local == 0,
          stop_auth_on_exit: false,
          opener: worker_opener,
          hook: worker_hook,
          module: worker_module,
          deploy_rx: worker_deploy_rx,
          #[cfg(any(
            feature = "role-obj",
            feature = "role-kv",
            feature = "role-s3",
            feature = "role-worker",
            feature = "role-compact",
            feature = "mail_send"
          ))]
          obj: worker_obj,
          #[cfg(feature = "worker_workerd")]
          commit_wake: worker_commit_wake,
          roles: worker_roles,
          boot_gate: worker_gate,
        })
      })
      .await;
      if let Err(err) = result {
        worker_stop.trigger();
        let mut slot = worker_failure.borrow_mut();
        if slot.is_none() {
          *slot = Some(err);
        }
      }
    })
    .map_err(|err| Error::Server(format!("failed to spawn worker task {local}: {err}")))?;
    handle_li.push(worker_handle);
  }

  // Give in-flight sessions up to the configured grace period before the
  // daemon gives up on a core. `Server::run` closes every idle connection and
  // signals active ones as soon as `stop` latches.
  boot.drain_under_grace(handle_li).await;
  let _ = timeout(Duration::from_millis(500), tick_handle).await;
  // Release every held connection quota slice immediately before releasing the
  // compute node lease so a restarted node reuses capacity without waiting for TTL.
  let stop_deadline = hio_exec::try_now_ms().ok().map(|ms| {
    DeadlineMs::new(
      ms.saturating_add(u64::try_from(NODE_LEASE_STOP_TIMEOUT.as_millis()).unwrap_or(5_000)),
    )
  });
  let stop_abort = AbortSource::new();
  if let Err(err) = shared_auth.stop(stop_deadline, &stop_abort.token()).await {
    log::debug!("anydbd: shared tenant plane shutdown flush failed: {err}");
  }
  engine.stop_all_subscription();
  let taken = instance.lock().await.take();
  if let Some(inst) = taken {
    pinned(|| inst.shutdown()).await?;
  }
  finish_serve(&boot)
}
