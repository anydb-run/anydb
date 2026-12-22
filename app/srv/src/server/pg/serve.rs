//! Single-process service assembly for an already built embedded instance.
//!
//! Tests can inject an instance to exercise the same listener and drain lifecycle.

use core::time::Duration;
use std::{rc::Rc, time::Instant};

use anydb_base::{EngineKind, TimeoutBudget};
use anydb_net::{CancelHub, CancelRegistry, Shutdown};
use anydb_org::worker_node_id;
use anydb_pg_engine::{AnyDbInstance, EngineCtx, KvOpener, cluster::EmbedClusterHook};
use anydb_pg_server::SessionOpenSpi;
use anydb_plugin_spi::PluginSet;
use anydb_runtime::{CdcFeedSpi, CdcOpen, runtime::validate_resource_groups};
use anydb_spi_kv::KvStore;
use hio::{Either, select, spawn_local, try_spawn_local_in};
use hio_chan::oneshot;
use hio_exec::{sleep, timeout};
use hio_sync::{AbortSource, Mutex as AsyncMutex};

use super::{
  node_lease::NODE_LEASE_STOP_TIMEOUT,
  sched::{BACKGROUND_GROUP, OLTP_GROUP, install_default_share},
  topology::{CancelPlan, check_cancel_core_cnt, worker_server_cnt},
  worker::{WorkerCtx, auth_of, net_cfg, serve_worker, tls_listener_cfg},
};
#[cfg(feature = "worker_workerd")]
use crate::admin::http::deploy_channel;
use crate::{
  admin::http::AdminState,
  config::DaemonCfg,
  error::{Error, Result},
  server::{
    bootstrap::{ServerBootstrap, finish_serve},
    generic::{ModuleListener, RealModuleListener},
    lease::spawn_lease_renew_task,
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
  let _ = validate_resource_groups(&cfg.engine)?;
  let instance = pinned(|| {
    AnyDbInstance::builder(cfg.engine.clone())
      .with_plugin_set(plugin_set)
      .build()
  })
  .await?;
  pinned(|| {
    serve_instance(
      cfg,
      instance,
      stop,
      |engine| KvOpener::<_>::new(engine).map_err(Error::Engine),
      EmbedClusterHook::new,
      RealModuleListener,
    )
  })
  .await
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
  B: KvStore + Clone + 'static,
  S: CdcFeedSpi + CdcOpen<B> + 'static,
  Op: SessionOpenSpi + 'static,
  O: Fn(Rc<EngineCtx<B>>) -> Result<Op> + Clone + 'static,
  H: Fn(Rc<EngineCtx<B>>) -> EmbedClusterHook<B, S> + Clone + 'static,
  M: ModuleListener + Clone + 'static,
{
  let engine = instance.engine_handle();
  let _ = install_default_share();
  let infra_wake = instance.infra_wake();
  let scope = Rc::new(ModuleScope::new());
  let worker_cnt = instance.worker_core_cnt().max(1);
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
  check_cancel_core_cnt(server_cnt)?;
  let (hub, port_li) = CancelHub::new(server_cnt).map_err(|err| Error::Server(err.to_string()))?;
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
  let boot = ServerBootstrap::new(&cfg, stop.clone(), Rc::clone(&engine.metric));
  let admin_state = AdminState::new(
    boot.snapshot(
      engine.node_id_wire(),
      usize::from(instance.core_cnt() > instance.worker_core_cnt()),
    ),
    Some(Rc::clone(&engine.metric)),
    Some(Rc::clone(boot.stat_li())),
    None,
  );
  #[cfg(feature = "worker_workerd")]
  let (admin_state, worker_deploy_rx) = {
    let (tx, rx) = deploy_channel();
    (admin_state.with_deploy(tx), Some(rx))
  };
  #[cfg(not(feature = "worker_workerd"))]
  let worker_deploy_rx = None;
  boot.spawn_admin(cfg.admin_listen, admin_state);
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

  // All listeners in single-event-loop mode share one node-level org plane
  // keyed by the packed worker id of core 0 so only one slice row is
  // registered per scope and the host node lease probe resolves it.
  let shared_auth = auth_of(&engine, 0)?;
  if let Some(node_id) = worker_node_id(engine.node_id_wire(), 0) {
    shared_auth.plane().set_lease_node_id(node_id);
  }
  spawn_lease_renew_task(Rc::new(shared_auth.clone()), "pg", boot.stop());

  let failure = boot.failure_handle();
  let stat_li = Rc::clone(boot.stat_li());
  // Every worker of this instance shares one engine context, so their
  // listeners must share one cancel registry and one notification pipeline.
  let registry = CancelRegistry::new().map_err(|err| Error::Server(err.to_string()))?;
  let mut handle_li = Vec::with_capacity(boot.worker_cnt());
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
  let stop_budget = TimeoutBudget::new(Some(Instant::now() + NODE_LEASE_STOP_TIMEOUT), None, None);
  let stop_abort = AbortSource::new();
  if let Err(err) = shared_auth.stop(stop_budget, &stop_abort.token()).await {
    log::debug!("anydbd: shared org plane shutdown flush failed: {err}");
  }
  engine.stop_all_subscription();
  let taken = instance.lock().await.take();
  if let Some(inst) = taken {
    pinned(|| inst.shutdown()).await?;
  }
  finish_serve(&boot)
}
