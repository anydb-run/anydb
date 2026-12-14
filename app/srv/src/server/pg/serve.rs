//! Single-process service assembly for an already built embedded instance.
//!
//! The production daemon builds its instance from the configured PD/TiKV
//! cluster, while the standalone development binary injects a deterministic
//! storage plane. Both share one launcher so the admin endpoint, the per-core
//! stat publication, the infra tick, the signal bridge and the drain follow the
//! same lifecycle.

use core::time::Duration;
use std::rc::Rc;

use anydb::{AnyDbInstance, CdcFeedSpi, CdcOpen, EngineCtx, cluster::EmbedClusterHook};
use anydb_base::EngineKind;
use anydb_kv::{GcPd, KvClient};
use anydb_net::{CancelHub, CancelRegistry, Shutdown};
use anydb_plugin_spi::PluginSet;
use hio::{
  Either,
  chan::oneshot,
  select, spawn_local,
  sync::Mutex as AsyncMutex,
  time::{sleep, timeout},
};

use super::{
  opener::TikvOpener,
  topology::{CancelPlan, check_cancel_core_cnt, worker_server_cnt},
  worker::{WorkerCtx, auth_of, net_cfg, serve_worker, tls_listener_cfg},
};
#[cfg(feature = "valkey")]
use crate::server::usage::open_module_usage_sink;
use crate::{
  admin::http::AdminState,
  config::DaemonCfg,
  error::{Error, Result},
  server::{
    bootstrap::{ServerBootstrap, finish_serve},
    generic::{ModuleListener, RealModuleListener},
    lease::spawn_lease_renew_task,
    lease_core_id,
    scope::ModuleScope,
  },
};

/// Sole physical heartbeat of an otherwise idle infrastructure core.
///
/// The node lease must be renewed even when no client event arrives, so the
/// infra loop sleeps on exactly this one deadline. No wake hook and no other
/// timer run on the infrastructure core: a hook would re-feed the loop after
/// every park of the tick itself (the removed 100 Hz storm), and every real
/// state change the engine publishes is observed inside the tick.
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
    let _ = tx.send(serve_production(cfg, plugin_set, stop).await);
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
  let instance = AnyDbInstance::builder(cfg.engine.clone())
    .with_plugin_set(plugin_set)
    .build()
    .await?;
  serve_instance(
    cfg,
    instance,
    stop,
    |engine| TikvOpener::new(engine).map_err(Error::Engine),
    EmbedClusterHook::new,
    RealModuleListener,
  )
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
pub async fn serve_instance<B, S, G, O, H, M>(
  cfg: DaemonCfg,
  instance: AnyDbInstance<B, S, G>,
  stop: Shutdown,
  opener: O,
  hook: H,
  module: M,
) -> Result<()>
where
  B: KvClient + 'static,
  S: CdcFeedSpi + CdcOpen<B> + 'static,
  G: GcPd + 'static,
  O: Fn(Rc<EngineCtx<B>>) -> Result<TikvOpener<B, S, G>> + Clone + 'static,
  H: Fn(Rc<EngineCtx<B>>) -> EmbedClusterHook<B, S> + Clone + 'static,
  M: ModuleListener + Clone + 'static,
{
  let engine = instance.engine_handle();
  let usage_rollup = instance.usage_rollup();
  // Module-engine sessions of this event loop report into the same rollup the
  // admin endpoint serves, so Valkey billing stays observable next to SQL.
  #[cfg(feature = "valkey")]
  let module_usage_sender = open_module_usage_sink(&cfg, Rc::clone(&usage_rollup), &stop);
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
  boot.spawn_admin(
    cfg.admin_listen,
    AdminState::new(
      boot.snapshot(
        engine.node_id_wire(),
        usize::from(instance.core_cnt() > instance.worker_core_cnt()),
      ),
      Some(Rc::clone(&engine.metric)),
      Some(Rc::clone(boot.stat_li())),
      None,
      Some(usage_rollup),
    ),
  );
  let instance = Rc::new(AsyncMutex::new(Some(instance)));
  let tick_inst = Rc::clone(&instance);
  let tick_stop = boot.stop().clone();
  let tick_handle = spawn_local(async move {
    anydb_base::update_wall_clock();
    let mut first = true;
    loop {
      if !first {
        // The infra core only wakes for its single lease heartbeat; every
        // other input is observed inside `infra_tick` itself. Parking here
        // with no hook registered keeps a quiet cluster at one wake per
        // heartbeat instead of re-feeding the loop after every park.
        match select(tick_stop.wait(), sleep(INFRA_HEARTBEAT)).await {
          Either::Left(()) => break,
          Either::Right(()) => {}
        }
      }
      first = false;
      let mut guard = tick_inst.lock().await;
      match guard.as_mut() {
        Some(inst) => {
          if let Err(err) = inst.infra_tick().await {
            log::debug!("anydbd: infra_tick failed: {err}");
          }
          anydb_base::update_wall_clock();
        }
        None => break,
      }
    }
  });

  let failure = boot.failure_handle();
  let stat_li = Rc::clone(boot.stat_li());
  // The workers of this event loop share one module scope, so the TLS
  // certificate and the module runtimes are resolved once and released when
  // the serve call returns.
  let scope = Rc::new(ModuleScope::new());
  #[cfg(feature = "valkey")]
  scope.set_module_usage(module_usage_sender);
  // Every worker of this instance shares one engine context, so their
  // listeners must share one cancel registry and one notification pipeline.
  let registry = CancelRegistry::new().map_err(|err| Error::Server(err.to_string()))?;
  let mut handle_li = Vec::with_capacity(boot.worker_cnt());
  for local in 0..boot.worker_cnt() {
    let cancel = plan.for_worker(local);
    let worker_core_id = u32::try_from(local).unwrap_or(0);
    let worker_cfg = cfg.clone();
    let worker_engine = Rc::clone(&engine);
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
    handle_li.push(spawn_local(async move {
      let result = match lease_core_id(worker_core_id, EngineKind::Pg)
        .and_then(|lease_core| auth_of(&worker_engine, lease_core))
      {
        Ok(auth) => {
          spawn_lease_renew_task(Rc::new(auth.clone()), "pg", &worker_stop);
          serve_worker(WorkerCtx {
            cfg: worker_cfg,
            engine: worker_engine,
            auth,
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
            // Every worker of this assembly shares one event loop, so no
            // sibling core exists for a Valkey wake to fan out to.
            #[cfg(feature = "valkey")]
            wake_mesh: None,
            opener: worker_opener,
            hook: worker_hook,
            module: worker_module,
          })
          .await
        }
        Err(err) => Err(err),
      };
      if let Err(err) = result {
        worker_stop.trigger();
        let mut slot = worker_failure.borrow_mut();
        if slot.is_none() {
          *slot = Some(err);
        }
      }
    }));
  }

  // Give in-flight sessions up to the configured grace period before the
  // daemon gives up on a core. `Server::run` closes every idle connection and
  // signals active ones as soon as `stop` latches.
  boot.drain_under_grace(handle_li).await;
  let _ = timeout(Duration::from_millis(500), tick_handle).await;
  engine.stop_all_subscription();
  let taken = instance.lock().await.take();
  if let Some(inst) = taken {
    inst.shutdown().await?;
  }
  finish_serve(&boot)
}
