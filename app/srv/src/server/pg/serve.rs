//! Single-process service assembly for the embedded and mock daemon mode.

use core::{cell::RefCell, pin::pin, time::Duration};
use std::rc::Rc;

use anydb::AnyDbInstance;
use anydb_base::EngineKind;
use anydb_net::{CancelHub, CancelRegistry, CoreStat as ServerStat, Shutdown};
use anydb_plugin_spi::PluginSet;
use hio::{
  Either,
  chan::oneshot,
  select, spawn_local,
  sync::Mutex as AsyncMutex,
  time::{sleep, timeout},
};

#[cfg(feature = "mock")]
use super::opener::seed_mock_password;
use super::{
  topology::{CancelPlan, worker_server_cnt},
  worker::{WorkerCtx, auth_of, net_cfg, serve_worker, spawn_lease_renew_task, tls_listener_cfg},
};
use crate::{
  admin::{
    MetricsSnapshot,
    http::{AdminState, serve_with_report_and_usage},
  },
  config::DaemonCfg,
  error::{Error, Result},
  server::lease_core_id,
};

/// Extra wait granted beyond `shutdown_grace_ms` for the inner drain to finish.
const DRAIN_HEADROOM_MS: u64 = 2_000;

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
    let _ = tx.send(serve_inner(cfg, plugin_set, stop).await);
  });
  match rx.await {
    Ok(result) => result,
    Err(_) => Err(Error::Server(String::from(
      "serve task exited unexpectedly",
    ))),
  }
}

/// Heap-boxed body of [`serve_with_plugin_set`].
async fn serve_inner(cfg: DaemonCfg, plugin_set: PluginSet, stop: Shutdown) -> Result<()> {
  let instance = AnyDbInstance::builder(cfg.engine.clone())
    .with_plugin_set(plugin_set)
    .build()
    .await?;
  let engine = instance.engine_handle();
  let usage_rollup = instance.usage_rollup();
  // Only the `mock` feature installs a known default password, and only for
  // local debugging: a production build authenticates against the verifiers
  // already stored in `<prefix>_sys` and never seeds one here.
  #[cfg(feature = "mock")]
  seed_mock_password(&engine).await?;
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
  let (hub, port_li) = CancelHub::new(server_cnt);
  // The same engine serves every listener in this process, so one hub width
  // decodes all wire pids allocated here.
  engine.set_pid_route_core_cnt(server_cnt);
  let mut plan = CancelPlan {
    hub,
    port_li: port_li.into_iter().map(Some).collect(),
    worker_cnt,
    pg_enabled,
    tls_enabled,
    uds_enabled,
  };
  let net = if pg_enabled {
    Some(net_cfg(&cfg, engine.node_id)?)
  } else {
    None
  };
  let tls_cfg = match &net {
    Some(net) => tls_listener_cfg(&cfg, net, engine.node_id)?,
    None => None,
  };
  let snapshot = Rc::new(RefCell::new(MetricsSnapshot {
    node_id: engine.node_id,
    infra_core_cnt: usize::from(instance.core_cnt() > instance.worker_core_cnt()),
    worker_core_cnt: instance.worker_core_cnt(),
    default_tenant_timeout_ms: {
      let ms = cfg.engine.default_tenant_timeout.statement_ms;
      (ms != 0).then_some(ms)
    },
    ..MetricsSnapshot::default()
  }));
  let stat_li: Rc<RefCell<Vec<ServerStat>>> = Rc::new(RefCell::new(Vec::new()));
  let admin_error = Rc::new(RefCell::new(None));
  let admin_stop = stop.clone();
  let admin_err = Rc::clone(&admin_error);
  let admin_engine = Rc::clone(&engine);
  let admin_stat = Rc::clone(&stat_li);
  spawn_local(async move {
    if let Err(err) = serve_with_report_and_usage(
      cfg.admin_listen,
      AdminState::new(
        Rc::clone(&snapshot),
        Some(Rc::clone(&admin_engine.metric)),
        Some(admin_stat),
        None,
        Some(usage_rollup),
      ),
      admin_stop.clone(),
    )
    .await
    {
      {
        let mut slot = admin_err.borrow_mut();
        if slot.is_none() {
          *slot = Some(err);
        }
      }
      admin_stop.trigger();
    }
  });
  let instance = Rc::new(AsyncMutex::new(Some(instance)));
  let tick_inst = Rc::clone(&instance);
  let tick_stop = stop.clone();
  let tick_handle = spawn_local(async move {
    loop {
      if matches!(
        select(sleep(Duration::from_millis(200)), tick_stop.wait()).await,
        Either::Right(())
      ) {
        break;
      }
      anydb_base::update_wall_clock();
      let mut guard = tick_inst.lock().await;
      if let Some(inst) = guard.as_mut()
        && let Err(err) = inst.infra_tick().await
      {
        log::debug!("anydbd: infra_tick failed: {err}");
      }
    }
  });

  let failure = Rc::new(RefCell::new(None));
  // Every worker of this instance shares one engine context, so their
  // listeners must share one cancel registry and one notification pipeline.
  let registry = CancelRegistry::new().map_err(|err| Error::Server(err.to_string()))?;
  let mut handle_li = Vec::with_capacity(worker_cnt);
  for local in 0..worker_cnt {
    let cancel = plan.for_worker(local);
    let worker_core_id = u32::try_from(local).unwrap_or(0);
    let worker_cfg = cfg.clone();
    let worker_engine = Rc::clone(&engine);
    let worker_registry = registry.clone();
    let worker_stop = stop.clone();
    let worker_stat = Rc::clone(&stat_li);
    let worker_failure = Rc::clone(&failure);
    let worker_net = net.clone();
    let worker_tls = tls_cfg.clone();
    handle_li.push(spawn_local(async move {
      let result = match lease_core_id(worker_core_id, EngineKind::Pg)
        .and_then(|lease_core| auth_of(&worker_engine, lease_core))
      {
        Ok(auth) => {
          spawn_lease_renew_task(auth.clone(), &worker_stop);
          serve_worker(WorkerCtx {
            cfg: worker_cfg,
            engine: worker_engine,
            auth,
            worker_core_id,
            net_cfg: worker_net,
            tls_cfg: worker_tls,
            cancel,
            registry: worker_registry,
            // All workers share one engine, so only the first owns the pipeline.
            notify: local == 0,
            stop: worker_stop.clone(),
            stat_li: worker_stat,
            inv: None,
            peer_db: None,
            is_first: local == 0,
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
  let drain = async {
    for handle in handle_li {
      if let Err(err) = handle.await {
        stop.trigger();
        let mut slot = failure.borrow_mut();
        if slot.is_none() {
          *slot = Some(Error::Server(err.to_string()));
        }
      }
    }
  };
  let mut drain = pin!(drain);
  if matches!(select(stop.wait(), &mut drain).await, Either::Left(())) {
    // `Server::shutdown_drain` gets its own grace window; the outer wait adds
    // headroom so `abort_all`, `ABORT_DRAIN` and the active-task cancellation
    // always finish before the daemon gives up on a core.
    let drain_grace = cfg
      .shutdown_grace_ms
      .max(1)
      .saturating_add(DRAIN_HEADROOM_MS);
    if timeout(Duration::from_millis(drain_grace), drain)
      .await
      .is_err()
    {
      log::warn!(
        "anydbd: shutdown grace of {} ms expired with sessions still active",
        cfg.shutdown_grace_ms
      );
    }
  }
  let _ = timeout(Duration::from_millis(500), tick_handle).await;
  engine.stop_all_subscription();
  let taken = instance.lock().await.take();
  if let Some(inst) = taken {
    inst.shutdown().await?;
  }
  if let Some(err) = admin_error.borrow_mut().take() {
    return Err(err);
  }
  match failure.borrow_mut().take() {
    Some(err) => Err(err),
    None => Ok(()),
  }
}
