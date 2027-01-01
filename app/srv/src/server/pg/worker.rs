//! One SQL worker core: PostgreSQL listeners, cancel plan and Unix socket.

use core::{cell::RefCell, time::Duration};
use std::{
  path::{Path, PathBuf},
  rc::Rc,
};

use anydb_net::{CancelRegistry, PID_NODE_MASK, Shutdown, TlsAcceptorSlot};
use anydb_pg_engine::{
  EngineCtx, PgOrgAuth,
  cdc_feed::{CdcFeedSpi, CdcOpen},
  cluster::{EmbedClusterHook, LocalAbortHook, PeerDbHook, PeerDbReq},
  instance::{DEFAULT_ORG, InvalidationRx},
};
use anydb_pg_net::NetCfg;
use anydb_pg_server::{CancelCfg, IdlePoolGroup, Listener, Server, ServerCfg, SessionOpenSpi};
use anydb_runtime_meta::ResolvedTlsCfg;
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_spi_type::EngineId;
use anydb_tenant::TenantPlane;
use hio::current_net_core;
use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
use hio_conn::{CoreStat as ServerStat, TlsMode, TlsSource};
use hio_exec::{JoinHandle, cold_pin, timeout, try_spawn_local_in};
#[cfg(feature = "worker_workerd")]
use hio_sync::Notify;
use sd_reload::DrainGate;

#[cfg(feature = "worker_workerd")]
use super::sched::BACKGROUND_GROUP;
use super::{
  org_destroy_resume::spawn_gc_recovery_task,
  sched::{OLTP_GROUP, install_default_share},
  topology::WorkerCancel,
  worker_bg::{PeerAuthInvalReq, finish_worker_exit, spawn_invalidation_loop, spawn_peer_db_loop},
};
#[cfg(feature = "worker_workerd")]
use crate::role::{worker_limits, worker_refresh_ms};
#[cfg(feature = "role-cron")]
use crate::server::cron_router::spawn_cron_loop_with_pg;
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
use crate::server::obj_adapter::NodeObjStore;
use crate::{
  admin::http::DeployRx,
  config::DaemonCfg,
  error::{Error, Result},
  net_tune::tune_tcp,
  role::ResolvedRoles,
  server::{
    admin_uds::BootGate,
    bootstrap::await_listener_li,
    generic::{ModuleCoreCtx, ModuleListener},
    scope::ModuleScope,
  },
};
#[cfg(feature = "worker_workerd")]
use crate::{
  service::worker_http::spawn_worker_http,
  worker_runtime::{WorkerKv, WorkerdRuntime, fetch_channel, load_worker_secret_keyring},
};

#[path = "valkey_listen.rs"]
mod valkey_listen;

/// Direct TLS ALPN identifier mandated by PostgreSQL 17 and later.
const POSTGRES_ALPN: &[u8] = b"postgresql";

/// Multi-core sibling channel wiring for cross-core `DROP DATABASE` termination.
pub(super) struct PeerDbBus {
  pub(super) peer_tx_li: Vec<MAsyncTx<mpmc::Ring<PeerDbReq>>>,
  pub(super) my_rx: MAsyncRx<mpmc::Ring<PeerDbReq>>,
}

/// Everything one SQL worker core needs to bind and serve.
pub(super) struct WorkerCtx<B, M, O, H>
where
  B: KvStore + CdcSource + Clone + 'static,
  M: ModuleListener,
{
  /// Daemon configuration.
  pub(super) cfg: DaemonCfg,
  /// Engine of this worker core.
  pub(super) engine: Rc<EngineCtx<B, TenantPlane<B>>>,
  /// Login resolver of this worker core.
  pub(super) auth: PgOrgAuth<B, TenantPlane<B>>,
  /// Zero-based worker core index shared by every engine of this core.
  pub(super) worker_core_id: u32,
  /// Plaintext listener configuration.
  pub(super) net_cfg: Option<NetCfg>,
  /// Dedicated TLS listener configuration and session policy.
  pub(super) tls_cfg: Option<(NetCfg, ServerCfg)>,
  /// Cancel inboxes of this worker core.
  pub(super) cancel: WorkerCancel,
  /// Cancel registry shared by every listener bound to `engine`.
  pub(super) registry: CancelRegistry,
  /// Module scope of the non-PostgreSQL listeners of this worker core.
  pub(super) scope: Rc<ModuleScope>,
  /// Whether this worker owns the notification pipeline of `engine`.
  pub(super) notify: bool,
  /// Shutdown latch of this worker core.
  pub(super) stop: Shutdown,
  /// Per-core connection counters shared with the admin endpoint.
  pub(super) stat_li: Rc<RefCell<Vec<ServerStat>>>,
  /// Cross-core invalidation feed of this worker.
  pub(super) inv: Option<InvalidationRx>,
  /// Cross-core synchronous auth-cache invalidation receiver of this worker.
  pub(super) auth_inval_rx: Option<MAsyncRx<mpmc::Ring<PeerAuthInvalReq>>>,
  /// Multi-core sibling worker channel bus for cross-core `DROP DATABASE`.
  pub(super) peer_db: Option<PeerDbBus>,
  /// First worker core owns the local socket and the admin endpoint.
  pub(super) is_first: bool,
  /// Whether `serve_worker` owns calling `auth.stop` on exit.
  ///
  /// Multi-core workers own distinct planes and set this to `true`;
  /// single-event-loop workers sharing one node-level plane let `serve_instance`
  /// stop the shared plane once every worker has drained.
  pub(super) stop_auth_on_exit: bool,
  /// Session opener factory of this engine.
  pub(super) opener: O,
  /// Cluster hook factory binding the CDC source of this engine.
  pub(super) hook: H,
  /// Listener assembly of the remaining enabled engine modules.
  pub(super) module: M,
  /// Deploy request receiver routed to the first worker core.
  pub(super) deploy_rx: Option<DeployRx>,
  /// Optional object backend injected into mail & worker bindings (`IF49`).
  #[cfg(any(
    feature = "role-obj",
    feature = "role-kv",
    feature = "role-s3",
    feature = "role-worker",
    feature = "role-compact",
    feature = "mail_send"
  ))]
  pub(super) obj: Option<NodeObjStore>,
  /// Optional post-commit wakeup notifier for trigger dispatch (`P03`).
  #[cfg(feature = "worker_workerd")]
  pub(super) commit_wake: Option<Rc<Notify>>,
  /// Resolved node roles gating worker & cron execution independently (`IF15`).
  pub(super) roles: ResolvedRoles,
  /// Startup bootstrap gate blocking public listeners until initialized.
  pub(super) boot_gate: BootGate,
}

/// Serves one SQL worker core's listeners.
pub(super) async fn serve_worker<B, S, Op, M, O, H>(ctx: WorkerCtx<B, M, O, H>) -> Result<()>
where
  B: KvStore + CdcSource + Clone + 'static,
  S: CdcFeedSpi + CdcOpen<B> + 'static,
  Op: SessionOpenSpi + 'static,
  M: ModuleListener,
  O: Fn(Rc<EngineCtx<B, TenantPlane<B>>>) -> Result<Op>,
  H: Fn(Rc<EngineCtx<B, TenantPlane<B>>>) -> EmbedClusterHook<B, TenantPlane<B>, S>,
{
  cold_pin(move || serve_worker_with_gate(ctx, None)).await
}

/// Serves one SQL worker core's listeners with an optional reload drain gate.
#[inline(never)]
pub(super) async fn serve_worker_with_gate<B, S, Op, M, O, H>(
  ctx: WorkerCtx<B, M, O, H>,
  drain_gate: Option<DrainGate>,
) -> Result<()>
where
  B: KvStore + CdcSource + Clone + 'static,
  S: CdcFeedSpi + CdcOpen<B> + 'static,
  Op: SessionOpenSpi + 'static,
  M: ModuleListener,
  O: Fn(Rc<EngineCtx<B, TenantPlane<B>>>) -> Result<Op>,
  H: Fn(Rc<EngineCtx<B, TenantPlane<B>>>) -> EmbedClusterHook<B, TenantPlane<B>, S>,
{
  let WorkerCtx {
    cfg,
    engine,
    auth,
    worker_core_id,
    net_cfg,
    tls_cfg,
    cancel,
    registry,
    scope,
    notify,
    stop,
    stat_li,
    mut inv,
    auth_inval_rx,
    peer_db,
    is_first,
    stop_auth_on_exit,
    opener,
    hook,
    module,
    deploy_rx,
    #[cfg(any(
      feature = "role-obj",
      feature = "role-kv",
      feature = "role-s3",
      feature = "role-worker",
      feature = "role-compact",
      feature = "mail_send"
    ))]
    obj,
    #[cfg(feature = "worker_workerd")]
    commit_wake,
    roles,
    boot_gate,
  } = ctx;
  #[cfg(not(feature = "worker_workerd"))]
  if roles.worker {
    return Err(Error::Invalid(String::from(
      "worker role requested without a compiled worker runtime",
    )));
  }
  #[cfg(not(feature = "role-cron"))]
  if roles.cron {
    return Err(Error::Invalid(String::from(
      "cron role requested without role-cron compiled",
    )));
  }
  let _ = install_default_share();
  let mut handle_li = Vec::new();
  // Long-running tasks of this core live outside `handle_li`: they only leave
  // on the stop latch, so they are drained before the tenant plane closes
  // instead of being awaited by `await_listener_li`.
  let mut task_li: Vec<JoinHandle<()>> = Vec::new();
  let idle_group = IdlePoolGroup::default();
  engine.register_local_abort_hook(
    worker_core_id as usize,
    LocalAbortHook::new(registry.clone(), idle_group.clone()),
  );
  let mut signal_rx = inv.as_mut().and_then(InvalidationRx::take_signal_rx);
  let bg_res: Result<()> = async {
    if let Some(PeerDbBus { peer_tx_li, my_rx }) = peer_db {
      if !peer_tx_li.is_empty() {
        engine.set_peer_db_hook(PeerDbHook::new(peer_tx_li));
      }
      task_li.push(spawn_peer_db_loop(Rc::clone(&engine), my_rx, &stop)?);
    }
    if let Some(inv_rx) = inv {
      task_li.push(spawn_invalidation_loop(
        Rc::clone(&engine),
        inv_rx,
        auth_inval_rx,
        &stop,
      )?);
    }
    Ok(())
  }
  .await;
  if let Err(err) = bg_res {
    return cold_pin(|| {
      finish_worker_exit(
        &stop,
        task_li,
        &auth,
        stop_auth_on_exit,
        worker_core_id,
        Err(err),
      )
    })
    .await;
  }
  // Plain TCP, TLS TCP and the Unix socket share one worker core and one
  // engine, so they also share the caller-provided cancel registry: a session
  // accepted on one listener has to be wakeable by whichever sibling listener
  // consumes its `SYS_CANCEL_SIGNAL` row. The shared registry also keeps the
  // wire pids of the three allocators disjoint.

  if !boot_gate.wait_ready(&stop).await {
    return cold_pin(|| {
      finish_worker_exit(
        &stop,
        task_li,
        &auth,
        stop_auth_on_exit,
        worker_core_id,
        Ok(()),
      )
    })
    .await;
  }
  // Waiting on admin UDS bootstrap can exceed the 50ms CDC freshness window.
  engine.tenant_plane().confirm_cdc_sync();

  let spawn_res: Result<()> = cold_pin(|| async {
    #[cfg(feature = "worker_workerd")]
    if roles.worker {
      spawn_pg_worker_runtime(
        PgWorkerRuntimeArgs {
          cfg: &cfg,
          engine: &engine,
          obj: obj.clone(),
          roles,
          is_first,
          stop: &stop,
          deploy_rx,
          commit_wake,
          drain_gate,
        },
        &mut handle_li,
      )?;
    } else {
      let _ = (deploy_rx, commit_wake, drain_gate);
      #[cfg(feature = "role-cron")]
      if roles.cron && is_first {
        handle_li.push(spawn_cron_loop_with_pg(
          &engine.backend,
          engine.node_id_wire(),
          cfg.dir_services.cron.as_ref(),
          &stop,
          Some(Rc::clone(&engine)),
        )?);
      }
    }
    #[cfg(not(feature = "worker_workerd"))]
    {
      #[cfg(feature = "role-cron")]
      if roles.cron && is_first {
        handle_li.push(spawn_cron_loop_with_pg(
          &engine.backend,
          engine.node_id_wire(),
          cfg.dir_services.cron.as_ref(),
          &stop,
          Some(Rc::clone(&engine)),
        )?);
      }
      let _ = (deploy_rx, drain_gate);
    }

    handle_li.extend(
      cold_pin(|| valkey_listen::spawn(&cfg, &engine, is_first, worker_core_id, &stop)).await?,
    );
    if let (Some(mut net_cfg), Some(plain_cancel)) = (net_cfg, cancel.plain) {
      net_cfg.cancel = cancel.hub.clone();
      let plain_hook = hook(Rc::clone(&engine));
      let plain_hook = match signal_rx.take() {
        Some(rx) => plain_hook
          .with_fanout_notify(rx.notify_rx)
          .with_fanout_cancel(rx.cancel_rx),
        None if notify && is_first => plain_hook,
        None if is_first => plain_hook.without_notify(),
        None => plain_hook.without_notify().without_cancel(),
      };
      let plain_opener = opener(Rc::clone(&engine))?;
      handle_li.push(spawn_plain_pg_listener(PlainPgArgs {
        cfg: &cfg,
        engine: &engine,
        net_cfg,
        plain_cancel,
        plain_hook,
        plain_opener,
        registry: &registry,
        idle_group: &idle_group,
        stat_li: &stat_li,
        stop: &stop,
      })?);
    }

    // Every other enabled engine shares this worker core's event loop and
    // backend via `ServerModuleSet`-driven `ModuleListener` (`IF49`).
    let extra_res = {
      #[cfg(any(
        feature = "role-obj",
        feature = "role-kv",
        feature = "role-s3",
        feature = "role-worker",
        feature = "role-compact",
        feature = "mail_send"
      ))]
      {
        cold_pin(|| {
          module.spawn_li_with_obj(
            ModuleCoreCtx {
              cfg: &cfg,
              backend: &engine.backend,
              scope: &scope,
              node_id: engine.node_id_wire(),
              core_id: worker_core_id,
              stop: &stop,
              stat_li: &stat_li,
            },
            obj,
          )
        })
        .await
      }
      #[cfg(not(any(
        feature = "role-obj",
        feature = "role-kv",
        feature = "role-s3",
        feature = "role-worker",
        feature = "role-compact",
        feature = "mail_send"
      )))]
      {
        cold_pin(|| {
          module.spawn_li(ModuleCoreCtx {
            cfg: &cfg,
            backend: &engine.backend,
            scope: &scope,
            node_id: engine.node_id_wire(),
            core_id: worker_core_id,
            stop: &stop,
            stat_li: &stat_li,
          })
        })
        .await
      }
    };
    drop(module);
    handle_li.extend(extra_res?);
    if let (Some((mut tls_net, tls_server_cfg)), Some(tls_cancel)) = (tls_cfg, cancel.tls) {
      tls_net.cancel = cancel.hub.clone();
      let tls_opener = opener(Rc::clone(&engine))?;
      let tls_hook = hook(Rc::clone(&engine)).without_notify().without_cancel();
      handle_li.push(spawn_tls_pg_listener(TlsPgArgs {
        cfg: &cfg,
        engine: &engine,
        tls_net,
        tls_server_cfg,
        tls_cancel,
        tls_hook,
        tls_opener,
        registry: &registry,
        idle_group: &idle_group,
        stat_li: &stat_li,
        stop: &stop,
      })?);
    }

    if is_first
      && let Some(path) = cfg.uds_path()
      && let Some(uds_cancel) = cancel.uds
    {
      let uds_opener = opener(Rc::clone(&engine))?;
      let uds_hook = hook(Rc::clone(&engine));
      handle_li.push(spawn_uds_pg_listener(UdsCtx {
        cfg: cfg.clone(),
        engine: Rc::clone(&engine),
        auth: auth_of(&engine),
        path,
        stop: stop.clone(),
        stat_li: Rc::clone(&stat_li),
        cancel: uds_cancel,
        registry: registry.clone(),
        idle_group: idle_group.clone(),
        opener: uds_opener,
        hook: uds_hook,
      })?);
    }
    if is_first {
      task_li.push(
        spawn_gc_recovery_task(Rc::clone(&engine), &stop)
          .map_err(|err| Error::Server(format!("failed to spawn gc recovery task: {err}")))?,
      );
    }
    Ok(())
  })
  .await;

  let result = match spawn_res {
    Ok(()) if handle_li.is_empty() => {
      stop.wait().await;
      Ok(())
    }
    Ok(()) => cold_pin(|| await_listener_li(&stop, handle_li)).await,
    Err(err) => {
      stop.trigger();
      if !handle_li.is_empty() {
        let _ =
          cold_pin(|| timeout(Duration::from_secs(2), await_listener_li(&stop, handle_li))).await;
      }
      Err(err)
    }
  };
  // Every background task of this core unwinds on the stop latch the listeners
  // just observed, so the shared exit order notifies, drains them under a
  // bounded deadline and only then closes the tenant plane; closing it earlier
  // would pull the plane out from under a task still holding the engine.
  cold_pin(|| {
    finish_worker_exit(
      &stop,
      task_li,
      &auth,
      stop_auth_on_exit,
      worker_core_id,
      result,
    )
  })
  .await
}

#[cfg(feature = "worker_workerd")]
struct PgWorkerRuntimeArgs<'a, B>
where
  B: KvStore + CdcSource + Clone + 'static,
{
  cfg: &'a DaemonCfg,
  engine: &'a Rc<EngineCtx<B, TenantPlane<B>>>,
  obj: Option<NodeObjStore>,
  roles: ResolvedRoles,
  is_first: bool,
  stop: &'a Shutdown,
  deploy_rx: Option<DeployRx>,
  commit_wake: Option<Rc<Notify>>,
  drain_gate: Option<DrainGate>,
}

/// Builds and spawns the per-core embedded worker runtime outside the async boot frame.
#[cfg(feature = "worker_workerd")]
#[inline(never)]
fn spawn_pg_worker_runtime<B>(
  args: PgWorkerRuntimeArgs<'_, B>,
  handle_li: &mut Vec<JoinHandle<Result<()>>>,
) -> Result<()>
where
  B: KvStore + CdcSource + Clone + 'static,
{
  let PgWorkerRuntimeArgs {
    cfg,
    engine,
    obj,
    roles,
    is_first,
    stop,
    deploy_rx,
    commit_wake,
    drain_gate,
  } = args;
  let worker_obj = obj.ok_or_else(|| {
    Error::Invalid(String::from(
      "worker runtime requires a configured local or remote ObjStore",
    ))
  })?;
  let (memory_budget, max_workers, timeout_ms) = worker_limits(cfg)?;
  let worker_runtime = WorkerdRuntime::with_node_roles(
    Rc::clone(engine),
    Some(worker_obj),
    memory_budget,
    max_workers,
    roles.cron && is_first,
    Some(WorkerKv::for_node(cfg, roles, is_first)),
  )
  .map_err(|err| Error::Server(err.to_string()))?
  .with_refresh_ms(worker_refresh_ms(cfg))
  .with_exec_timeout(timeout_ms)
  .with_secret_keyring(load_worker_secret_keyring(cfg)?);
  let (fetch_tx, fetch_rx) = cfg.node.worker_http_listen.map(|_| fetch_channel()).unzip();
  if let (Some(addr), Some(tx)) = (cfg.node.worker_http_listen, fetch_tx)
    && let Some(http_handle) = spawn_worker_http(addr, tx, timeout_ms, stop, drain_gate)?
  {
    handle_li.push(http_handle);
  }
  let worker_stop = stop.clone();
  // Run HTTP-fetch-serving runtimes at full OLTP share on the owning core so
  // foreground `/w/...` traffic is not throttled behind background tasks.
  let sched_group = if fetch_rx.is_some() {
    OLTP_GROUP
  } else {
    BACKGROUND_GROUP
  };
  let worker_handle = try_spawn_local_in(
    sched_group,
    cold_pin(move || async move {
      worker_runtime
        .run_with_secret_cdc_and_fetch(worker_stop, deploy_rx, fetch_rx, commit_wake)
        .await;
      Ok(())
    }),
  )
  .map_err(|err| Error::Server(format!("failed to spawn worker runtime: {err}")))?;
  handle_li.push(worker_handle);
  Ok(())
}

struct PlainPgArgs<'a, B, S, Op>
where
  B: KvStore + Clone + 'static,
  S: CdcFeedSpi + CdcOpen<B> + 'static,
  Op: SessionOpenSpi + 'static,
{
  cfg: &'a DaemonCfg,
  engine: &'a Rc<EngineCtx<B, TenantPlane<B>>>,
  net_cfg: NetCfg,
  plain_cancel: CancelCfg,
  plain_hook: EmbedClusterHook<B, TenantPlane<B>, S>,
  plain_opener: Op,
  registry: &'a CancelRegistry,
  idle_group: &'a IdlePoolGroup,
  stat_li: &'a Rc<RefCell<Vec<ServerStat>>>,
  stop: &'a Shutdown,
}

#[inline(never)]
fn spawn_plain_pg_listener<B, S, Op>(
  args: PlainPgArgs<'_, B, S, Op>,
) -> Result<JoinHandle<Result<()>>>
where
  B: KvStore + Clone + 'static,
  S: CdcFeedSpi + CdcOpen<B> + 'static,
  Op: SessionOpenSpi + 'static,
{
  let PlainPgArgs {
    cfg,
    engine,
    net_cfg,
    plain_cancel,
    plain_hook,
    plain_opener,
    registry,
    idle_group,
    stat_li,
    stop,
  } = args;
  let pg_cfg = cfg
    .engine_cfg(EngineId::PG)
    .ok_or_else(|| Error::Invalid(String::from("missing pg listener configuration")))?;
  let listener =
    Listener::bind_tcp(current_net_core(), pg_cfg.plain_listen, net_cfg).map_err(Error::PgNet)?;
  let server = Server::new(
    server_cfg(cfg, engine.node_id_wire()),
    auth_of(engine),
    Some(plain_cancel),
    plain_hook,
  )
  .map_err(|err| Error::Server(err.to_string()))?
  .with_cancel_registry(registry.clone())
  .with_idle_group(idle_group.clone());
  stat_li.borrow_mut().push(server.stat());
  let plain_stop = stop.clone();
  let task_stop = stop.clone();
  try_spawn_local_in(
    OLTP_GROUP,
    cold_pin(move || async move {
      let result = cold_pin(move || server.run(listener, plain_stop, plain_opener))
        .await
        .map_err(|err| Error::Server(err.to_string()));
      if result.is_err() {
        task_stop.trigger();
      }
      result
    }),
  )
  .map_err(|err| Error::Server(format!("failed to spawn pg plain listener: {err}")))
}

struct TlsPgArgs<'a, B, S, Op>
where
  B: KvStore + Clone + 'static,
  S: CdcFeedSpi + CdcOpen<B> + 'static,
  Op: SessionOpenSpi + 'static,
{
  cfg: &'a DaemonCfg,
  engine: &'a Rc<EngineCtx<B, TenantPlane<B>>>,
  tls_net: NetCfg,
  tls_server_cfg: ServerCfg,
  tls_cancel: CancelCfg,
  tls_hook: EmbedClusterHook<B, TenantPlane<B>, S>,
  tls_opener: Op,
  registry: &'a CancelRegistry,
  idle_group: &'a IdlePoolGroup,
  stat_li: &'a Rc<RefCell<Vec<ServerStat>>>,
  stop: &'a Shutdown,
}

#[inline(never)]
fn spawn_tls_pg_listener<B, S, Op>(args: TlsPgArgs<'_, B, S, Op>) -> Result<JoinHandle<Result<()>>>
where
  B: KvStore + Clone + 'static,
  S: CdcFeedSpi + CdcOpen<B> + 'static,
  Op: SessionOpenSpi + 'static,
{
  let TlsPgArgs {
    cfg,
    engine,
    tls_net,
    tls_server_cfg,
    tls_cancel,
    tls_hook,
    tls_opener,
    registry,
    idle_group,
    stat_li,
    stop,
  } = args;
  let addr = cfg
    .engine_cfg(EngineId::PG)
    .and_then(|cfg| cfg.tls_listen)
    .ok_or_else(|| Error::Invalid(String::from("missing pg TLS listener configuration")))?;
  let tls_listener = Listener::bind_tcp(current_net_core(), addr, tls_net).map_err(Error::PgNet)?;
  let tls_server = Server::new(
    ServerCfg {
      tls_mode: TlsMode::Require,
      ..tls_server_cfg
    },
    auth_of(engine),
    Some(tls_cancel),
    tls_hook,
  )
  .map_err(|err| Error::Server(err.to_string()))?
  .with_cancel_registry(registry.clone())
  .with_idle_group(idle_group.clone());
  stat_li.borrow_mut().push(tls_server.stat());
  let tls_stop = stop.clone();
  let task_stop = stop.clone();
  try_spawn_local_in(
    OLTP_GROUP,
    cold_pin(move || async move {
      let result = cold_pin(move || tls_server.run(tls_listener, tls_stop, tls_opener))
        .await
        .map_err(|err| Error::Server(err.to_string()));
      if result.is_err() {
        task_stop.trigger();
      }
      result
    }),
  )
  .map_err(|err| Error::Server(format!("failed to spawn pg TLS listener: {err}")))
}

#[inline(never)]
fn spawn_uds_pg_listener<B, P, S, Op>(ctx: UdsCtx<B, P, S, Op>) -> Result<JoinHandle<Result<()>>>
where
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
  S: CdcFeedSpi + CdcOpen<B> + 'static,
  Op: SessionOpenSpi + 'static,
{
  let task_stop = ctx.stop.clone();
  try_spawn_local_in(
    OLTP_GROUP,
    cold_pin(move || async move {
      let result = cold_pin(move || serve_uds(ctx)).await;
      if result.is_err() {
        task_stop.trigger();
      }
      result
    }),
  )
  .map_err(|err| Error::Server(format!("failed to spawn pg UDS listener: {err}")))
}

/// Inputs of the optional PostgreSQL Unix-socket server.
struct UdsCtx<B, P, S, Op>
where
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
  S: CdcFeedSpi + CdcOpen<B>,
  Op: SessionOpenSpi,
{
  /// Daemon configuration.
  cfg: DaemonCfg,
  /// Engine of the first worker core.
  engine: Rc<EngineCtx<B, P>>,
  /// Login resolver of the first worker core.
  auth: PgOrgAuth<B, P>,
  /// Local socket path.
  path: PathBuf,
  /// Shutdown latch.
  stop: Shutdown,
  /// Per-core connection counters.
  stat_li: Rc<RefCell<Vec<ServerStat>>>,
  /// Cancel inbox of the local socket.
  cancel: CancelCfg,
  /// Cancel registry shared with the TCP listeners of the same worker core.
  registry: CancelRegistry,
  /// Parked-slot group shared with the TCP listeners of the same worker core.
  idle_group: IdlePoolGroup,
  /// Session opener of the local socket.
  opener: Op,
  /// Cluster hook of the local socket.
  hook: EmbedClusterHook<B, P, S>,
}

/// Serves the optional PostgreSQL Unix socket on its own server instance.
#[inline(never)]
async fn serve_uds<B, P, S, Op>(ctx: UdsCtx<B, P, S, Op>) -> Result<()>
where
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
  S: CdcFeedSpi + CdcOpen<B> + 'static,
  Op: SessionOpenSpi + 'static,
{
  let UdsCtx {
    cfg,
    engine,
    auth,
    path,
    stop,
    stat_li,
    cancel,
    registry,
    idle_group,
    opener,
    hook,
  } = ctx;
  let core = current_net_core();
  let mut local_cfg = server_cfg(&cfg, engine.node_id_wire());
  // A Unix socket never upgrades to TLS, so a `require` policy must not reject
  // every local connection.
  local_cfg.tls_mode = TlsMode::Disabled;
  let mut net_cfg = local_cfg.listener_cfg(NetCfg::default());
  net_cfg.cancel = Some(cancel.hub.clone());
  let listener = Listener::bind_uds(core, path, net_cfg).map_err(Error::PgNet)?;
  // The plain TCP listener of this engine is the primary one, so the local
  // socket disables both duplicate CDC streams.
  let server = Server::new(
    local_cfg,
    auth,
    Some(cancel),
    hook.without_notify().without_cancel(),
  )
  .map_err(|err| Error::Server(err.to_string()))?
  .with_cancel_registry(registry)
  .with_idle_group(idle_group);
  stat_li.borrow_mut().push(server.stat());
  server
    .run(listener, stop, opener)
    .await
    .map_err(|err| Error::Server(err.to_string()))
}

/// Builds one worker core's org login resolver.
pub(super) fn auth_of<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &Rc<EngineCtx<B, P>>,
) -> PgOrgAuth<B, P> {
  PgOrgAuth::new(Rc::clone(engine), Some(DEFAULT_ORG))
}

/// Resolves the effective TLS policy, letting a section override win over node defaults.
fn tls_policy<'a>(
  section: Option<&'a ResolvedTlsCfg>,
  cfg: &'a DaemonCfg,
) -> (TlsMode, Option<&'a PathBuf>, Option<&'a PathBuf>) {
  if let Some(tls) = section {
    return (tls.mode, tls.cert.as_ref(), tls.key.as_ref());
  }
  let (mode, cert) = (cfg.engine.tls_mode, cfg.engine.shared.tls_cert.as_ref());
  let key = cfg.engine.shared.tls_key.as_ref();
  (mode, cert, key)
}

/// Builds a reload-armed TLS acceptor from one certificate and key pair.
fn tls_slot(cert: &Path, key: &Path, alpn_li: Vec<Vec<u8>>) -> Result<TlsAcceptorSlot> {
  let source = TlsSource::pem(cert.display().to_string(), key.display().to_string());
  let slot = TlsAcceptorSlot::with_alpn(source, alpn_li).map_err(Error::Net)?;
  if let Err(err) = slot.arm_reload() {
    log::warn!("anydbd: TLS certificate hot reload is unavailable: {err}");
  }
  Ok(slot)
}

/// Builds the session-server policy from the daemon configuration.
fn server_cfg(cfg: &DaemonCfg, node_id: u32) -> ServerCfg {
  ServerCfg {
    // Only the PostgreSQL backend PID uses the narrow node field.
    node_id: node_id & PID_NODE_MASK,
    tls_mode: tls_policy(cfg.dir_services.pg_tls.as_ref(), cfg).0,
    shutdown_grace: Duration::from_millis(cfg.shutdown_grace_ms.max(1)),
    ..ServerCfg::default()
  }
}

/// Builds the transport configuration and installs the TLS acceptor, if any.
pub(super) fn net_cfg(cfg: &DaemonCfg, node_id: u32) -> Result<NetCfg> {
  let mut net = server_cfg(cfg, node_id).listener_cfg(NetCfg::default());
  tune_tcp(&mut net);
  let (mode, cert, key) = tls_policy(cfg.dir_services.pg_tls.as_ref(), cfg);
  if let (Some(cert), Some(key), TlsMode::Allow | TlsMode::Require) = (cert, key, mode) {
    net.tls = Some(tls_slot(cert, key, vec![POSTGRES_ALPN.to_vec()])?);
  }
  Ok(net)
}

/// Builds the dedicated TLS listener configuration when one is requested.
pub(super) fn tls_listener_cfg(
  cfg: &DaemonCfg,
  net: &NetCfg,
  node_id: u32,
) -> Result<Option<(NetCfg, ServerCfg)>> {
  if cfg
    .engine_cfg(EngineId::PG)
    .and_then(|cfg| cfg.tls_listen)
    .is_none()
  {
    return Ok(None);
  }
  let Some(slot) = net.tls.clone() else {
    return Err(Error::Server(String::from(
      "tls_listen requires tls_cert and tls_key",
    )));
  };
  let mut tls_net = net.clone();
  tls_net.tls_mode = TlsMode::Require;
  tls_net.tls = Some(slot);
  let server = ServerCfg {
    tls_mode: TlsMode::Require,
    ..server_cfg(cfg, node_id)
  };
  Ok(Some((tls_net, server)))
}
