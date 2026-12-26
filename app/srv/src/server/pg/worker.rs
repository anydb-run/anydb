//! One SQL worker core: PostgreSQL listeners, cancel plan and Unix socket.

use core::{cell::RefCell, pin::pin, time::Duration};
use std::{path::PathBuf, rc::Rc};

use anydb_base::{DatabaseId, OrgId};
use anydb_net::{CancelRegistry, PID_NODE_MASK, Shutdown, TlsAcceptorSlot};
use anydb_pg_engine::{
  EngineCtx, PgOrgAuth,
  cdc_feed::{CdcFeedSpi, CdcOpen},
  cluster::{EmbedClusterHook, IdleDbAction, LocalAbortHook, PeerDbHook, PeerDbReq},
  instance::{DEFAULT_ORG, InvalidationRx},
};
use anydb_pg_net::NetCfg;
use anydb_pg_server::{CancelCfg, IdlePoolGroup, Listener, Server, ServerCfg, SessionOpenSpi};
use anydb_spi_kv::{CdcSource, KvStore};
use anydb_spi_type::{DeadlineMs, EngineId};
use hio::{Either, current_net_core, select, try_spawn_local_in};
use hio_chan::{MAsyncRx, MAsyncTx, mpmc};
use hio_conn::{CoreStat as ServerStat, TlsMode, TlsSource};
use hio_exec::sleep;
use hio_sync::AbortSource;
#[cfg(feature = "worker_workerd")]
use hio_sync::Notify;

use super::{
  org_destroy_resume::spawn_gc_recovery_task,
  sched::{BACKGROUND_GROUP, OLTP_GROUP, install_default_share},
  topology::WorkerCancel,
};
#[cfg(feature = "role-cron")]
use crate::server::node::spawn_generic_cron_loop;
#[cfg(any(
  feature = "role-obj",
  feature = "role-kv",
  feature = "role-s3",
  feature = "role-worker",
  feature = "role-compact",
  feature = "mail_send"
))]
use crate::server::obj_adapter::NodeObjStore;
#[cfg(feature = "worker_workerd")]
use crate::worker_runtime::WorkerdRuntime;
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
    hook::WakeTap,
    pinned,
    scope::ModuleScope,
  },
};

/// Direct TLS ALPN identifier mandated by PostgreSQL 17 and later.
const POSTGRES_ALPN: &[u8] = b"postgresql";

/// Upper bound of one cross-core terminate drain.
///
/// A terminated session normally closes within one wake of its abort token, so
/// the wake-driven drain below finishes in a few events; the bound only stops a
/// session that never observes its token from hanging the drop reply.
const TERMINATE_DRAIN_TIMEOUT: Duration = Duration::from_millis(150);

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
  pub(super) engine: Rc<EngineCtx<B>>,
  /// Login resolver of this worker core.
  pub(super) auth: PgOrgAuth<B>,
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

/// Waits until the local sessions of one database have unwound.
///
/// Every terminated session closes as its own task on this core, and each task
/// completion fires the park-only wake tap, so the drain rechecks exactly once
/// per session close instead of polling on a fixed cadence. One deadline bounds
/// a session that never observes its abort token; the terminate itself already
/// signaled every session, so a laggard unwinds after the reply.
#[doc(hidden)]
pub async fn wait_local_db_sessions_zero<B: KvStore + Clone + 'static>(
  engine: &Rc<EngineCtx<B>>,
  org_id: OrgId,
  db_id: DatabaseId,
) {
  let deadline = sleep(TERMINATE_DRAIN_TIMEOUT);
  let mut deadline = pin!(deadline);
  let tap = WakeTap::register();
  loop {
    if engine.local_db_session_cnt(org_id, db_id) == 0 {
      return;
    }
    match select(&mut deadline, tap.wait()).await {
      Either::Left(()) => return,
      // A session close consumed one permit; the next wait parks until the
      // next close, so the tap never spins.
      Either::Right(()) => {}
    }
  }
}

/// Serves one SQL worker core's listeners.
pub(super) async fn serve_worker<B, S, Op, M, O, H>(ctx: WorkerCtx<B, M, O, H>) -> Result<()>
where
  B: KvStore + CdcSource + Clone + 'static,
  S: CdcFeedSpi + CdcOpen<B> + 'static,
  Op: SessionOpenSpi + 'static,
  M: ModuleListener,
  O: Fn(Rc<EngineCtx<B>>) -> Result<Op>,
  H: Fn(Rc<EngineCtx<B>>) -> EmbedClusterHook<B, S>,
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
  let core = current_net_core();
  let mut handle_li = Vec::new();
  let idle_group = IdlePoolGroup::default();
  engine.register_local_abort_hook(
    worker_core_id as usize,
    LocalAbortHook::new(registry.clone(), idle_group.clone()),
  );
  if let Some(PeerDbBus { peer_tx_li, my_rx }) = peer_db {
    if !peer_tx_li.is_empty() {
      engine.set_peer_db_hook(PeerDbHook::new(peer_tx_li));
    }
    let peer_engine = Rc::clone(&engine);
    let peer_stop = stop.clone();
    if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
      while !peer_stop.hit() {
        match select(my_rx.recv(), peer_stop.wait()).await {
          Either::Left(Ok(req)) => match req.action {
            IdleDbAction::Count => {
              let cnt = peer_engine.local_db_session_cnt(req.org_id, req.db_id);
              if req.reply.try_send(cnt).is_err() {
                log::debug!("anydbd: cross-core database session count reply lost");
              }
            }
            IdleDbAction::Terminate => {
              peer_engine.terminate_local_db_sessions(req.org_id, req.db_id);
              wait_local_db_sessions_zero(&peer_engine, req.org_id, req.db_id).await;
              if req.reply.try_send(0).is_err() {
                log::debug!("anydbd: cross-core database terminate reply lost");
              }
            }
          },
          Either::Left(Err(_)) | Either::Right(()) => break,
        }
      }
    }) {
      log::debug!("anydbd: failed to spawn peer_db loop: {err}");
    }
  }
  // Plain TCP, TLS TCP and the Unix socket share one worker core and one
  // engine, so they also share the caller-provided cancel registry: a session
  // accepted on one listener has to be wakeable by whichever sibling listener
  // consumes its `SYS_CANCEL_SIGNAL` row. The shared registry also keeps the
  // wire pids of the three allocators disjoint.
  let mut signal_rx = inv.as_mut().and_then(InvalidationRx::take_signal_rx);
  if let Some(mut inv_rx) = inv {
    let inv_engine = Rc::clone(&engine);
    let inv_stop = stop.clone();
    if let Err(err) = try_spawn_local_in(BACKGROUND_GROUP, async move {
      while !inv_stop.hit() {
        match select(inv_rx.recv(), inv_stop.wait()).await {
          Either::Left(Ok(msg)) => {
            inv_engine.apply_invalidation(msg);
          }
          Either::Left(Err(_)) | Either::Right(()) => break,
        }
      }
    }) {
      log::debug!("anydbd: failed to spawn catalog invalidation loop: {err}");
    }
  }

  if !boot_gate.wait_ready(&stop).await {
    if stop_auth_on_exit {
      let stop_deadline = stop_deadline();
      let stop_abort = AbortSource::new();
      let _ = auth.stop(stop_deadline, &stop_abort.token()).await;
    }
    return Ok(());
  }

  #[cfg(feature = "worker_workerd")]
  if roles.worker {
    let worker_obj = obj.clone().ok_or_else(|| {
      Error::Invalid(String::from(
        "worker runtime requires a configured local or remote ObjStore",
      ))
    })?;
    let worker_runtime = WorkerdRuntime::with_roles(
      Rc::clone(&engine),
      Some(worker_obj),
      64 * 1024 * 1024,
      8,
      roles.cron && is_first,
      true,
    )
    .map_err(|err| Error::Server(err.to_string()))?;
    let worker_stop = stop.clone();
    let worker_handle = try_spawn_local_in(BACKGROUND_GROUP, async move {
      worker_runtime
        .run_with_wake(worker_stop, deploy_rx, commit_wake)
        .await;
      Ok(())
    })
    .map_err(|err| Error::Server(format!("failed to spawn worker runtime: {err}")))?;
    handle_li.push(worker_handle);
  } else {
    let _ = (deploy_rx, commit_wake);
    #[cfg(feature = "role-cron")]
    if roles.cron && is_first {
      handle_li.push(spawn_generic_cron_loop(
        &engine.backend,
        engine.node_id_wire(),
        cfg.dir_services.cron.as_ref(),
        &stop,
      )?);
    }
  }
  #[cfg(not(feature = "worker_workerd"))]
  {
    #[cfg(feature = "role-cron")]
    if roles.cron && is_first {
      handle_li.push(spawn_generic_cron_loop(
        &engine.backend,
        engine.node_id_wire(),
        cfg.dir_services.cron.as_ref(),
        &stop,
      )?);
    }
    let _ = deploy_rx;
  }

  if let (Some(mut net_cfg), Some(plain_cancel)) = (net_cfg, cancel.plain) {
    net_cfg.cancel = cancel.hub.clone();
    let pg_cfg = cfg
      .engine_cfg(EngineId::PG)
      .ok_or_else(|| Error::Invalid(String::from("missing pg listener configuration")))?;
    let listener = match Listener::bind_tcp(core.clone(), pg_cfg.plain_listen, net_cfg) {
      Ok(listener) => listener,
      Err(err) => {
        stop.trigger();
        return Err(Error::PgNet(err));
      }
    };
    let plain_hook = hook(Rc::clone(&engine));
    let plain_hook = match signal_rx.take() {
      Some(rx) => plain_hook
        .with_fanout_notify(rx.notify_rx)
        .with_fanout_cancel(rx.cancel_rx),
      None if notify && is_first => plain_hook,
      None if is_first => plain_hook.without_notify(),
      None => plain_hook.without_notify().without_cancel(),
    };
    let server = Server::new(
      server_cfg(&cfg, engine.node_id_wire()),
      auth.clone(),
      Some(plain_cancel),
      plain_hook,
    )
    .map_err(|err| Error::Server(err.to_string()))?
    .with_cancel_registry(registry.clone())
    .with_idle_group(idle_group.clone());
    stat_li.borrow_mut().push(server.stat());
    let plain_opener = opener(Rc::clone(&engine))?;
    let plain_stop = stop.clone();
    let task_stop = stop.clone();
    let plain_handle = try_spawn_local_in(OLTP_GROUP, async move {
      let result = pinned(|| server.run(listener, plain_stop, plain_opener))
        .await
        .map_err(|err| Error::Server(err.to_string()));
      if result.is_err() {
        task_stop.trigger();
      }
      result
    })
    .map_err(|err| Error::Server(format!("failed to spawn pg plain listener: {err}")))?;
    handle_li.push(plain_handle);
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
      pinned(|| {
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
      pinned(|| {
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
  match extra_res {
    Ok(handle_li_extra) => handle_li.extend(handle_li_extra),
    Err(err) => {
      stop.trigger();
      return Err(err);
    }
  }
  if is_first {
    spawn_gc_recovery_task(Rc::clone(&engine), &stop);
  }
  if let (Some((mut tls_net, tls_server_cfg)), Some(tls_cancel)) = (tls_cfg, cancel.tls) {
    tls_net.cancel = cancel.hub.clone();
    let addr = cfg
      .engine_cfg(EngineId::PG)
      .and_then(|cfg| cfg.tls_listen)
      .ok_or_else(|| Error::Invalid(String::from("missing pg TLS listener configuration")))?;
    let tls_listener = match Listener::bind_tcp(core, addr, tls_net) {
      Ok(listener) => listener,
      Err(err) => {
        stop.trigger();
        return Err(Error::PgNet(err));
      }
    };
    let tls_server = Server::new(
      ServerCfg {
        tls_mode: TlsMode::Require,
        ..tls_server_cfg
      },
      auth.clone(),
      Some(tls_cancel),
      hook(Rc::clone(&engine)).without_notify().without_cancel(),
    )
    .map_err(|err| Error::Server(err.to_string()))?
    .with_cancel_registry(registry.clone())
    .with_idle_group(idle_group.clone());
    stat_li.borrow_mut().push(tls_server.stat());
    let tls_opener = opener(Rc::clone(&engine))?;
    let tls_stop = stop.clone();
    let task_stop = stop.clone();
    let tls_handle = try_spawn_local_in(OLTP_GROUP, async move {
      let result = pinned(|| tls_server.run(tls_listener, tls_stop, tls_opener))
        .await
        .map_err(|err| Error::Server(err.to_string()));
      if result.is_err() {
        task_stop.trigger();
      }
      result
    })
    .map_err(|err| Error::Server(format!("failed to spawn pg TLS listener: {err}")))?;
    handle_li.push(tls_handle);
  }

  if is_first
    && let Some(path) = cfg.uds_path()
    && let Some(uds_cancel) = cancel.uds
  {
    let uds_engine = Rc::clone(&engine);
    let uds_auth = auth.clone();
    let uds_cfg = cfg.clone();
    let uds_stop = stop.clone();
    let uds_stat = Rc::clone(&stat_li);
    let uds_registry = registry.clone();
    let uds_idle_group = idle_group.clone();
    let uds_opener = opener(Rc::clone(&engine))?;
    let uds_hook = hook(Rc::clone(&engine));
    let task_stop = stop.clone();
    let uds_handle = try_spawn_local_in(OLTP_GROUP, async move {
      let result = pinned(|| {
        serve_uds(UdsCtx {
          cfg: uds_cfg,
          engine: uds_engine,
          auth: uds_auth,
          path,
          stop: uds_stop,
          stat_li: uds_stat,
          cancel: uds_cancel,
          registry: uds_registry,
          idle_group: uds_idle_group,
          opener: uds_opener,
          hook: uds_hook,
        })
      })
      .await;
      if result.is_err() {
        task_stop.trigger();
      }
      result
    })
    .map_err(|err| Error::Server(format!("failed to spawn pg UDS listener: {err}")))?;
    handle_li.push(uds_handle);
  }

  let result = await_listener_li(&stop, handle_li).await;
  if stop_auth_on_exit {
    let stop_deadline = stop_deadline();
    let stop_abort = AbortSource::new();
    if let Err(err) = auth.stop(stop_deadline, &stop_abort.token()).await {
      log::debug!("anydbd: worker {worker_core_id} lease plane stop failed: {err}");
    }
  }
  result
}

fn stop_deadline() -> Option<DeadlineMs> {
  hio_exec::try_now_ms()
    .ok()
    .map(|ms| DeadlineMs::new(ms.saturating_add(5_000)))
}

/// Inputs of the optional PostgreSQL Unix-socket server.
struct UdsCtx<B, S, Op>
where
  B: KvStore + Clone + 'static,
  S: CdcFeedSpi + CdcOpen<B>,
  Op: SessionOpenSpi,
{
  /// Daemon configuration.
  cfg: DaemonCfg,
  /// Engine of the first worker core.
  engine: Rc<EngineCtx<B>>,
  /// Login resolver of the first worker core.
  auth: PgOrgAuth<B>,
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
  hook: EmbedClusterHook<B, S>,
}

/// Serves the optional PostgreSQL Unix socket on its own server instance.
async fn serve_uds<B, S, Op>(ctx: UdsCtx<B, S, Op>) -> Result<()>
where
  B: KvStore + Clone + 'static,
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
pub(super) fn auth_of<B: KvStore + Clone + 'static>(engine: &Rc<EngineCtx<B>>) -> PgOrgAuth<B> {
  PgOrgAuth::new(Rc::clone(engine), Some(DEFAULT_ORG))
}

/// Builds the session-server policy from the daemon configuration.
fn server_cfg(cfg: &DaemonCfg, node_id: u32) -> ServerCfg {
  ServerCfg {
    // Only the PostgreSQL backend PID uses the narrow node field.
    node_id: node_id & PID_NODE_MASK,
    tls_mode: cfg.engine.tls_mode,
    shutdown_grace: Duration::from_millis(cfg.shutdown_grace_ms.max(1)),
    ..ServerCfg::default()
  }
}

/// Builds the transport configuration and installs the TLS acceptor, if any.
pub(super) fn net_cfg(cfg: &DaemonCfg, node_id: u32) -> Result<NetCfg> {
  let mut net = server_cfg(cfg, node_id).listener_cfg(NetCfg::default());
  tune_tcp(&mut net);
  if let (Some(cert), Some(key), TlsMode::Allow | TlsMode::Require) = (
    &cfg.engine.tls_cert,
    &cfg.engine.tls_key,
    cfg.engine.tls_mode,
  ) {
    let source = TlsSource::pem(
      cert.to_string_lossy().into_owned(),
      key.to_string_lossy().into_owned(),
    );
    let slot =
      TlsAcceptorSlot::with_alpn(source, vec![POSTGRES_ALPN.to_vec()]).map_err(Error::Net)?;
    if let Err(err) = slot.arm_reload() {
      log::warn!("anydbd: TLS certificate hot reload is unavailable: {err}");
    }
    net.tls = Some(slot);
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
