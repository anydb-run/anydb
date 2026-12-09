//! One SQL worker core: PostgreSQL listeners, cancel plan and Unix socket.

use core::{cell::RefCell, time::Duration};
use std::{path::PathBuf, rc::Rc, time::Instant};

use anydb::{
  EmbedReplBackend, EmbedSqlSession, EngineCtx, PgTenantAuth,
  cluster::{EmbedClusterHook, IdleDbAction},
  instance::{DEFAULT_TENANT, InvalidationRx},
};
use anydb_base::{DatabaseId, EngineKind, TenantId, TimeoutBudget};
use anydb_net::{
  CancelRegistry, CoreStat as ServerStat, Shutdown, TlsAcceptorSlot, TlsMode, TlsSource,
};
use anydb_pg_net::{Listener, NetCfg};
use anydb_pg_repl::PgReplService;
use anydb_pg_server::{
  CancelCfg, IdleCancelMap, IdleSweepSlot, Server, ServerCfg, idle_cancel_map,
};
use anydb_tenant::LEASE_RENEW_MARGIN_MS;
use hio::{
  Either,
  chan::{MAsyncRx, MAsyncTx, mpmc},
  net::current_net_core,
  select, spawn_local,
  sync::AbortSource,
  time::sleep,
};

use super::{opener::TikvOpener, topology::WorkerCancel};
use crate::{
  config::DaemonCfg,
  error::{Error, Result},
  net_tune::tune_tcp,
  server::generic::spawn_module_listener_li,
};

/// Direct TLS ALPN identifier mandated by PostgreSQL 17 and later.
const POSTGRES_ALPN: &[u8] = b"postgresql";
/// Interval between durable connection lease renewals.
const LEASE_RENEW_STEP: Duration = Duration::from_millis(LEASE_RENEW_MARGIN_MS / 2);

/// Concrete session server of one SQL worker core.
type TikvServer = Server<EmbedSqlSession, PgReplService<EmbedReplBackend>, PgTenantAuth>;

/// Cross-core database-session count or forced-termination request.
pub(super) struct PeerDbReq {
  pub(super) tenant_id: TenantId,
  pub(super) db_id: DatabaseId,
  pub(super) action: IdleDbAction,
  pub(super) reply: MAsyncTx<mpmc::Ring<usize>>,
}

/// Multi-core sibling channel wiring for cross-core `DROP DATABASE` termination.
pub(super) struct PeerDbBus {
  pub(super) peer_tx_li: Vec<MAsyncTx<mpmc::Ring<PeerDbReq>>>,
  pub(super) my_rx: MAsyncRx<mpmc::Ring<PeerDbReq>>,
}

/// Everything one SQL worker core needs to bind and serve.
pub(super) struct WorkerCtx {
  /// Daemon configuration.
  pub(super) cfg: DaemonCfg,
  /// Engine of this worker core.
  pub(super) engine: Rc<EngineCtx>,
  /// Login resolver of this worker core.
  pub(super) auth: PgTenantAuth,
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
}

/// Serves one SQL worker core's listeners.
pub(super) async fn serve_worker(ctx: WorkerCtx) -> Result<()> {
  let WorkerCtx {
    cfg,
    engine,
    auth,
    worker_core_id,
    net_cfg,
    tls_cfg,
    cancel,
    registry,
    notify,
    stop,
    stat_li,
    inv,
    peer_db,
    is_first,
  } = ctx;
  let core = current_net_core();
  let mut handle_li = Vec::new();
  let idle_cancel = idle_cancel_map();
  let idle_sweep = IdleSweepSlot::default();
  let hook_registry = registry.clone();
  let hook_idle = Rc::clone(&idle_cancel);
  let hook_sweep = idle_sweep.clone();
  engine.set_local_abort_hook(Rc::new(move |pid| {
    hook_registry.abort(pid);
    if let Some(entry) = hook_idle.borrow().get(&pid) {
      entry.source.abort();
      hook_sweep.wake_all();
    }
  }));
  let db_idle = Rc::clone(&idle_cancel);
  let db_sweep = idle_sweep.clone();
  engine.set_local_idle_db_hook(Rc::new(move |tenant_id, db_id, action| {
    let map = db_idle.borrow();
    let mut cnt = 0_usize;
    for entry in map.values() {
      if entry.tenant_id == tenant_id && entry.db_id == db_id {
        cnt += 1;
        if action == IdleDbAction::Terminate {
          entry.source.abort();
        }
      }
    }
    drop(map);
    if action == IdleDbAction::Terminate && cnt > 0 {
      db_sweep.wake_all();
    }
    cnt
  }));
  if let Some(PeerDbBus { peer_tx_li, my_rx }) = peer_db {
    if !peer_tx_li.is_empty() {
      engine.set_peer_db_hook(Rc::new(move |tenant_id, db_id, action| {
        let (reply_tx, reply_rx) = mpmc::bounded_async::<usize>(peer_tx_li.len());
        let mut sent = 0_usize;
        for tx in &peer_tx_li {
          let req = PeerDbReq {
            tenant_id,
            db_id,
            action,
            reply: reply_tx.clone(),
          };
          if tx.try_send(req).is_ok() {
            sent += 1;
          }
        }
        (sent > 0).then_some((sent, reply_rx))
      }));
    }
    let peer_engine = Rc::clone(&engine);
    let peer_stop = stop.clone();
    spawn_local(async move {
      while !peer_stop.hit() {
        match select(my_rx.recv(), peer_stop.wait()).await {
          Either::Left(Ok(req)) => match req.action {
            IdleDbAction::Count => {
              let _ = req
                .reply
                .try_send(peer_engine.local_db_session_cnt(req.tenant_id, req.db_id));
            }
            IdleDbAction::Terminate => {
              let _ = peer_engine.terminate_local_db_sessions(req.tenant_id, req.db_id);
              for _ in 0..16 {
                if peer_engine.local_db_session_cnt(req.tenant_id, req.db_id) == 0 {
                  break;
                }
                sleep(Duration::from_millis(5)).await;
              }
              let _ = req.reply.try_send(0);
            }
          },
          Either::Left(Err(_)) | Either::Right(()) => break,
        }
      }
    });
  }
  // Plain TCP, TLS TCP and the Unix socket share one worker core and one
  // engine, so they also share the caller-provided cancel registry: a session
  // accepted on one listener has to be wakeable by whichever sibling listener
  // consumes its `SYS_CANCEL_SIGNAL` row. The shared registry also keeps the
  // wire pids of the three allocators disjoint.

  if let Some(inv_rx) = inv {
    let inv_engine = Rc::clone(&engine);
    let inv_stop = stop.clone();
    spawn_local(async move {
      while !inv_stop.hit() {
        match select(inv_rx.recv(), inv_stop.wait()).await {
          Either::Left(Ok(msg)) => {
            let _ = inv_engine.apply_invalidation(msg);
          }
          Either::Left(Err(_)) | Either::Right(()) => break,
        }
      }
    });
  }

  if let (Some(mut net_cfg), Some(plain_cancel)) = (net_cfg, cancel.plain) {
    net_cfg.cancel = cancel.hub.clone();
    let pg_cfg = cfg
      .engine_cfg(EngineKind::Pg)
      .ok_or_else(|| Error::Invalid(String::from("missing pg listener configuration")))?;
    let listener = match Listener::bind_tcp(core.clone(), pg_cfg.plain_listen, net_cfg) {
      Ok(listener) => listener,
      Err(err) => {
        stop.trigger();
        return Err(Error::PgNet(err));
      }
    };
    let plain_core = plain_cancel.core;
    let plain_hook = EmbedClusterHook::new(Rc::clone(&engine)).with_cancel_core(plain_core);
    let plain_hook = if notify {
      plain_hook
    } else {
      plain_hook.without_notify()
    };
    let server = TikvServer::new(
      server_cfg(&cfg, engine.node_id),
      auth.clone(),
      Some(plain_cancel),
    )
    .map_err(|err| Error::Server(err.to_string()))?
    .with_cancel_registry(registry.clone())
    .with_idle_cancel(Rc::clone(&idle_cancel), idle_sweep.clone())
    .with_cluster_hook(plain_hook);
    stat_li.borrow_mut().push(server.stat());
    let opener = TikvOpener::new(Rc::clone(&engine));
    let plain_stop = stop.clone();
    let task_stop = stop.clone();
    handle_li.push(spawn_local(async move {
      let result = server
        .run(listener, plain_stop, opener)
        .await
        .map_err(|err| Error::Server(err.to_string()));
      if result.is_err() {
        task_stop.trigger();
      }
      result
    }));
  }

  // Every other enabled engine shares this worker core's event loop and the
  // core's explicit worker index, so their lease slots stay disjoint from PG.
  match spawn_module_listener_li(&cfg, engine.node_id, worker_core_id, &stop).await {
    Ok(handle_li_extra) => handle_li.extend(handle_li_extra),
    Err(err) => {
      stop.trigger();
      return Err(err);
    }
  }

  if let (Some((mut tls_net, tls_server_cfg)), Some(tls_cancel)) = (tls_cfg, cancel.tls) {
    tls_net.cancel = cancel.hub.clone();
    let addr = cfg
      .engine_cfg(EngineKind::Pg)
      .and_then(|cfg| cfg.tls_listen)
      .ok_or_else(|| Error::Invalid(String::from("missing pg TLS listener configuration")))?;
    let tls_listener = match Listener::bind_tcp(core, addr, tls_net) {
      Ok(listener) => listener,
      Err(err) => {
        stop.trigger();
        return Err(Error::PgNet(err));
      }
    };
    let tls_core = tls_cancel.core;
    let tls_server = TikvServer::new(
      ServerCfg {
        tls_mode: TlsMode::Require,
        ..tls_server_cfg
      },
      auth.clone(),
      Some(tls_cancel),
    )
    .map_err(|err| Error::Server(err.to_string()))?
    .with_cancel_registry(registry.clone())
    .with_idle_cancel(Rc::clone(&idle_cancel), idle_sweep.clone())
    .with_cluster_hook(
      EmbedClusterHook::new(Rc::clone(&engine))
        .with_cancel_core(tls_core)
        .without_notify(),
    );
    stat_li.borrow_mut().push(tls_server.stat());
    let tls_opener = TikvOpener::new(Rc::clone(&engine));
    let tls_stop = stop.clone();
    let task_stop = stop.clone();
    handle_li.push(spawn_local(async move {
      let result = tls_server
        .run(tls_listener, tls_stop, tls_opener)
        .await
        .map_err(|err| Error::Server(err.to_string()));
      if result.is_err() {
        task_stop.trigger();
      }
      result
    }));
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
    let uds_idle_cancel = Rc::clone(&idle_cancel);
    let uds_idle_sweep = idle_sweep.clone();
    let task_stop = stop.clone();
    handle_li.push(spawn_local(async move {
      let result = serve_uds(UdsCtx {
        cfg: uds_cfg,
        engine: uds_engine,
        auth: uds_auth,
        path,
        stop: uds_stop,
        stat_li: uds_stat,
        cancel: uds_cancel,
        registry: uds_registry,
        idle_cancel: uds_idle_cancel,
        idle_sweep: uds_idle_sweep,
      })
      .await;
      if result.is_err() {
        task_stop.trigger();
      }
      result
    }));
  }

  let mut failure = None;
  for handle in handle_li {
    match handle.await {
      Ok(Ok(())) => {}
      Ok(Err(err)) => {
        stop.trigger();
        failure.get_or_insert(err);
      }
      Err(err) => {
        stop.trigger();
        failure.get_or_insert_with(|| Error::Server(err.to_string()));
      }
    }
  }
  match failure {
    Some(err) => Err(err),
    None => Ok(()),
  }
}

/// Inputs of the optional PostgreSQL Unix-socket server.
struct UdsCtx {
  /// Daemon configuration.
  cfg: DaemonCfg,
  /// Engine of the first worker core.
  engine: Rc<EngineCtx>,
  /// Login resolver of the first worker core.
  auth: PgTenantAuth,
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
  /// Idle cancel entries shared with the TCP listeners of the same worker core.
  idle_cancel: IdleCancelMap,
  /// Idle sweep wakers shared with the TCP listeners of the same worker core.
  idle_sweep: IdleSweepSlot,
}

/// Serves the optional PostgreSQL Unix socket on its own server instance.
async fn serve_uds(ctx: UdsCtx) -> Result<()> {
  let UdsCtx {
    cfg,
    engine,
    auth,
    path,
    stop,
    stat_li,
    cancel,
    registry,
    idle_cancel,
    idle_sweep,
  } = ctx;
  let core = current_net_core();
  let mut local_cfg = server_cfg(&cfg, engine.node_id);
  // A Unix socket never upgrades to TLS, so a `require` policy must not reject
  // every local connection.
  local_cfg.tls_mode = TlsMode::Disabled;
  let mut net_cfg = local_cfg.listener_cfg(NetCfg::default());
  net_cfg.cancel = Some(cancel.hub.clone());
  let cancel_core = cancel.core;
  let listener = Listener::bind_uds(core, path, net_cfg).map_err(Error::PgNet)?;
  // The plain TCP listener of this engine is the primary one, so the local
  // socket only contributes a cancel listener.
  let server = TikvServer::new(local_cfg, auth, Some(cancel))
    .map_err(|err| Error::Server(err.to_string()))?
    .with_cancel_registry(registry)
    .with_idle_cancel(idle_cancel, idle_sweep)
    .with_cluster_hook(
      EmbedClusterHook::new(Rc::clone(&engine))
        .with_cancel_core(cancel_core)
        .without_notify(),
    );
  stat_li.borrow_mut().push(server.stat());
  let opener = TikvOpener::new(engine);
  server
    .run(listener, stop, opener)
    .await
    .map_err(|err| Error::Server(err.to_string()))
}

/// Builds one worker core's tenant login resolver.
pub(super) fn auth_of(engine: &Rc<EngineCtx>, core_id: u32) -> Result<PgTenantAuth> {
  PgTenantAuth::new(Rc::clone(engine), core_id, Some(DEFAULT_TENANT))
    .map_err(|err| Error::Server(err.to_string()))
}

/// Renews the durable connection slices of one core until `stop` latches.
pub(super) fn spawn_lease_renew_task(auth: PgTenantAuth, stop: &Shutdown) {
  let abort_src = AbortSource::new();
  let abort_tok = abort_src.token();
  let renew_stop = stop.clone();
  spawn_local(async move {
    select(
      async {
        loop {
          sleep(LEASE_RENEW_STEP).await;
          let budget = TimeoutBudget::new(Some(Instant::now() + LEASE_RENEW_STEP), None, None);
          if auth.active_lease_cnt() > 0
            && let Err(err) = auth.renew_active_lease_li(budget, &abort_tok).await
          {
            log::debug!("anydbd: connection lease renewal failed: {err}");
          }
          // Expire slices kept for the disconnect grace even when no active
          // lease remains, so an idle core returns its quota instead of pinning it.
          if let Err(err) = auth.flush_disconnect_grace(budget, &abort_tok).await {
            log::debug!("anydbd: disconnect grace flush failed: {err}");
          }
        }
      },
      async {
        renew_stop.wait().await;
        abort_src.abort();
      },
    )
    .await;
  });
}

/// Builds the session-server policy from the daemon configuration.
fn server_cfg(cfg: &DaemonCfg, node_id: u32) -> ServerCfg {
  ServerCfg {
    node_id,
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
    .engine_cfg(EngineKind::Pg)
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
