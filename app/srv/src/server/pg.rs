//! Per-core daemon assembly: PostgreSQL listeners, admin endpoint and drain.
//!
//! One daemon process runs one dedicated Infra core plus `worker_core_cnt` SQL
//! worker cores. Every worker owns an `SO_REUSEPORT` PostgreSQL listener, a
//! cancel inbox of its own and a per-worker session opener, so a connection
//! stays on the core that accepted it.

use core::{
  cell::{Cell, RefCell},
  pin::pin,
  time::Duration,
};
use std::{env::var, path::PathBuf, rc::Rc};

use anydb::{
  AnyDbInstance, EmbedAuthLookup, EmbedReplBackend, EmbedSqlSession, EngineCtx,
  instance::{DEFAULT_DATABASE, DEFAULT_ROLE, DEFAULT_TENANT, InvalidationRx},
  plugin::builtin_plugin_set,
  run_slot_coordinator_until, slot_coordinator_channel,
};
use anydb_catalog::CatalogInvalidation;
use anydb_pg_net::{CancelHub, Listener, NetCfg, Shutdown, TlsAcceptorSlot, TlsMode, TlsSource};
use anydb_pg_proto::ServerSecret;
use anydb_pg_repl::{PgReplService, ReplConfig};
use anydb_pg_server::{CancelCfg, Server, ServerCfg, ServerStat, SessionOpenSpi};
use anydb_pg_spi::{PgResult, SessionAuth};
use anydb_plugin_spi::PluginSet;
use hio::{
  Either,
  chan::{MAsyncRx, mpmc},
  net::current_net_core,
  select,
  signal::{Control, ControlEvent},
  spawn_local,
  sync::Mutex as AsyncMutex,
  time::{sleep, timeout},
  try_current_driver,
};

use crate::{
  admin::{self, CoreStatReport, MetricsSnapshot},
  config::DaemonCfg,
  error::{Error, Result},
  net_tune::tune_tcp,
};

/// Period between per-core admin stat publications in topology mode.
const CORE_STAT_INTERVAL: Duration = Duration::from_millis(50);

/// Extra wait granted beyond `shutdown_grace_ms` for the inner drain to finish.
const DRAIN_HEADROOM_MS: u64 = 2_000;

async fn seed_mock_password(engine: &EngineCtx) -> Result<()> {
  let Some(tenant_id) = engine.dir.borrow().tenant(DEFAULT_TENANT) else {
    return Ok(());
  };
  let Some(mut role) = engine
    .catalog
    .get_role_by_name(tenant_id, DEFAULT_ROLE)
    .await
    .map_err(|err| Error::Server(err.to_string()))?
  else {
    return Ok(());
  };
  if role.scram_verifier.is_some() {
    return Ok(());
  }
  let pass = var("ANYDB_PASSWORD").unwrap_or_else(|_| String::from("secret"));
  let secret = ServerSecret::from_password(pass.as_bytes(), b"anydb-salt", 4096)
    .map_err(|err| Error::Server(err.to_string()))?;
  role.scram_verifier = Some(secret.encode().into_bytes());
  engine
    .catalog
    .alter_role(&role)
    .await
    .map_err(|err| Error::Server(err.to_string()))?;
  Ok(())
}

/// Concrete session server of one SQL worker core.
type TikvServer = Server<EmbedSqlSession, PgReplService<EmbedReplBackend>, EmbedAuthLookup>;

/// Opens the engine-side session and replication handles of accepted logins.
pub struct TikvOpener {
  engine: Rc<EngineCtx>,
}

impl TikvOpener {
  /// Binds the opener to one core's engine.
  #[must_use]
  pub fn new(engine: Rc<EngineCtx>) -> Self {
    Self { engine }
  }
}

impl SessionOpenSpi for TikvOpener {
  type Session = EmbedSqlSession;
  type Repl = PgReplService<EmbedReplBackend>;

  async fn open_session(&mut self, auth: &SessionAuth) -> PgResult<Self::Session> {
    self.engine.metrics.mark_busy();
    Ok(EmbedSqlSession::new(Rc::clone(&self.engine), auth.clone()))
  }

  async fn open_repl(&mut self, auth: &SessionAuth) -> PgResult<Self::Repl> {
    let backend = self
      .engine
      .repl_backend(auth.tenant_id.get(), auth.db_id.get())
      .with_idle_poll(Duration::from_millis(10));
    let cfg = ReplConfig::new(auth.tenant_id, auth.db_id, auth.db_name.as_str());
    Ok(PgReplService::new(backend, cfg))
  }
}

/// Runs the daemon until a shutdown signal or manual trigger with default built-in plugins.
///
/// # Errors
///
/// Returns the first listener or server failure.
pub async fn run(cfg: DaemonCfg) -> Result<()> {
  let plugins = builtin_plugin_set();
  run_with_plugins(cfg, plugins).await
}

/// Runs the daemon until a shutdown signal or manual trigger with custom `plugin_set`.
///
/// # Errors
///
/// Returns the first listener or server failure.
pub async fn run_with_plugins(cfg: DaemonCfg, plugin_set: PluginSet) -> Result<()> {
  let stop = Shutdown::new();
  let reload_gen = Rc::new(Cell::new(0_u64));
  match try_current_driver().and_then(|driver| Control::open(driver).ok()) {
    Some(control) => {
      let token = stop.clone();
      let counter = Rc::clone(&reload_gen);
      spawn_local(async move {
        loop {
          match control.recv().await {
            Ok(ControlEvent::Shutdown(_)) => {
              token.trigger();
              break;
            }
            Ok(ControlEvent::Reload) => {
              counter.set(counter.get().saturating_add(1));
            }
            Err(_) => break,
          }
        }
      });
    }
    None => {
      if !stop.arm() {
        log::warn!("anydbd: no signal driver; SIGTERM handling is unavailable");
      }
    }
  }
  serve_with_plugins(cfg, plugin_set, stop).await
}

/// Boots the non-mock daemon on the `N + 1` pinned topology with default built-in plugins.
///
/// Core zero owns the Infra/CDC/GC loop through
/// [`anydb::run_topology`]; every SQL worker binds its own `SO_REUSEPORT`
/// listener. The mock configuration keeps the single-threaded [`serve`] path,
/// which deterministic tests drive directly.
///
/// # Errors
///
/// Returns a topology, listener, server or admin failure.
pub fn run_topology(cfg: DaemonCfg) -> Result<()> {
  let plugins = builtin_plugin_set();
  run_topology_with_plugins(cfg, &plugins)
}

/// Boots the non-mock daemon on the `N + 1` pinned topology applying `plugin_set` per worker core.
///
/// # Errors
///
/// Returns a topology, listener, server or admin failure.
pub fn run_topology_with_plugins(cfg: DaemonCfg, plugin_set: &PluginSet) -> Result<()> {
  let (_stop_close, stop_rx) = mpmc::null_async();
  run_topology_until_with_plugins(cfg, plugin_set, stop_rx)
}

/// Boots the `N + 1` topology with default plugins and shuts down when `stop_rx` closes or a signal hits.
///
/// # Errors
///
/// Returns a topology, listener, server or admin failure.
pub fn run_topology_until(cfg: DaemonCfg, stop_rx: MAsyncRx<mpmc::Null>) -> Result<()> {
  let plugins = builtin_plugin_set();
  run_topology_until_with_plugins(cfg, &plugins, stop_rx)
}

/// Boots the `N + 1` topology with `plugin_set` and shuts down when `stop_rx` closes or a signal hits.
///
/// # Errors
///
/// Returns a topology, listener, server or admin failure.
pub fn run_topology_until_with_plugins(
  cfg: DaemonCfg,
  plugin_set: &PluginSet,
  stop_rx: MAsyncRx<mpmc::Null>,
) -> Result<()> {
  // The cancel hub only addresses SQL worker cores; the Infra core zero owns no
  // listener and must not consume a cancel port.
  let worker_cnt = cfg.engine.worker_core_cnt.max(1);
  let admin_addr = cfg.admin_listen;
  let (hub, port_li) = CancelHub::new(worker_cnt);
  let (src_tx, src_rx) = mpmc::bounded_async::<CatalogInvalidation>(64);
  let (stat_tx, stat_rx) =
    mpmc::bounded_async::<CoreStatReport>(worker_cnt.saturating_mul(16).max(16));
  let (slot_tx, slot_rx) = slot_coordinator_channel(4096);
  let engine_cfg = cfg.engine.clone();
  let infra_stop_rx = stop_rx.clone();
  let boot_li = anydb::run_topology_with_plugins(
    engine_cfg,
    plugin_set,
    &infra_stop_rx,
    &src_rx,
    move |idx, engine, inv| {
      let worker_cfg = cfg.clone();
      let hub = hub.clone();
      let port_opt = idx.checked_sub(1).and_then(|pos| port_li.get(pos)).cloned();
      let src_tx = src_tx.clone();
      let stat_tx = stat_tx.clone();
      let stat_rx = stat_rx.clone();
      let slot_tx = slot_tx.clone();
      let slot_rx = slot_rx.clone();
      let worker_stop_rx = stop_rx.clone();
      async move {
        let Some(port) = port_opt else {
          return Err(format!("invalid SQL worker core index {idx}"));
        };
        engine.set_invalidation_tx(src_tx);
        if worker_cfg.engine.is_mock() {
          let _ = engine
            .seed(
              DEFAULT_TENANT,
              DEFAULT_DATABASE,
              DEFAULT_ROLE,
              worker_cfg.engine.default_tenant_timeout,
            )
            .await
            .map_err(|err| err.to_string())?;
          seed_mock_password(&engine)
            .await
            .map_err(|err| err.to_string())?;
        }
        // The listener configuration owns per-core TLS state, so it is built on
        // the core that will drive the acceptor instead of being shared.
        let net = net_cfg(&worker_cfg).map_err(|err| err.to_string())?;
        let tls = tls_listener_cfg(&worker_cfg).map_err(|err| err.to_string())?;
        let stop = Shutdown::new();
        if !stop.arm() {
          log::warn!("anydbd: core {idx} could not arm the shutdown signal");
        }
        let slot_stop_rx = worker_stop_rx.clone();
        let external_stop = stop.clone();
        spawn_local(async move {
          let _ = worker_stop_rx.recv().await;
          external_stop.trigger();
        });
        let stat_li: Rc<RefCell<Vec<ServerStat>>> = Rc::new(RefCell::new(Vec::new()));
        let shared_auth = auth_of(&engine)
          .with_slot_tx(slot_tx)
          .with_slot_stop(slot_stop_rx);
        let coord_done_close = if idx == 1 {
          let (done_close, done_rx) = mpmc::null_async();
          spawn_local(run_slot_coordinator_until(slot_rx, done_rx));
          let snapshot = Rc::new(RefCell::new(MetricsSnapshot {
            node_id: 1,
            infra_core_cnt: 1,
            worker_core_cnt: worker_cnt,
            default_tenant_timeout_ms: {
              let ms = worker_cfg.engine.default_tenant_timeout.statement_ms;
              (ms != 0).then_some(ms)
            },
            ..MetricsSnapshot::default()
          }));
          spawn_local(admin::serve_with_report(
            admin_addr,
            snapshot,
            Rc::clone(&engine.metrics),
            Rc::clone(&stat_li),
            Some(stat_rx),
            stop.clone(),
          ));
          Some(done_close)
        } else {
          drop(stat_rx);
          drop(slot_rx);
          None
        };
        let report_engine = Rc::clone(&engine);
        let report_stat = Rc::clone(&stat_li);
        let report_stop = stop.clone();
        spawn_local(async move {
          loop {
            let sample = CoreStatReport::from_worker(
              idx,
              !report_stop.hit(),
              &report_engine.metrics,
              &report_stat.borrow(),
            );
            let _ = stat_tx.try_send(sample);
            if report_stop.hit() {
              break;
            }
            if matches!(
              select(sleep(CORE_STAT_INTERVAL), report_stop.wait()).await,
              Either::Right(())
            ) {
              let final_sample = CoreStatReport::from_worker(
                idx,
                false,
                &report_engine.metrics,
                &report_stat.borrow(),
              );
              let _ = stat_tx.try_send(final_sample);
              break;
            }
          }
        });
        let cancel = CancelCfg {
          hub,
          port,
          core: idx - 1,
        };
        let res = serve_worker(WorkerCtx {
          cfg: worker_cfg,
          engine,
          auth: shared_auth,
          net_cfg: net,
          tls_cfg: tls,
          cancel,
          stop,
          stat_li,
          inv: Some(inv),
          is_first: idx == 1,
        })
        .await
        .map_err(|err| err.to_string());
        drop(coord_done_close);
        res
      }
    },
  )
  .map_err(|err| Error::Server(err.to_string()))?;
  log::info!("anydbd: topology booted on {} cores", boot_li.len());
  Ok(())
}

/// Serves PostgreSQL and the admin endpoint until `stop` becomes hit with default built-in plugins.
///
/// # Errors
///
/// Returns the first listener or server failure.
pub async fn serve(cfg: DaemonCfg, stop: Shutdown) -> Result<()> {
  let plugins = builtin_plugin_set();
  serve_with_plugins(cfg, plugins, stop).await
}

/// Serves PostgreSQL and the admin endpoint applying `plugin_set` until `stop` hits.
///
/// # Errors
///
/// Returns the first listener or server failure.
pub async fn serve_with_plugins(
  cfg: DaemonCfg,
  plugin_set: PluginSet,
  stop: Shutdown,
) -> Result<()> {
  let instance = AnyDbInstance::builder(cfg.engine.clone())
    .with_plugin_set(plugin_set)
    .build()
    .await?;
  let engine = instance.engine_handle();
  seed_mock_password(&engine).await?;
  let metrics = Rc::clone(&engine.metrics);
  let net_cfg = net_cfg(&cfg)?;
  let tls_cfg = tls_listener_cfg(&cfg)?;
  let worker_cnt = instance.worker_core_cnt().max(1);

  let snapshot = Rc::new(RefCell::new(MetricsSnapshot {
    node_id: 1,
    infra_core_cnt: usize::from(instance.core_cnt() > instance.worker_core_cnt()),
    worker_core_cnt: instance.worker_core_cnt(),
    default_tenant_timeout_ms: {
      let ms = cfg.engine.default_tenant_timeout.statement_ms;
      (ms != 0).then_some(ms)
    },
    ..MetricsSnapshot::default()
  }));
  let stat_li: Rc<RefCell<Vec<ServerStat>>> = Rc::new(RefCell::new(Vec::new()));
  spawn_local(admin::serve(
    cfg.admin_listen,
    Rc::clone(&snapshot),
    Rc::clone(&metrics),
    Rc::clone(&stat_li),
    stop.clone(),
  ));

  let instance = Rc::new(AsyncMutex::new(Some(instance)));
  let tick_inst = Rc::clone(&instance);
  let tick_stop = stop.clone();
  let tick_handle = spawn_local(async move {
    while !tick_stop.hit() {
      sleep(Duration::from_millis(200)).await;
      if tick_stop.hit() {
        break;
      }
      let mut guard = tick_inst.lock().await;
      if let Some(inst) = guard.as_mut()
        && let Err(err) = inst.infra_tick().await
      {
        log::debug!("anydbd: infra_tick failed: {err}");
      }
    }
  });

  let shared_auth = auth_of(&engine);
  let (hub, port_li) = CancelHub::new(worker_cnt);
  let mut handle_li = Vec::with_capacity(worker_cnt);
  for (idx, port) in port_li.into_iter().enumerate() {
    let worker_cfg = cfg.clone();
    let worker_engine = Rc::clone(&engine);
    let worker_auth = shared_auth.clone_shared();
    let plain_cfg = net_cfg.clone();
    let opt_tls = tls_cfg.clone();
    let worker_stop = stop.clone();
    let worker_stat = Rc::clone(&stat_li);
    let cancel = CancelCfg {
      hub: hub.clone(),
      port,
      core: idx,
    };
    handle_li.push(spawn_local(async move {
      serve_worker(WorkerCtx {
        cfg: worker_cfg,
        engine: worker_engine,
        auth: worker_auth,
        net_cfg: plain_cfg,
        tls_cfg: opt_tls,
        cancel,
        stop: worker_stop,
        stat_li: worker_stat,
        inv: None,
        is_first: idx == 0,
      })
      .await
    }));
  }

  // Give in-flight sessions up to the configured grace period before the
  // daemon gives up on a core. `Server::run` closes every idle connection and
  // signals active ones as soon as `stop` latches.
  let drain = async {
    for handle in handle_li {
      if let Err(err) = handle.await {
        log::debug!("anydbd: worker core stopped with {err:?}");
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
  Ok(())
}

/// Everything one SQL worker core needs to bind and serve.
struct WorkerCtx {
  cfg: DaemonCfg,
  engine: Rc<EngineCtx>,
  auth: EmbedAuthLookup,
  net_cfg: NetCfg,
  tls_cfg: Option<(NetCfg, ServerCfg)>,
  cancel: CancelCfg,
  stop: Shutdown,
  /// Per-core connection counters shared with the admin endpoint.
  stat_li: Rc<RefCell<Vec<ServerStat>>>,
  inv: Option<InvalidationRx>,
  is_first: bool,
}

/// Serves one SQL worker core's listeners.
async fn serve_worker(ctx: WorkerCtx) -> Result<()> {
  let WorkerCtx {
    cfg,
    engine,
    auth,
    net_cfg,
    tls_cfg,
    cancel,
    stop,
    stat_li,
    inv,
    is_first,
  } = ctx;
  let core = current_net_core();
  let mut handle_li = Vec::new();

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

  let listener = Listener::bind_tcp(core.clone(), cfg.plain_listen, net_cfg)
    .map_err(|err| Error::Server(format!("postgres listener bind failed: {err}")))?;
  let mut server = TikvServer::new(server_cfg(&cfg), auth.clone_shared(), Some(cancel.clone()))
    .map_err(|err| Error::Server(err.to_string()))?;
  stat_li.borrow_mut().push(server.stat());
  let mut opener = TikvOpener::new(Rc::clone(&engine));
  let plain_stop = stop.clone();
  handle_li.push(spawn_local(async move {
    server
      .run(listener, plain_stop, &mut opener)
      .await
      .map_err(|err| Error::Server(err.to_string()))
  }));

  if let Some((tls_net, tls_server_cfg)) = tls_cfg
    && let Some(addr) = cfg.tls_listen
  {
    let tls_listener = Listener::bind_tcp(core, addr, tls_net)
      .map_err(|err| Error::Server(format!("TLS listener bind failed: {err}")))?;
    let mut tls_server = TikvServer::new(
      ServerCfg {
        tls_mode: TlsMode::Require,
        ..tls_server_cfg
      },
      auth.clone_shared(),
      Some(cancel.clone()),
    )
    .map_err(|err| Error::Server(err.to_string()))?;
    stat_li.borrow_mut().push(tls_server.stat());
    let mut tls_opener = TikvOpener::new(Rc::clone(&engine));
    let tls_stop = stop.clone();
    handle_li.push(spawn_local(async move {
      tls_server
        .run(tls_listener, tls_stop, &mut tls_opener)
        .await
        .map_err(|err| Error::Server(err.to_string()))
    }));
  }

  if is_first && let Some(path) = cfg.uds_path() {
    let uds_engine = Rc::clone(&engine);
    let uds_auth = auth.clone_shared();
    let uds_cfg = cfg.clone();
    let uds_stop = stop.clone();
    let uds_stat = Rc::clone(&stat_li);
    handle_li.push(spawn_local(async move {
      serve_uds(uds_cfg, uds_engine, uds_auth, path, uds_stop, uds_stat)
        .await
        .map_err(|err| Error::Server(err.to_string()))
    }));
  }

  for handle in handle_li {
    handle
      .await
      .map_err(|err| Error::Server(err.to_string()))??;
  }
  engine.stop_all_subscription();
  Ok(())
}

/// Serves the optional PostgreSQL Unix socket on its own server instance.
async fn serve_uds(
  cfg: DaemonCfg,
  engine: Rc<EngineCtx>,
  auth: EmbedAuthLookup,
  path: PathBuf,
  stop: Shutdown,
  stat_li: Rc<RefCell<Vec<ServerStat>>>,
) -> Result<()> {
  let core = current_net_core();
  let net_cfg = server_cfg(&cfg).listener_cfg(NetCfg::default());
  let listener = Listener::bind_uds(core, path, net_cfg)
    .map_err(|err| Error::Server(format!("local socket bind failed: {err}")))?;
  let mut server =
    TikvServer::new(server_cfg(&cfg), auth, None).map_err(|err| Error::Server(err.to_string()))?;
  stat_li.borrow_mut().push(server.stat());
  let mut opener = TikvOpener::new(engine);
  server
    .run(listener, stop, &mut opener)
    .await
    .map_err(|err| Error::Server(err.to_string()))
}

/// Builds one core's login resolver from the shared engine catalog.
fn auth_of(engine: &Rc<EngineCtx>) -> EmbedAuthLookup {
  EmbedAuthLookup::new(
    Rc::clone(&engine.catalog),
    Rc::clone(&engine.dir),
    Some(DEFAULT_TENANT),
  )
  .with_engine(Rc::clone(engine))
}

/// Builds the session-server policy from the daemon configuration.
fn server_cfg(cfg: &DaemonCfg) -> ServerCfg {
  ServerCfg {
    tls_mode: cfg.engine.tls_mode,
    shutdown_grace: Duration::from_millis(cfg.shutdown_grace_ms.max(1)),
    ..ServerCfg::default()
  }
}

/// Builds the transport configuration and installs the TLS acceptor, if any.
fn net_cfg(cfg: &DaemonCfg) -> Result<NetCfg> {
  let mut net = server_cfg(cfg).listener_cfg(NetCfg::default());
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
    net.tls = Some(
      TlsAcceptorSlot::new(source)
        .map_err(|err| Error::Server(format!("TLS acceptor failed: {err}")))?,
    );
  }
  Ok(net)
}

/// Builds the dedicated TLS listener configuration when one is requested.
fn tls_listener_cfg(cfg: &DaemonCfg) -> Result<Option<(NetCfg, ServerCfg)>> {
  if cfg.tls_listen.is_none() {
    return Ok(None);
  }
  let mut net = net_cfg(cfg)?;
  net.tls_mode = TlsMode::Require;
  if net.tls.is_none() {
    return Err(Error::Server(String::from(
      "tls_listen requires tls_cert and tls_key",
    )));
  }
  let server = ServerCfg {
    tls_mode: TlsMode::Require,
    ..server_cfg(cfg)
  };
  Ok(Some((net, server)))
}
