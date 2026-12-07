//! Per-core daemon assembly: PostgreSQL listeners, admin endpoint and drain.
//!
//! One daemon process runs one dedicated Infra core plus `worker_core_cnt` SQL
//! worker cores. Every worker owns an `SO_REUSEPORT` PostgreSQL listener, a
//! cancel inbox of its own and a per-worker session opener, so a connection
//! stays on the core that accepted it.

use core::{cell::RefCell, pin::pin, time::Duration};
use std::{env::var, net::SocketAddr, path::PathBuf, rc::Rc, time::Instant};

use anydb::{
  AnyDbInstance, EmbedReplBackend, EmbedSqlSession, EngineCtx, PgTenantAuth,
  cluster::EmbedClusterHook,
  instance::{
    DEFAULT_DATABASE, DEFAULT_ROLE, DEFAULT_TENANT, DEFAULT_TEST_DATABASE, InvalidationRx,
  },
};
use anydb_base::{EngineKind, TimeoutBudget, now_ms};
use anydb_catalog::CatalogInvalidation;
use anydb_engine_spi::SessionIdentity;
use anydb_net::{
  CancelHub, CancelPort, CancelRegistry, CoreStat as ServerStat, Shutdown, TlsAcceptorSlot,
  TlsMode, TlsSource,
};
use anydb_pg_net::{Listener, NetCfg};
use anydb_pg_proto::{PgResult, ServerSecret};
use anydb_pg_repl::{PgReplService, ReplConfig};
use anydb_pg_server::{CancelCfg, Server, ServerCfg, SessionOpenSpi};
use anydb_plugin_spi::PluginSet;
use anydb_tenant::LEASE_RENEW_MARGIN_MS;
use anydb_usage::{UsageReceiver, UsageRollup, channel_pair};
use hio::{
  Either,
  chan::{MAsyncRx, MAsyncTx, mpmc, oneshot},
  net::current_net_core,
  select, spawn_local,
  sync::{AbortSource, Mutex as AsyncMutex},
  time::{sleep, timeout},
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
/// Interval between in-memory usage bucket prunes.
const USAGE_PRUNE_INTERVAL: Duration = Duration::from_secs(60);
/// Milliseconds in one hour.
const HOUR_MS: u64 = 3_600_000;
/// Milliseconds in one day.
const DAY_MS: u64 = 86_400_000;
/// Direct TLS ALPN identifier mandated by PostgreSQL 17 and later.
const POSTGRES_ALPN: &[u8] = b"postgresql";
const LEASE_RENEW_STEP: Duration = Duration::from_millis(LEASE_RENEW_MARGIN_MS / 2);

async fn seed_mock_password(engine: &EngineCtx) -> Result<()> {
  let Some(tenant_id) = engine.dir.borrow().tenant(DEFAULT_TENANT) else {
    return Ok(());
  };
  let Some(mut role) = engine
    .catalog
    .get_role_by_name(tenant_id, DEFAULT_ROLE, TimeoutBudget::empty())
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
    .alter_role(&role)
    .await
    .map_err(|err| Error::Server(err.to_string()))?;
  Ok(())
}

/// Concrete session server of one SQL worker core.
type TikvServer = Server<EmbedSqlSession, PgReplService<EmbedReplBackend>, PgTenantAuth>;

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

  async fn open_session(
    &mut self,
    auth: &SessionIdentity,
    bypass_rls: bool,
  ) -> PgResult<Self::Session> {
    Ok(EmbedSqlSession::new(Rc::clone(&self.engine), auth.clone()).with_bypass_rls(bypass_rls))
  }

  async fn open_repl(&mut self, auth: &SessionIdentity) -> PgResult<Self::Repl> {
    let backend = self
      .engine
      .repl_backend(auth.tenant_id.get(), auth.db_id.get())
      .with_idle_poll(Duration::from_millis(10));
    let cfg = ReplConfig::new(auth.tenant_id, auth.db_id, auth.db_name.as_str());
    Ok(PgReplService::new(backend, cfg))
  }
}

/// Cancel port layout of one SQL worker core.
#[derive(Clone)]
struct WorkerCancel {
  /// Plaintext listener inbox.
  plain: Option<CancelCfg>,
  /// Dedicated TLS listener inbox.
  tls: Option<CancelCfg>,
  /// Local socket inbox.
  uds: Option<CancelCfg>,
  /// Shared router installed on every listener of this core.
  hub: Option<CancelHub>,
}

/// Number of dedicated cancel inboxes one worker core needs.
fn worker_server_cnt(pg_enabled: bool, tls_enabled: bool, uds_enabled: bool) -> usize {
  if pg_enabled {
    1 + usize::from(tls_enabled) + usize::from(uds_enabled)
  } else {
    0
  }
}

/// Cancel-inbox layout of the whole topology.
#[derive(Clone)]
struct CancelPlan {
  /// Shared router installed on every PostgreSQL listener.
  hub: CancelHub,
  /// One inbox per listener instance.
  port_li: Vec<CancelPort>,
  /// Configured worker core count.
  worker_cnt: usize,
  /// Whether PostgreSQL listeners are enabled.
  pg_enabled: bool,
  /// Whether a dedicated TLS listener exists.
  tls_enabled: bool,
  /// Whether the first worker owns a local socket.
  uds_enabled: bool,
}

impl CancelPlan {
  /// Assigns non-overlapping cancel inboxes to one worker's listeners.
  fn for_worker(&self, local: usize) -> WorkerCancel {
    if !self.pg_enabled {
      return WorkerCancel {
        plain: None,
        tls: None,
        uds: None,
        hub: None,
      };
    }
    let plain = self.port_li.get(local).cloned().map(|port| CancelCfg {
      hub: self.hub.clone(),
      port,
      core: local,
    });
    let tls = self
      .tls_enabled
      .then(|| self.port_li.get(self.worker_cnt + local).cloned())
      .flatten()
      .map(|port| CancelCfg {
        hub: self.hub.clone(),
        port,
        core: self.worker_cnt + local,
      });
    let uds_index = self.worker_cnt * (1 + usize::from(self.tls_enabled));
    let uds = self
      .uds_enabled
      .then(|| self.port_li.get(uds_index).cloned())
      .flatten()
      .map(|port| CancelCfg {
        hub: self.hub.clone(),
        port,
        core: uds_index,
      });
    WorkerCancel {
      plain,
      tls,
      uds,
      hub: Some(self.hub.clone()),
    }
  }
}

/// Everything one SQL worker core needs to bind and serve.
struct WorkerCtx {
  cfg: DaemonCfg,
  engine: Rc<EngineCtx>,
  auth: PgTenantAuth,
  net_cfg: Option<NetCfg>,
  tls_cfg: Option<(NetCfg, ServerCfg)>,
  cancel: WorkerCancel,
  /// Cancel registry shared by every listener bound to `engine`.
  registry: CancelRegistry,
  /// Whether this worker owns the notification pipeline of `engine`.
  notify: bool,
  stop: Shutdown,
  /// Per-core connection counters shared with the admin endpoint.
  stat_li: Rc<RefCell<Vec<ServerStat>>>,
  /// Cross-core invalidation feed of this worker.
  inv: Option<InvalidationRx>,
  /// First worker core owns the local socket and the admin endpoint.
  is_first: bool,
}

/// Boots the `N + 1` topology applying `plugin_set` and shuts down when `stop_rx` closes or a signal hits.
///
/// Core zero owns the Infra/CDC/GC loop through
/// [`anydb::run_topology`]; every SQL worker binds its own `SO_REUSEPORT`
/// listener plus the placeholder listeners of the other enabled engines.
///
/// # Errors
///
/// Returns a topology, listener, server or admin failure.
pub(crate) fn topology_until_with_plugin_set(
  cfg: DaemonCfg,
  plugin_set: &PluginSet,
  stop_rx: MAsyncRx<mpmc::Null>,
) -> Result<()> {
  let worker_cnt = cfg.engine.worker_core_cnt.max(1);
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
  let plan = CancelPlan {
    hub,
    port_li,
    worker_cnt,
    pg_enabled,
    tls_enabled,
    uds_enabled,
  };
  // One stop bus per worker: a failure on any core wakes every sibling without
  // registering a signal watch on each of them.
  let mut stop_tx_li = Vec::with_capacity(worker_cnt);
  let mut stop_rx_li = Vec::with_capacity(worker_cnt);
  for _ in 0..worker_cnt {
    let (tx, rx) = mpmc::bounded_async::<()>(1);
    stop_tx_li.push(tx);
    stop_rx_li.push(rx);
  }
  let stop_tx_share = stop_tx_li.clone();
  let (src_tx, src_rx) = mpmc::bounded_async::<CatalogInvalidation>(64);
  let (stat_tx, stat_rx) =
    mpmc::bounded_async::<CoreStatReport>(worker_cnt.saturating_mul(16).max(16));
  let (usage_sender, usage_receiver) = channel_pair(4096);
  let (usage_recv_tx, usage_recv_rx) = mpmc::bounded_async::<UsageReceiver>(1);
  let _ = usage_recv_tx.try_send(usage_receiver);
  let engine_cfg = cfg.engine.clone();
  let infra_stop_rx = stop_rx.clone();
  let boot_li = anydb::run_topology_with_plugin_set_and_usage(
    engine_cfg,
    plugin_set,
    &infra_stop_rx,
    &src_rx,
    Some(usage_sender),
    move |idx, engine, inv| {
      let worker_cfg = cfg.clone();
      let plan = plan.clone();
      let src_tx = src_tx.clone();
      let stat_tx = stat_tx.clone();
      let stat_rx = stat_rx.clone();
      let usage_recv_rx = usage_recv_rx.clone();
      let external_rx = stop_rx.clone();
      let my_stop_rx = stop_rx_li.get(idx.saturating_sub(1)).cloned();
      let stop_tx_li = stop_tx_share.clone();
      async move {
        let stop = Shutdown::new();
        if idx == 1 {
          let tx_li = stop_tx_li.clone();
          spawn_local(async move {
            let signal = Shutdown::new();
            if !signal.arm() {
              log::warn!("anydbd: core {idx} could not arm the shutdown signal");
            }
            signal.wait().await;
            for tx in &tx_li {
              let _ = tx.try_send(());
            }
          });
        }
        let local_stop = stop.clone();
        let mut internal = my_stop_rx;
        let external = external_rx;
        spawn_local(async move {
          select(
            async {
              if let Some(rx) = internal.as_mut() {
                let _ = rx.recv().await;
              }
            },
            async {
              let _ = external.recv().await;
            },
          )
          .await;
          local_stop.trigger();
        });
        // Only the first SQL worker owns the admin endpoint, so only that core
        // consumes the single-slot usage receiver.
        let usage_receiver = if idx == 1 {
          usage_recv_rx.try_recv().ok()
        } else {
          None
        };
        let result = match idx.checked_sub(1) {
          Some(local) => {
            async move {
              engine.set_invalidation_tx(src_tx);
              if worker_cfg.engine.is_mock() {
                let (tenant, _, role) = engine
                  .seed(
                    DEFAULT_TENANT,
                    DEFAULT_DATABASE,
                    DEFAULT_ROLE,
                    worker_cfg.engine.default_tenant_timeout,
                  )
                  .await
                  .map_err(|err| Error::Server(err.to_string()))?;
                // SQLancer's Postgres provider always enters through `/test`
                // before creating its per-run `databaseN`.
                engine
                  .ensure_database(tenant.tenant_id, DEFAULT_TEST_DATABASE, role.role_id)
                  .await
                  .map_err(|err| Error::Server(err.to_string()))?;
                seed_mock_password(&engine).await?;
              }
              let cancel = plan.for_worker(local);
              // One engine context per worker core, so every listener of this
              // core shares its cancel registry and its notification pipeline.
              let registry = CancelRegistry::new().map_err(|err| Error::Server(err.to_string()))?;
              // Let cluster listeners decode wire pids allocated by this
              // node's cancel hub.
              engine.set_pid_route_core_cnt(plan.hub.core_cnt());
              // Sibling cores share the node id but are distinct engines, so
              // the notice echo of one core is not suppressed on another.
              engine.set_core_id(local);
              let (net, tls) = if pg_enabled {
                let net = net_cfg(&worker_cfg, engine.node_id)?;
                let tls = tls_listener_cfg(&worker_cfg, &net, engine.node_id)?;
                (Some(net), tls)
              } else {
                (None, None)
              };
              let auth = auth_of(&engine, u32::try_from(idx).unwrap_or(0))?;
              spawn_lease_renew_task(auth.clone(), &stop);
              let stat_li = Rc::new(RefCell::new(Vec::new()));
              let mut admin_error = None;
              if local == 0 {
                let receiver = usage_receiver.ok_or_else(|| {
                  Error::Server(String::from(
                    "usage receiver was not routed to the first SQL worker",
                  ))
                })?;
                let usage_rollup = spawn_usage_rollup_task(&worker_cfg, receiver, &stop);
                let error = Rc::new(RefCell::new(None));
                spawn_admin(AdminCtx {
                  admin_addr: worker_cfg.admin_listen,
                  snapshot: admin_snapshot(&worker_cfg, &engine, 1, worker_cnt),
                  engine: Rc::clone(&engine),
                  stat_li: Rc::clone(&stat_li),
                  report_rx: stat_rx,
                  usage_rollup,
                  stop: stop.clone(),
                  error: Rc::clone(&error),
                });
                admin_error = Some(error);
              } else {
                drop(stat_rx);
              }
              spawn_stat_reporter(local + 1, &engine, &stat_li, stat_tx, &stop);
              let result = serve_worker(WorkerCtx {
                cfg: worker_cfg,
                engine,
                auth,
                net_cfg: net,
                tls_cfg: tls,
                cancel,
                registry,
                // Each worker core owns a distinct engine context here.
                notify: true,
                stop: stop.clone(),
                stat_li,
                inv: Some(inv),
                is_first: local == 0,
              })
              .await;
              let admin_failure = admin_error.and_then(|slot| slot.borrow_mut().take());
              match (result, admin_failure) {
                (Err(err), _) => Err(err),
                (Ok(()), Some(err)) => Err(err),
                (Ok(()), None) => Ok(()),
              }
            }
            .await
          }
          None => Err(Error::Server(String::from("invalid SQL worker core index"))),
        };
        if result.is_err() {
          for tx in &stop_tx_li {
            let _ = tx.try_send(());
          }
        }
        result.map_err(|err| err.to_string())
      }
    },
  )
  .map_err(|err| Error::Server(err.to_string()))?;
  log::info!("anydbd: topology booted on {} cores", boot_li.len());
  Ok(())
}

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
  if cfg.engine.is_mock() {
    seed_mock_password(&engine).await?;
  }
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
  let plan = CancelPlan {
    hub,
    port_li,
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
    if let Err(err) = admin::serve_with_usage(
      cfg.admin_listen,
      Rc::clone(&snapshot),
      Rc::clone(&admin_engine.metric),
      admin_stat,
      usage_rollup,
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
    let worker_cfg = cfg.clone();
    let worker_engine = Rc::clone(&engine);
    let worker_registry = registry.clone();
    let worker_stop = stop.clone();
    let worker_stat = Rc::clone(&stat_li);
    let worker_failure = Rc::clone(&failure);
    let worker_net = net.clone();
    let worker_tls = tls_cfg.clone();
    handle_li.push(spawn_local(async move {
      let result = match auth_of(&worker_engine, u32::try_from(local).unwrap_or(0)) {
        Ok(auth) => {
          spawn_lease_renew_task(auth.clone(), &worker_stop);
          serve_worker(WorkerCtx {
            cfg: worker_cfg,
            engine: worker_engine,
            auth,
            net_cfg: worker_net,
            tls_cfg: worker_tls,
            cancel,
            registry: worker_registry,
            // All workers share one engine, so only the first owns the pipeline.
            notify: local == 0,
            stop: worker_stop.clone(),
            stat_li: worker_stat,
            inv: None,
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

/// Spawns the usage forwarding and retention tasks of the first worker core.
///
/// Returns the live rollup shared with the admin endpoint.
fn spawn_usage_rollup_task(
  cfg: &DaemonCfg,
  mut usage_rx: UsageReceiver,
  stop: &Shutdown,
) -> Rc<RefCell<UsageRollup>> {
  let usage_rollup = Rc::new(RefCell::new(UsageRollup::new()));
  let forward_rollup = Rc::clone(&usage_rollup);
  let abort_src = AbortSource::new();
  let abort_tok = abort_src.token();
  let cancel_stop = stop.clone();
  spawn_local(async move {
    cancel_stop.wait().await;
    abort_src.abort();
  });
  spawn_local(async move {
    loop {
      match usage_rx.recv(TimeoutBudget::empty(), &abort_tok).await {
        Ok(Some(slice)) => {
          forward_rollup.borrow_mut().ingest(slice);
        }
        Ok(None) => {}
        Err(_) => break,
      }
    }
  });
  let prune_rollup = Rc::clone(&usage_rollup);
  let prune_stop = stop.clone();
  let hourly_day = u64::from(cfg.engine.usage_hourly_retention_day);
  let daily_month = u64::from(cfg.engine.usage_daily_retention_month);
  spawn_local(async move {
    loop {
      match select(sleep(USAGE_PRUNE_INTERVAL), prune_stop.wait()).await {
        Either::Right(()) => break,
        Either::Left(()) => {
          let now = now_ms();
          let min_hour = (now / HOUR_MS).saturating_sub(hourly_day.saturating_mul(24));
          let min_day = (now / DAY_MS).saturating_sub(daily_month.saturating_mul(30));
          prune_rollup.borrow_mut().prune_before(min_hour, min_day);
        }
      }
    }
  });
  usage_rollup
}

/// Builds the admin metrics snapshot of one topology.
fn admin_snapshot(
  cfg: &DaemonCfg,
  engine: &Rc<EngineCtx>,
  infra_core_cnt: usize,
  worker_core_cnt: usize,
) -> Rc<RefCell<MetricsSnapshot>> {
  Rc::new(RefCell::new(MetricsSnapshot {
    node_id: engine.node_id,
    infra_core_cnt,
    worker_core_cnt,
    default_tenant_timeout_ms: {
      let ms = cfg.engine.default_tenant_timeout.statement_ms;
      (ms != 0).then_some(ms)
    },
    ..MetricsSnapshot::default()
  }))
}

/// Inputs of the per-topology admin task.
struct AdminCtx {
  /// Admin listener address.
  admin_addr: SocketAddr,
  /// Metrics snapshot of the topology.
  snapshot: Rc<RefCell<MetricsSnapshot>>,
  /// Engine of the first worker core.
  engine: Rc<EngineCtx>,
  /// Per-core connection counters.
  stat_li: Rc<RefCell<Vec<ServerStat>>>,
  /// Cross-core stat reports.
  report_rx: MAsyncRx<mpmc::Ring<CoreStatReport>>,
  /// Live usage rollup served by `/v1/usage` and `/metrics`.
  usage_rollup: Rc<RefCell<UsageRollup>>,
  /// Shutdown latch shared with the workers.
  stop: Shutdown,
  /// First fatal admin failure, observed by the owning worker.
  error: Rc<RefCell<Option<Error>>>,
}

/// Spawns the admin endpoint and records its first fatal failure.
fn spawn_admin(ctx: AdminCtx) {
  spawn_local(async move {
    if let Err(err) = admin::serve_with_report_and_usage(
      ctx.admin_addr,
      admin::AdminState::new(
        ctx.snapshot,
        Rc::clone(&ctx.engine.metric),
        ctx.stat_li,
        Some(ctx.report_rx),
        Some(ctx.usage_rollup),
      ),
      ctx.stop.clone(),
    )
    .await
    {
      {
        let mut slot = ctx.error.borrow_mut();
        if slot.is_none() {
          *slot = Some(err);
        }
      }
      ctx.stop.trigger();
    }
  });
}

/// Spawns the periodic per-core stat reporter.
fn spawn_stat_reporter(
  worker_idx: usize,
  engine: &Rc<EngineCtx>,
  stat_li: &Rc<RefCell<Vec<ServerStat>>>,
  stat_tx: MAsyncTx<mpmc::Ring<CoreStatReport>>,
  stop: &Shutdown,
) {
  let report_engine = Rc::clone(engine);
  let report_stat = Rc::clone(stat_li);
  let report_stop = stop.clone();
  spawn_local(async move {
    loop {
      let sample = CoreStatReport::from_worker(
        worker_idx,
        !report_stop.hit(),
        &report_engine.metric,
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
          worker_idx,
          false,
          &report_engine.metric,
          &report_stat.borrow(),
        );
        let _ = stat_tx.try_send(final_sample);
        break;
      }
    }
  });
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
    registry,
    notify,
    stop,
    stat_li,
    inv,
    is_first,
  } = ctx;
  let core = current_net_core();
  let mut handle_li = Vec::new();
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

  // Every other enabled engine shares this worker core's event loop.
  match super::generic::spawn_module_listener_li(&cfg, &stop) {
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
  engine.stop_all_subscription();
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
fn auth_of(engine: &Rc<EngineCtx>, core_id: u32) -> Result<PgTenantAuth> {
  PgTenantAuth::new(Rc::clone(engine), core_id, Some(DEFAULT_TENANT))
    .map_err(|err| Error::Server(err.to_string()))
}

/// Renews the durable connection slices of one core until `stop` latches.
fn spawn_lease_renew_task(auth: PgTenantAuth, stop: &Shutdown) {
  let abort_src = AbortSource::new();
  let abort_tok = abort_src.token();
  let renew_stop = stop.clone();
  spawn_local(async move {
    select(
      async {
        loop {
          sleep(LEASE_RENEW_STEP).await;
          if auth.active_lease_cnt() == 0 {
            continue;
          }
          let budget = TimeoutBudget::new(Some(Instant::now() + LEASE_RENEW_STEP), None, None);
          if let Err(err) = auth.renew_active_lease_li(budget, &abort_tok).await {
            log::debug!("anydbd: connection lease renewal failed: {err}");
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
fn net_cfg(cfg: &DaemonCfg, node_id: u32) -> Result<NetCfg> {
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
fn tls_listener_cfg(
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
