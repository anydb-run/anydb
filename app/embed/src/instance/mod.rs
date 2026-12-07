//! Per-process engine instance and the `N + 1` core topology.

mod cdc;
mod session;
mod topology;

use core::{cell::RefCell, mem::take};
use std::{path::PathBuf, rc::Rc, time::Duration};

use anydb_base::{EngineKind, LeaseOwnerId, TimeoutBudget, Tso, UsageSlice};
use anydb_catalog::{CatalogInvalidation, DatabaseMeta, RoleMeta, TenantMeta};
use anydb_cdc::{
  ChangeWatcher, DEFAULT_PENDING_CAP, InvalidationKey, WatchEvent, WatchRouter, WatchWorker,
};
use anydb_ddl::{GcAdvance, GcQueue, GcRun, Result as DdlResult};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq, SessionIdentity, UsageSinkSpi};
use anydb_kv::{GcCoordinator, GcPd, KvBackend, KvClient};
use anydb_pg_proto::PgResult;
use anydb_plugin_spi::PluginSet;
use anydb_usage::{TiKvUsageStore, UsageCollector, UsageRollup, UsageSink, channel_pair};
use cdc::CdcFeed;
use hio::{
  Either, IoResult, RemoteWake,
  chan::{AsyncRx, MAsyncRx, MAsyncTx, mpmc, mpsc},
  select, spawn_local,
  time::sleep,
  topo::{Placement, Topology, pin_verify, probe},
};
use hio_sync::{AbortSource, AbortToken};
pub use session::{SessionHandle, own_output};
use topology::{
  CONTROL_RING_CAP, MESH_RING_CAP, USAGE_FLUSH_TIMEOUT_MS, USAGE_RING_CAP, usage_flush_budget,
};
pub use topology::{
  CoreBoot, CoreRole, CoreSpec, InvalidationRx, run_topology, run_topology_with_plugin_set,
  run_topology_with_plugin_set_and_usage,
};

use crate::{
  advisory::ADVISORY_LOCK_TTL_MS,
  auth::{PgTenantAuth, auth_diag, session_identity},
  cluster::NODE_LEASE_TTL_MS,
  config::AnyDbConfig,
  engine::{EngineCtx, RuntimeInvalidation},
  error::{Error, Result},
  sql::util::unix_now_ms,
};

/// Tenant created for an embedded instance that starts from an empty cluster.
pub const DEFAULT_TENANT: &str = "anydb";
/// Lease TTL granted to the active GC coordinator core (in milliseconds).
pub(crate) const GC_LEASE_TTL_MS: u64 = 60_000;
/// Lease TTL passed to `GcAdvance` (`i64` milliseconds).
pub(crate) const GC_ADVANCE_TTL_MS: i64 = 60_000;
/// Minimum interval between GC lease renewal and safe-point drain ticks.
pub(crate) const GC_LEASE_RENEW_INTERVAL_MS: u64 = 20_000;
/// Database created for an embedded instance.
pub const DEFAULT_DATABASE: &str = "anydb";
/// Compatibility database expected by upstream PostgreSQL fuzz drivers.
pub const DEFAULT_TEST_DATABASE: &str = "test";
/// Login role created for an embedded instance.
pub const DEFAULT_ROLE: &str = "anydb";
/// Interval between retention prunes of the in-memory usage rollup.
pub(crate) const USAGE_PRUNE_INTERVAL_MS: u64 = 60_000;

/// Wake handle for the in-process watcher.
///
/// The embedded instance simulates worker rings on one reactor, so an
/// invalidation never parks a real executor and the wake is a no-op.
#[derive(Debug, Clone, Copy, Default)]
struct NoopWake;

impl RemoteWake for NoopWake {
  #[inline]
  fn wake(&self) -> IoResult<()> {
    Ok(())
  }
}

/// Worker request forwarded to the Infra core.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerReq {
  /// Worker core that submitted the request.
  pub worker: u32,
  /// Request family: 1 starts a subscription, 2 stops one, 3 queues GC.
  pub kind: u8,
  /// Tenant of the request.
  pub tenant_id: u64,
  /// Database of the request.
  pub db_id: u64,
  /// Monotonic request sequence of the worker.
  pub seq: u64,
}

type InfraTokenPair = (MAsyncTx<mpmc::Ring<()>>, MAsyncRx<mpmc::Ring<()>>);

/// Token ring and occupancy flag owned by the reactor thread.
struct InfraSlot {
  _token: InfraTokenPair,
  taken: bool,
}

impl InfraSlot {
  fn new() -> Self {
    let pair = mpmc::bounded_async::<()>(1);
    let _ = pair.0.try_send(());
    Self {
      _token: pair,
      taken: false,
    }
  }
}

thread_local! {
  static INFRA_SLOT: RefCell<InfraSlot> = RefCell::new(InfraSlot::new());
}

/// Releases the reactor-local singleton slot when the instance is dropped.
struct SingletonGuard;

impl SingletonGuard {
  fn acquire() -> Result<Self> {
    INFRA_SLOT.with(|slot| {
      let mut slot = slot.borrow_mut();
      if slot.taken {
        return Err(Error::DuplicateInstance);
      }
      slot.taken = true;
      Ok(Self)
    })
  }
}

impl Drop for SingletonGuard {
  fn drop(&mut self) {
    INFRA_SLOT.with(|slot| slot.borrow_mut().taken = false);
  }
}

/// Embedded engine instance owning the Infra core and the SQL worker topology.
pub struct AnyDbInstance {
  cfg: AnyDbConfig,
  core_li: Vec<CoreSpec>,
  engine: Rc<EngineCtx>,
  auth: PgTenantAuth,
  default_auth: SessionIdentity,
  default_bypass_rls: bool,
  /// Invalidation router of the Infra core.
  watch: WatchRouter<NoopWake>,
  /// One owned invalidation endpoint per virtual SQL worker.
  worker_watch_li: Vec<WatchWorker>,
  /// Number of invalidation messages the Infra core published.
  invalidation_cnt: u64,
  /// Worker sink of this instance's own usage ring.
  usage_sink: UsageSink,
  /// Collector that folds worker slices into the persistent usage rollup.
  usage_collector: UsageCollector,
  /// TiKV-backed usage store of this instance.
  usage_store: TiKvUsageStore<KvBackend>,
  /// Cross-engine usage rollup served by `/v1/usage`.
  usage_rollup: Rc<RefCell<UsageRollup>>,
  /// Cancellation source bounding each usage flush.
  usage_abort: AbortSource,
  /// Cancellation source stopping the background advisory-lease renewal.
  advisory_abort: AbortSource,
  control_tx: MAsyncTx<mpsc::Ring<WorkerReq>>,
  control_rx: AsyncRx<mpsc::Ring<WorkerReq>>,
  /// Catalog CDC feed of the Infra core.
  cdc: Option<CdcFeed>,
  /// Last commit timestamp consumed from the feed.
  cdc_checkpoint: u64,
  /// Monotonic lease epoch held by the embedded coordinator.
  gc_lease_epoch: u64,
  /// Process-unique GC lease holder nonce.
  gc_owner_id: LeaseOwnerId,
  /// Last timestamp (ms) when GC lease acquisition/drain ran.
  last_gc_ms: u64,
  /// Last timestamp (ms) when the node lease heartbeat was published.
  last_node_lease_ms: u64,
  shutdown: bool,
  _guard: SingletonGuard,
}

/// Fluent builder assembling a [`AnyDbInstance`] with Rust-as-config plugins.
pub struct AnyDbBuilder {
  cfg: AnyDbConfig,
  plugin_set: PluginSet,
}

impl AnyDbBuilder {
  /// Starts a builder configured with all feature-enabled built-in plugins and default native ABI.
  #[must_use]
  pub fn new(cfg: AnyDbConfig) -> Self {
    Self {
      cfg,
      plugin_set: anydb_plugin::builtin_plugin_set(),
    }
  }

  /// Controls whether feature-enabled built-in extensions (`pg_trgm`, `pgvector`, etc.) are included.
  #[must_use]
  pub fn with_default_builtin_li(mut self, enabled: bool) -> Self {
    if enabled {
      self.plugin_set = anydb_plugin::builtin_plugin_set();
    } else {
      let native = self.plugin_set.native_abi_enabled();
      let dir_li = self.plugin_set.native_dir_li().to_vec();
      let mut fresh = PluginSet::new().with_native_abi(native);
      for dir in dir_li {
        fresh = fresh.with_native_dir(dir);
      }
      self.plugin_set = fresh;
    }
    self
  }

  /// Registers a custom Rust [`anydb_plugin_spi::PgPlugin`] as available for `CREATE EXTENSION`.
  #[must_use]
  pub fn with_plugin<P>(mut self, plugin: P) -> Self
  where
    P: anydb_plugin_spi::PgPlugin + Clone + Send + Sync + 'static,
  {
    self.plugin_set = self.plugin_set.with_plugin(plugin);
    self
  }

  /// Registers a custom Rust plugin and automatically installs it on core boot.
  #[must_use]
  pub fn with_auto_plugin<P>(mut self, plugin: P) -> Self
  where
    P: anydb_plugin_spi::PgPlugin + Clone + Send + Sync + 'static,
  {
    self.plugin_set = self.plugin_set.with_auto_plugin(plugin);
    self
  }

  /// Registers a per-core factory for plugins holding `!Send` / `Rc` state.
  #[must_use]
  pub fn with_plugin_factory<P, F>(mut self, factory: F) -> Self
  where
    P: anydb_plugin_spi::PgPlugin + 'static,
    F: Fn() -> P + Send + Sync + 'static,
  {
    self.plugin_set = self.plugin_set.with_plugin_factory(factory);
    self
  }

  /// Registers a per-core factory whose plugin is automatically installed on core boot.
  #[must_use]
  pub fn with_auto_plugin_factory<P, F>(mut self, factory: F) -> Self
  where
    P: anydb_plugin_spi::PgPlugin + 'static,
    F: Fn() -> P + Send + Sync + 'static,
  {
    self.plugin_set = self.plugin_set.with_auto_plugin_factory(factory);
    self
  }

  /// Replaces the full [`PluginSet`] configuration.
  #[must_use]
  pub fn with_plugin_set(mut self, plugin_set: PluginSet) -> Self {
    self.plugin_set = plugin_set;
    self
  }

  /// Enables or disables native PG 19 `.control`/`.so` discovery when `pg_abi` is compiled in.
  #[must_use]
  pub fn with_native_abi(mut self, enabled: bool) -> Self {
    self.plugin_set = self.plugin_set.with_native_abi(enabled);
    self
  }

  /// Adds a search directory containing native `.control`, `--ver.sql`, and `.so` artifacts.
  #[must_use]
  pub fn with_native_dir(mut self, dir: impl Into<PathBuf>) -> Self {
    self.plugin_set = self.plugin_set.with_native_dir(dir);
    self
  }

  /// Boots the [`AnyDbInstance`] with the configured plugins and native ABI directories.
  ///
  /// # Errors
  ///
  /// Returns a configuration, topology, catalog, plugin or watcher failure.
  pub async fn build(self) -> Result<AnyDbInstance> {
    AnyDbInstance::build_with_plugin_set(self.cfg, &self.plugin_set).await
  }
}

impl AnyDbInstance {
  /// Starts a fluent builder for customizing plugins and native C-ABI search paths.
  #[must_use]
  pub fn builder(cfg: AnyDbConfig) -> AnyDbBuilder {
    AnyDbBuilder::new(cfg)
  }

  /// Creates the instance from `cfg`, seeding a default tenant when the mock
  /// cluster starts empty.
  ///
  /// # Errors
  ///
  /// Returns a configuration, topology, catalog or watcher failure. A second
  /// live instance in the same process reports [`Error::DuplicateInstance`].
  pub async fn new(cfg: AnyDbConfig) -> Result<Self> {
    Self::builder(cfg).build().await
  }

  /// Boots an embedded instance applying `plugin_set` during engine initialization.
  async fn build_with_plugin_set(cfg: AnyDbConfig, plugin_set: &PluginSet) -> Result<Self> {
    let cfg = cfg.validate()?;
    let guard = SingletonGuard::acquire()?;
    let core_li = select_core_li(&cfg)?;
    let (engine, cdc_start_ts) = if cfg.is_mock() {
      let ctx = EngineCtx::new_mock(&cfg)?;
      ctx.apply_plugin_set(plugin_set)?;
      (ctx, Tso::ZERO)
    } else {
      let ctx = EngineCtx::new_real(&cfg).await?;
      ctx.apply_plugin_set(plugin_set)?;
      // Capture the feed start before the catalog reload, so an object event
      // committed between boot and the snapshot is replayed, never skipped.
      let start_ts = Tso::new(ctx.tso.tso().await?);
      let _ = ctx.reload_catalog(TimeoutBudget::empty()).await?;
      (ctx, start_ts)
    };
    let engine = Rc::new(engine);
    let (tenant, database, role) = engine
      .seed(
        DEFAULT_TENANT,
        DEFAULT_DATABASE,
        DEFAULT_ROLE,
        cfg.default_tenant_timeout,
      )
      .await?;
    // The upstream SQLancer Postgres provider always enters through `/test`
    // before creating its per-run `databaseN`, so the seeded instance keeps
    // that compatibility database ready.
    engine
      .ensure_database(tenant.tenant_id, DEFAULT_TEST_DATABASE, role.role_id)
      .await?;
    let auth = PgTenantAuth::new(Rc::clone(&engine), 0, Some(DEFAULT_TENANT))?;
    let default_auth = session_auth(&tenant, &database, &role);
    let default_bypass_rls = role.bypass_rls;
    let watcher = ChangeWatcher::new(0, vec![NoopWake; core_li.len()], MESH_RING_CAP)?;
    let (mut watch, worker_watch_li) = watcher.split()?;
    for core in 1..core_li.len() {
      watch.watch_sys_meta(core, Vec::new())?;
    }
    let (usage_sender, usage_receiver) = channel_pair(USAGE_RING_CAP);
    let usage_sink = usage_sender.sink();
    engine.set_usage_sink(usage_sink.clone());
    let usage_collector = usage_receiver.into_collector(u64::from(engine.node_id), unix_now_ms());
    let usage_store = engine.usage_store();
    let (control_tx, control_rx) = mpsc::bounded_async(CONTROL_RING_CAP);
    let cdc = cdc::build_feed(&cfg, &engine, cdc_start_ts);
    // Advisory leases outlive individual statements, so this core renews them
    // on the engine lifecycle instead of only at statement boundaries.
    let advisory_abort = AbortSource::new();
    {
      let renew_engine = Rc::clone(&engine);
      let renew_token = advisory_abort.token();
      spawn_local(async move {
        loop {
          match select(
            sleep(Duration::from_millis(ADVISORY_LOCK_TTL_MS / 3)),
            renew_token.aborted(),
          )
          .await
          {
            Either::Right(()) => break,
            Either::Left(()) => {
              if renew_engine.advisory.held_cnt() > 0 {
                let _ = renew_engine
                  .advisory
                  .renew_all(TimeoutBudget::empty())
                  .await;
              }
            }
          }
        }
      });
    }
    Ok(Self {
      cfg,
      core_li,
      engine,
      auth,
      default_auth,
      default_bypass_rls,
      watch,
      worker_watch_li,
      invalidation_cnt: 0,
      usage_sink,
      usage_collector,
      usage_store,
      usage_rollup: Rc::new(RefCell::new(UsageRollup::new())),
      usage_abort: AbortSource::new(),
      advisory_abort,
      control_tx,
      control_rx,
      cdc,
      cdc_checkpoint: cdc_start_ts.get(),
      gc_lease_epoch: 1,
      gc_owner_id: LeaseOwnerId::generate(),
      last_gc_ms: 0,
      last_node_lease_ms: 0,
      shutdown: false,
      _guard: guard,
    })
  }

  /// Effective configuration.
  #[inline]
  pub const fn config(&self) -> &AnyDbConfig {
    &self.cfg
  }

  /// Pinned cores in dense order; index zero is the Infra core.
  #[inline]
  pub fn core_li(&self) -> &[CoreSpec] {
    &self.core_li
  }

  /// Number of SQL worker cores.
  #[inline]
  pub const fn worker_core_cnt(&self) -> usize {
    self.cfg.worker_core_cnt
  }

  /// Total core count, including the Infra core.
  #[inline]
  pub fn core_cnt(&self) -> usize {
    self.core_li.len()
  }

  /// The one dedicated Infra/CDC/GC core.
  #[inline]
  pub fn infra_core(&self) -> CoreSpec {
    self.core_li[0]
  }

  /// SQL worker cores in dense order.
  pub fn worker_core_li(&self) -> impl Iterator<Item = CoreSpec> + '_ {
    self.core_li.iter().copied().filter(|core| !core.is_infra())
  }

  /// Auth resolver of this instance.
  #[inline]
  pub const fn auth(&self) -> &PgTenantAuth {
    &self.auth
  }

  /// Engine context of this instance.
  #[inline]
  pub fn engine(&self) -> &EngineCtx {
    &self.engine
  }

  /// Shared engine handle used to open sessions and core servers.
  #[inline]
  pub fn engine_handle(&self) -> Rc<EngineCtx> {
    Rc::clone(&self.engine)
  }

  /// Broadcasts one catalog invalidation from the Infra core to every worker.
  pub fn broadcast_invalidation(&mut self, msg: CatalogInvalidation) -> usize {
    let invalidation = RuntimeInvalidation::from(msg);
    self.publish_key(invalidation.key, invalidation.commit_ts)
  }

  /// Publishes one compact invalidation to every worker core.
  fn publish_key(&mut self, key: InvalidationKey, commit_ts: Tso) -> usize {
    match self.watch.publish_invalidation(key, commit_ts) {
      Ok(report) => {
        self.invalidation_cnt = self
          .invalidation_cnt
          .saturating_add(u64::try_from(report.queued_core_cnt).unwrap_or(u64::MAX));
        report.queued_core_cnt
      }
      // The router keeps the unfinished targets for a later retry, so a full
      // ring is never a dropped invalidation.
      Err(_) => 0,
    }
  }

  /// Number of invalidation messages the Infra core published.
  #[inline]
  pub const fn invalidation_cnt(&self) -> u64 {
    self.invalidation_cnt
  }

  /// Drains the invalidation keys parked for one SQL worker.
  pub fn drain_invalidation(&self, core: usize) -> Vec<InvalidationKey> {
    self
      .drain_watch(core)
      .into_iter()
      .filter_map(|event| event.invalidation())
      .collect()
  }

  /// Drains every watch event parked for one SQL worker.
  pub fn drain_watch(&self, core: usize) -> Vec<WatchEvent> {
    let mut out_li = Vec::new();
    if let Some(worker) = self
      .worker_watch_li
      .iter()
      .find(|worker| worker.core() == core)
    {
      let _ = worker.drain(&mut out_li, usize::MAX);
    }
    out_li
  }

  /// Queues one usage slice for the Infra core without allocating.
  pub fn flush_usage(&self, slice: UsageSlice) -> bool {
    self.usage_sink.record_slice(slice)
  }

  /// Drains the usage ring and mirrors every slice into the observable rollup.
  ///
  /// The return value counts billable slices; a non-billable internal delta is
  /// observed but never consumes the drain quota.
  pub fn compact_usage(&mut self) -> u64 {
    let engine = Rc::clone(&self.engine);
    let rollup = Rc::clone(&self.usage_rollup);
    let cnt = self.usage_collector.drain_limit_with(usize::MAX, |slice| {
      if slice.tenant_id != 0 && !slice.is_internal() {
        engine.record_usage_compaction(slice);
      }
      rollup.borrow_mut().ingest(slice);
    });
    u64::try_from(cnt).unwrap_or(u64::MAX)
  }

  /// Shared cross-engine usage rollup served by the admin endpoint.
  #[inline]
  pub fn usage_rollup(&self) -> Rc<RefCell<UsageRollup>> {
    Rc::clone(&self.usage_rollup)
  }

  /// TiKV-backed usage store of this instance.
  #[inline]
  #[must_use]
  pub const fn usage_store(&self) -> &TiKvUsageStore<KvBackend> {
    &self.usage_store
  }

  /// Persists every pending usage bucket while mirroring each freshly drained
  /// slice into the observable rollup and the per-core committed map.
  async fn flush_usage_store(&mut self) -> Result<usize> {
    let engine = Rc::clone(&self.engine);
    let rollup = Rc::clone(&self.usage_rollup);
    let abort = self.usage_abort.token();
    let mut on_slice = |slice: UsageSlice| {
      if slice.tenant_id != 0 && !slice.is_internal() {
        engine.record_usage_compaction(slice);
      }
      rollup.borrow_mut().ingest(slice);
    };
    // Drain every parked slice so a shutdown flush persists the whole ring, not
    // only the bounded batch one pass would take.
    self
      .usage_collector
      .drain_limit_with(usize::MAX, &mut on_slice);
    let cnt = self
      .usage_collector
      .flush_with(
        &self.usage_store,
        usage_flush_budget(USAGE_FLUSH_TIMEOUT_MS),
        &abort,
        &mut on_slice,
      )
      .await?;
    Ok(cnt)
  }

  /// Whether [`Self::shutdown`] has completed.
  #[inline]
  pub const fn is_shutdown(&self) -> bool {
    self.shutdown
  }

  /// One tick of the Infra core: ordered catalog CDC invalidation broadcast,
  /// billing compaction, `SYS_GC_LEASE` acquisition + safe-point drain and
  /// worker control requests.
  ///
  /// # Errors
  ///
  /// Returns the CDC, catalog lease or GC failure.
  pub async fn infra_tick(&mut self) -> Result<usize> {
    if self.shutdown {
      return Ok(0);
    }
    let mut sent = 0_usize;
    let mut invalidation_li: Vec<InvalidationKey> = Vec::new();
    let polled = match self.cdc.as_mut() {
      Some(feed) => feed.next().await,
      None => Ok(None),
    };
    match polled {
      Ok(Some(batch)) => {
        for change in &batch.change_li {
          invalidation_li.clear();
          cdc::push_change_invalidation_li(change, &mut invalidation_li);
          for &key in &invalidation_li {
            let _ = self
              .engine
              .apply_invalidation(RuntimeInvalidation::from_key(key, change.commit_ts));
            sent = sent.saturating_add(self.publish_key(key, change.commit_ts));
          }
        }
        self.cdc_checkpoint = self.cdc_checkpoint.max(batch.resolved_ts.get());
      }
      Ok(None) => {}
      Err(err) => return Err(self.recover_cdc(err)),
    }
    if self.watch.has_pending().unwrap_or(false) {
      let _ = self.watch.pump(DEFAULT_PENDING_CAP);
    }
    let _ = self.flush_usage_store().await?;
    for req in self.drain_worker_req() {
      if req.kind == 3 {
        let _ = req.seq;
      }
    }
    let keyspace_id = self.engine.keyspace.id().get();
    let now_ms = unix_now_ms();
    if self.last_node_lease_ms == 0
      || now_ms.saturating_sub(self.last_node_lease_ms) >= NODE_LEASE_TTL_MS / 3
    {
      self.last_node_lease_ms = now_ms;
      self
        .engine
        .publish_node_lease(TimeoutBudget::empty())
        .await?;
    }
    if self.last_gc_ms == 0 || now_ms.saturating_sub(self.last_gc_ms) >= GC_LEASE_RENEW_INTERVAL_MS
    {
      self.last_gc_ms = now_ms;
      let lease_held = GcQueue::acquire_lease(
        &self.engine.catalog,
        keyspace_id,
        self.gc_owner_id,
        self.gc_lease_epoch,
        GC_LEASE_TTL_MS,
        TimeoutBudget::empty(),
      )
      .await?;
      if lease_held.is_some() {
        self.gc_lease_epoch = self.gc_lease_epoch.saturating_add(1);
        if let Ok(ts) = self.engine.tso.tso().await {
          let gc = GcCoordinator::new(
            &self.engine.keyspace,
            u16::try_from(anydb_catalog::SYS_GC_LEASE).unwrap_or(u16::MAX),
          );
          let backend = self.engine.kv_backend();
          let policy = GcAdvance {
            lease_held: true,
            candidate: ts,
            ttl: GC_ADVANCE_TTL_MS,
          };
          let abort = self.usage_abort.token();
          if let Some(pd) = &self.engine.real_pd {
            let _ = advance_drain_queue(
              self.engine.gc_queue(),
              &gc,
              pd.as_ref(),
              &backend,
              policy,
              &abort,
            )
            .await?;
          } else {
            let _ = advance_drain_queue(
              self.engine.gc_queue(),
              &gc,
              &self.engine.cluster,
              &backend,
              policy,
              &abort,
            )
            .await?;
          }
        }
      }
    }
    Ok(sent)
  }

  /// Flushes remaining usage slices, drains pending worker control work and marks shutdown.
  async fn flush_shutdown(&mut self) -> Result<()> {
    if self.shutdown {
      return Ok(());
    }
    let _ = self.flush_usage_store().await?;
    self.usage_abort.abort();
    self.advisory_abort.abort();
    if let Some(feed) = self.cdc.as_mut() {
      feed.abort();
    }
    let _ = self.drain_worker_req();
    self.engine.stop_all_subscription();
    // A clean shutdown removes this node from `pg_stat_activity` immediately
    // instead of waiting for the lease TTL.
    let _ = self.engine.release_node_lease(TimeoutBudget::empty()).await;
    self.shutdown = true;
    Ok(())
  }

  /// Last commit timestamp already broadcast by the Infra core.
  #[inline]
  pub const fn cdc_checkpoint(&self) -> u64 {
    self.cdc_checkpoint
  }

  /// Queues one worker-to-Infra control request.
  pub fn submit_worker_req(&self, req: WorkerReq) -> bool {
    self.control_tx.try_send(req).is_ok()
  }

  /// Drains worker requests on the Infra core.
  pub fn drain_worker_req(&self) -> Vec<WorkerReq> {
    let mut out_li = Vec::new();
    while let Ok(req) = self.control_rx.try_recv() {
      out_li.push(req);
    }
    out_li
  }

  /// Opens an embedded session for the default login.
  ///
  /// # Errors
  ///
  /// Returns the session construction failure.
  pub fn session(&self) -> Result<SessionHandle> {
    Ok(SessionHandle::new(
      Rc::clone(&self.engine),
      self.default_auth.clone(),
      self.default_bypass_rls,
    ))
  }

  /// Opens an embedded session for an explicit tenant, database and role.
  ///
  /// # Errors
  ///
  /// Returns the catalog lookup failure of an unknown tenant or role.
  pub async fn session_as(
    &mut self,
    tenant: &str,
    database: &str,
    role: &str,
  ) -> PgResult<SessionHandle> {
    let req = EngineLoginReq {
      engine: EngineKind::Pg,
      role_name: role,
      database_name: database,
      tenant_hint: Some(tenant),
      sni_host: None,
      is_tls: false,
      default_tenant: Some(DEFAULT_TENANT),
    };
    let abort = AbortSource::new();
    let token = abort.token();
    let lookup = self
      .auth
      .resolve_auth(&req, TimeoutBudget::empty(), &token)
      .await
      .map_err(auth_diag)?;
    Ok(SessionHandle::new(
      Rc::clone(&self.engine),
      lookup.identity,
      lookup.bypass_rls,
    ))
  }

  /// Stops accepting work, flushes pending usage slices and releases the singleton slot.
  ///
  /// # Errors
  ///
  /// Returns any final usage persistence error.
  pub async fn shutdown(mut self) -> Result<()> {
    self.flush_shutdown().await?;
    Ok(())
  }
}

impl Drop for AnyDbInstance {
  fn drop(&mut self) {
    self.usage_abort.abort();
    self.advisory_abort.abort();
    if let Some(feed) = self.cdc.as_mut() {
      feed.abort();
    }
  }
}

/// Builds the immutable facts of one seeded session.
fn session_auth(tenant: &TenantMeta, database: &DatabaseMeta, role: &RoleMeta) -> SessionIdentity {
  session_identity(tenant, database, role)
}

/// Selects `worker_core_cnt + 1` CPUs for the instance.
fn select_core_li(cfg: &AnyDbConfig) -> Result<Vec<CoreSpec>> {
  let topo = probe().map_err(|err| Error::Runtime(format!("topology probe failed: {err}")))?;
  let place = if cfg.pin_cpu_li.is_empty() {
    Placement::Auto
  } else {
    Placement::PinList(cfg.pin_cpu_li.clone())
  };
  let cpu_li = topo.select_core_li(cfg.core_cnt(), place);
  if cpu_li.is_empty() {
    return Err(Error::Runtime(String::from(
      "no eligible CPU for the requested core placement",
    )));
  }
  // A restricted container may deny the affinity syscall. The launcher keeps
  // the selected ids and reports the fallback instead of failing boot.
  if cpu_li.iter().any(|cpu| !pin_verify(cpu.id)) {
    log::warn!(
      "anydb: CPU pinning is restricted; selected cores {:?} run unpinned",
      cpu_li.iter().map(|cpu| cpu.id).collect::<Vec<_>>()
    );
  }
  Ok(
    cpu_li
      .into_iter()
      .enumerate()
      .map(|(idx, cpu)| CoreSpec {
        idx,
        cpu_id: cpu.id,
      })
      .collect(),
  )
}

/// Advances and drains `GcQueue` without holding a `RefCell` borrow across `.await`.
pub(crate) async fn advance_drain_queue<P: GcPd, B: KvClient>(
  slot: &RefCell<GcQueue>,
  gc: &GcCoordinator,
  pd: &P,
  backend: &B,
  policy: GcAdvance,
  abort: &AbortToken,
) -> DdlResult<usize> {
  let mut taken = take(&mut *slot.borrow_mut());
  let res = taken
    .advance_and_drain(
      gc,
      pd,
      backend,
      GcRun {
        policy,
        budget: TimeoutBudget::empty(),
        abort,
      },
    )
    .await;
  *slot.borrow_mut() = taken;
  res
}
