//! Per-process engine instance and the `N + 1` core topology.

use anydb_kv::GcCoordinator;
mod builder;
mod cdc;
mod session;
mod topology;

use core::cell::{Cell, RefCell};
use std::{
  path::PathBuf,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{EngineKind, Error as BaseError, LeaseOwnerId, TimeoutBudget, Tso, UsageSlice};
use anydb_catalog::{CatalogInvalidation, DatabaseMeta};
use anydb_cdc::{InvalidationKey, WatchEvent, WatchKind, WatchPayload};
use anydb_ddl::{GcAdvance, GcQueue};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq, SessionIdentity, UsageSinkSpi};
use anydb_kv::{GcPd, KvClient, PdClient, TiKvClient};
use anydb_pg_proto::PgResult;
use anydb_plugin_spi::PluginSet;
use anydb_runtime::{
  AnyDbConfig, Error, Result, RuntimeCdcFeed,
  runtime::{CdcFeedSpi, CdcOpen, GrpcFeed, advance_gc_with_pd, coalesce_batch_invalidation_li},
};
use anydb_tenant::{TenantMeta, TenantRole};
use anydb_usage::{
  TiKvUsageStore, UsageCollector, UsageRollup, UsageSender, UsageSink, channel_pair,
};
use hio::{
  Either,
  chan::{AsyncRx, MAsyncTx, mpsc},
  select, spawn_local,
  time::sleep,
  topo::{Placement, Topology, pin_verify, probe},
};
use hio_mesh::{MeshError, MeshSpscMatrix};
use hio_sync::AbortSource;
pub use session::{SessionHandle, own_output};
use topology::{
  CONTROL_RING_CAP, MESH_RING_CAP, USAGE_FLUSH_TIMEOUT_MS, USAGE_RING_CAP, usage_flush_budget,
};
pub use topology::{
  InvalidationRx, run_topology, run_topology_with_boot, run_topology_with_plugin_set,
  run_topology_with_plugin_set_and_usage,
};

/// One pinned core of the instance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoreSpec {
  /// Dense core index; zero is the Infra core.
  pub idx: usize,
  /// Logical CPU the core pins to.
  pub cpu_id: u16,
}

impl CoreSpec {
  /// Whether this is the dedicated Infra/CDC/GC core.
  #[inline]
  pub const fn is_infra(self) -> bool {
    self.idx == 0
  }
}

/// Role of one pinned core in the `N + 1` topology.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoreRole {
  /// Dedicated Infra / CDC / GC core.
  Infra,
  /// SQL worker core.
  Sql,
}

/// Boot record of one pinned core.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoreBoot {
  /// Dense core index; zero is the Infra core.
  pub core_idx: usize,
  /// Logical CPU the core pinned to.
  pub cpu_id: u16,
  /// Whether `pin_verify` accepted the affinity of this thread.
  pub pinned: bool,
  /// Core role.
  pub role: CoreRole,
}

/// Bounded deadline granted to one Infra-core control RPC.
const INFRA_RPC_TIMEOUT_MS: u64 = 5_000;

/// Builds the bounded budget of one Infra-core control RPC.
fn infra_rpc_budget() -> TimeoutBudget {
  TimeoutBudget::new(
    Some(Instant::now() + Duration::from_millis(INFRA_RPC_TIMEOUT_MS)),
    None,
    None,
  )
}

/// Engine boot and plugin wiring of one topology run.
pub struct TopologyRuntime<'a, Boot> {
  /// Plugin set applied to every SQL worker core.
  pub plugin_set: &'a PluginSet,
  /// Optional usage mirror of the Infra ring.
  pub usage_mirror: Option<UsageSender>,
  /// Per-core engine factory.
  pub boot: Boot,
}

use crate::{
  auth::{PgTenantAuth, auth_diag, session_identity},
  engine::{ADVISORY_LOCK_TTL_MS, EngineCtx, RuntimeInvalidation},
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
/// PostgreSQL maintenance database expected by upstream clients and admin tools.
pub const DEFAULT_PG_DATABASE: &str = "postgres";
/// Compatibility database expected by upstream PostgreSQL fuzz drivers.
pub const DEFAULT_TEST_DATABASE: &str = "test";
/// Login role created for an embedded instance.
pub const DEFAULT_ROLE: &str = "anydb";
/// Interval between retention prunes of the in-memory usage rollup.
pub(crate) const USAGE_PRUNE_INTERVAL_MS: u64 = 60_000;
/// Longest an idle feed body parks before the Infra loop ticks again.
pub(crate) const CDC_POLL_WINDOW_MS: u64 = 10;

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

thread_local! {
  /// Whether the calling reactor already owns the process Infra core.
  static INFRA_SLOT: Cell<bool> = const { Cell::new(false) };
}

/// Releases the reactor-local singleton slot when the instance is dropped.
struct SingletonGuard;

impl SingletonGuard {
  fn acquire() -> Result<Self> {
    INFRA_SLOT.with(|taken| {
      if taken.get() {
        return Err(Error::DuplicateInstance);
      }
      taken.set(true);
      Ok(Self)
    })
  }
}

impl Drop for SingletonGuard {
  fn drop(&mut self) {
    INFRA_SLOT.with(|taken| taken.set(false));
  }
}

/// Embedded engine instance owning the Infra core and the SQL worker topology.
///
/// The backend, the CDC feed body and the GC source are static generics with
/// production defaults, so a boot path may inject the simulator or a recording
/// source without naming any storage enum.
pub struct AnyDbInstance<B: KvClient = TiKvClient, S: CdcFeedSpi = GrpcFeed, G: GcPd = PdClient> {
  cfg: AnyDbConfig,
  core_li: Vec<CoreSpec>,
  engine: Rc<EngineCtx<B>>,
  auth: PgTenantAuth<B>,
  default_auth: SessionIdentity,
  default_bypass_rls: bool,
  /// Directed invalidation mesh of the Infra core.
  watch: MeshSpscMatrix<WatchEvent>,
  /// Per-core merged full-invalidation marks of a full ring.
  watch_dirty_li: Vec<Option<Tso>>,
  /// Number of invalidation messages the Infra core published.
  invalidation_cnt: u64,
  /// Worker sink of this instance's own usage ring.
  usage_sink: UsageSink,
  /// Collector that folds worker slices into the persistent usage rollup.
  usage_collector: UsageCollector,
  /// TiKV-backed usage store of this instance.
  usage_store: TiKvUsageStore<B>,
  /// Cross-engine usage rollup served by `/v1/usage`.
  usage_rollup: Rc<RefCell<UsageRollup>>,
  /// Cancellation source bounding each usage flush.
  usage_abort: AbortSource,
  /// Cancellation source stopping the background advisory-lease renewal.
  advisory_abort: AbortSource,
  control_tx: MAsyncTx<mpsc::Ring<WorkerReq>>,
  control_rx: AsyncRx<mpsc::Ring<WorkerReq>>,
  /// Mandatory catalog CDC feed of the Infra core.
  cdc: RuntimeCdcFeed<S>,
  /// Mandatory GC control-plane source of this instance.
  gc: Rc<G>,
  /// Last commit timestamp consumed from the feed.
  cdc_checkpoint: u64,
  /// Monotonic lease epoch held by the embedded coordinator.
  gc_lease_epoch: u64,
  /// Process-unique GC lease holder nonce.
  gc_owner_id: LeaseOwnerId,
  /// Last timestamp (ms) when GC lease acquisition/drain ran.
  last_gc_ms: u64,
  shutdown: bool,
  _guard: SingletonGuard,
}

impl AnyDbInstance<TiKvClient, GrpcFeed, PdClient> {
  /// Starts a fluent builder for customizing plugins and native C-ABI search paths.
  #[must_use]
  pub fn builder(cfg: AnyDbConfig) -> AnyDbBuilder {
    AnyDbBuilder::new(cfg)
  }

  /// Creates the instance from `cfg` over the configured PD/TiKV cluster.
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
    let engine = EngineCtx::new_real(&cfg).await?;
    // Capture the feed start before any database is loaded lazily, so an
    // object event committed between boot and the first load is replayed.
    let cdc_start_ts = Tso::new(engine.tso.tso().await?);
    let gc = engine
      .gc
      .clone()
      .ok_or_else(|| Error::RealCluster(String::from("PD GC control plane is unavailable")))?;
    Self::from_engine(cfg, engine, plugin_set, cdc_start_ts, gc).await
  }
}

impl<B: KvClient, S: CdcFeedSpi, G: GcPd> AnyDbInstance<B, S, G> {
  /// Boots an embedded instance over an already built static engine.
  ///
  /// The caller owns engine construction, so an injected backend never has to
  /// be expressed as a storage enum. The GC source is injected the same way.
  ///
  /// # Errors
  ///
  /// Returns a configuration, topology, catalog, plugin or watcher failure. A
  /// second live instance in the same process reports
  /// [`Error::DuplicateInstance`].
  pub async fn from_engine(
    cfg: AnyDbConfig,
    engine: EngineCtx<B>,
    plugin_set: &PluginSet,
    cdc_start_ts: Tso,
    gc: Rc<G>,
  ) -> Result<Self>
  where
    S: CdcOpen<B>,
  {
    let cfg = cfg.validate()?;
    let guard = SingletonGuard::acquire()?;
    let core_li = select_core_li(&cfg)?;
    engine.apply_plugin_set(plugin_set)?;
    let engine = Rc::new(engine);
    let (tenant, database, role) = engine
      .seed(
        DEFAULT_TENANT,
        DEFAULT_DATABASE,
        DEFAULT_ROLE,
        cfg.default_tenant_timeout,
      )
      .await?;
    // Standard PostgreSQL tools and upstream fuzzers expect `/postgres` and
    // `/test` alongside the default tenant database.
    engine
      .ensure_database(tenant.tenant_id, DEFAULT_PG_DATABASE, role.role_id)
      .await?;
    engine
      .ensure_database(tenant.tenant_id, DEFAULT_TEST_DATABASE, role.role_id)
      .await?;
    let auth = PgTenantAuth::new(Rc::clone(&engine), 0, Some(DEFAULT_TENANT))?;
    let default_auth = session_auth(&tenant, &database, &role);
    let default_bypass_rls = role.bypass_rls;
    let watch = MeshSpscMatrix::new(core_li.len(), MESH_RING_CAP)?;
    let watch_dirty_li = vec![None; core_li.len()];
    let (usage_sender, usage_receiver) = channel_pair(USAGE_RING_CAP);
    let usage_sink = usage_sender.sink();
    engine.set_usage_sink(usage_sink.clone());
    let usage_collector = usage_receiver.into_collector(engine.node_id.get(), unix_now_ms());
    let usage_store = engine.usage_store()?;
    let (control_tx, control_rx) = mpsc::bounded_async(CONTROL_RING_CAP);
    let cdc = cdc::build_feed(&engine, cdc_start_ts)?;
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
              if renew_engine.advisory.held_cnt() > 0
                && let Err(err) = renew_engine
                  .advisory
                  .renew_all(TimeoutBudget::empty())
                  .await
              {
                log::warn!("anydb: advisory lease renewal failed: {err}");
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
      watch_dirty_li,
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
      gc,
      cdc_checkpoint: cdc_start_ts.get(),
      gc_lease_epoch: 1,
      gc_owner_id: LeaseOwnerId::generate().map_err(|err| Error::Runtime(err.to_string()))?,
      last_gc_ms: 0,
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
  pub const fn auth(&self) -> &PgTenantAuth<B> {
    &self.auth
  }

  /// Engine context of this instance.
  #[inline]
  pub fn engine(&self) -> &EngineCtx<B> {
    &self.engine
  }

  /// Shared engine handle used to open sessions and core servers.
  #[inline]
  pub fn engine_handle(&self) -> Rc<EngineCtx<B>> {
    Rc::clone(&self.engine)
  }

  /// Broadcasts one catalog invalidation from the Infra core to every worker.
  pub fn broadcast_invalidation(&mut self, msg: CatalogInvalidation) -> usize {
    let invalidation = RuntimeInvalidation::from(msg);
    self.publish_key(invalidation.key, invalidation.commit_ts)
  }

  /// Publishes one compact invalidation to every worker core.
  ///
  /// A full worker ring records one merged `All` mark instead of dropping the
  /// event; the mark is flushed before the next publication or Infra tick, so
  /// the slow core observes the full invalidation as soon as it recovers.
  fn publish_key(&mut self, key: InvalidationKey, commit_ts: Tso) -> usize {
    let mut queued = self.flush_dirty();
    let event = WatchEvent {
      payload: WatchPayload::Invalidation(key),
      resolved_ts: commit_ts,
      kind: WatchKind::SysMeta,
    };
    for core in 1..self.watch.core_cnt() {
      // SAFETY: the Infra core owns the producer endpoint from core 0 to
      // every worker core, and no other endpoint pushes on those pairs.
      match unsafe { self.watch.try_push(0, core, event.clone()) } {
        Ok(()) => queued = queued.saturating_add(1),
        Err((_, MeshError::QueueFull { .. })) => {
          merge_dirty(&mut self.watch_dirty_li, core, commit_ts);
        }
        Err((..)) => {}
      }
    }
    self.invalidation_cnt = self
      .invalidation_cnt
      .saturating_add(u64::try_from(queued).unwrap_or(u64::MAX));
    queued
  }

  /// Flushes the merged `All` mark of every worker whose ring recovered.
  fn flush_dirty(&mut self) -> usize {
    let mut queued = 0_usize;
    // Index zero is the Infra core itself, which owns no worker watch ring.
    for core in 1..self.watch_dirty_li.len() {
      let Some(resolved_ts) = self.watch_dirty_li[core] else {
        continue;
      };
      let event = WatchEvent {
        payload: WatchPayload::Invalidation(InvalidationKey::All),
        resolved_ts,
        kind: WatchKind::SysMeta,
      };
      // SAFETY: the Infra core owns the producer endpoint from core 0 to
      // every worker core, and no other endpoint pushes on those pairs.
      match unsafe { self.watch.try_push(0, core, event) } {
        Ok(()) => {
          self.watch_dirty_li[core] = None;
          queued = queued.saturating_add(1);
        }
        Err((_, MeshError::QueueFull { .. })) => {}
        Err((..)) => {
          self.watch_dirty_li[core] = None;
        }
      }
    }
    queued
  }

  /// Pumps every merged dirty mark of a worker ring that recovered.
  fn pump_watch(&mut self) -> usize {
    self.flush_dirty()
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
    // SAFETY: the SQL worker that owns the consumer endpoint for `core` is
    // the only caller draining that ring.
    if let Err(err) = unsafe { self.watch.drain_to(core, &mut out_li, usize::MAX) } {
      log::warn!("anydb: invalidation drain for core {core} failed: {err}");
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
  pub const fn usage_store(&self) -> &TiKvUsageStore<B> {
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
  pub async fn infra_tick(&mut self) -> Result<usize>
  where
    S: CdcOpen<B>,
  {
    if self.shutdown {
      return Ok(0);
    }
    let mut sent = 0_usize;
    let mut coalesced_li: Vec<(InvalidationKey, Tso)> = Vec::new();
    // The real feed parks until a change arrives; the bounded window keeps the
    // periodic control-plane work moving on a quiet cluster.
    let polled = select(
      sleep(Duration::from_millis(CDC_POLL_WINDOW_MS)),
      self.cdc.next(),
    )
    .await;
    match polled {
      Either::Left(()) => {}
      Either::Right(Ok(Some(batch))) => {
        coalesce_batch_invalidation_li(&batch.change_li, &mut coalesced_li);
        for &(key, commit_ts) in &coalesced_li {
          self.engine.apply_cdc_invalidation(key, commit_ts);
          sent = sent.saturating_add(self.publish_key(key, commit_ts));
        }
        self.cdc_checkpoint = self.cdc_checkpoint.max(batch.resolved_ts.get());
      }
      Either::Right(Ok(None)) => {}
      Either::Right(Err(err)) => return Err(self.recover_cdc(err)),
    }
    let pumped = self.pump_watch();
    sent = sent.saturating_add(pumped);
    self.invalidation_cnt = self
      .invalidation_cnt
      .saturating_add(u64::try_from(pumped).unwrap_or(u64::MAX));
    self.flush_usage_store().await?;
    // Worker requests are drained on every tick so a producer never blocks on a
    // full ring; queued GC work is folded into the periodic lease renewal below.
    self.drain_worker_req();
    let keyspace_id = self.engine.keyspace.id().get();
    let now_ms = unix_now_ms();
    self
      .engine
      .heartbeat_node_lease(now_ms, TimeoutBudget::empty())
      .await?;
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
        let ts = self.engine.tso.tso().await?;
        let backend = self.engine.kv_backend();
        let coord = GcCoordinator::new(
          &self.engine.keyspace,
          u16::try_from(anydb_catalog::SYS_GC_LEASE).unwrap_or(u16::MAX),
        );
        let policy = GcAdvance {
          lease_held: true,
          candidate: ts,
          ttl: GC_ADVANCE_TTL_MS,
        };
        let abort = self.usage_abort.token();
        advance_gc_with_pd(
          self.engine.gc_queue(),
          &coord,
          self.gc.as_ref(),
          &backend,
          policy,
          &abort,
        )
        .await?;
      }
    }
    Ok(sent)
  }

  /// Flushes remaining usage slices, drains pending worker control work and marks shutdown.
  async fn flush_shutdown(&mut self) -> Result<()> {
    if self.shutdown {
      return Ok(());
    }
    self.flush_usage_store().await?;
    self.usage_abort.abort();
    self.advisory_abort.abort();
    self.cdc.abort();
    self.drain_worker_req();
    self.engine.stop_all_subscription();
    // A clean shutdown removes this node from `pg_stat_activity` immediately
    // instead of waiting for the lease TTL; a failed release is reported because
    // the row then lingers until it expires.
    if let Err(err) = self.engine.release_node_lease(TimeoutBudget::empty()).await {
      log::warn!("anydb: node lease release failed during shutdown: {err}");
    }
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
  pub fn session(&self) -> Result<SessionHandle<B>> {
    Ok(SessionHandle::new(
      Rc::clone(&self.engine),
      self.default_auth.clone(),
      self.default_bypass_rls,
    ))
  }

  /// Opens an embedded session for an explicit tenant, database and role.
  /// Returns the lookup failure of an unknown tenant or role.
  pub async fn session_as(
    &mut self,
    tenant: &str,
    database: &str,
    role: &str,
  ) -> PgResult<SessionHandle<B>> {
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
    // The wire layer rejects the verifier-less placeholder as `28P01`; an
    // embedded session has no handshake, so it must fail closed here.
    if lookup.identity.role_id.get() == 0 {
      return Err(auth_diag(BaseError::Auth));
    }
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

impl<B: KvClient, S: CdcFeedSpi, G: GcPd> Drop for AnyDbInstance<B, S, G> {
  fn drop(&mut self) {
    self.usage_abort.abort();
    self.advisory_abort.abort();
    self.cdc.abort();
  }
}

/// Builds the immutable facts of one seeded session.
pub use builder::AnyDbBuilder;
use builder::{select_core_li, session_auth};

/// Merges one resolved timestamp into the per-core full-invalidation mark.
fn merge_dirty(dirty_li: &mut [Option<Tso>], core: usize, resolved_ts: Tso) {
  if let Some(slot) = dirty_li.get_mut(core) {
    *slot = Some(slot.map_or(resolved_ts, |prev| prev.max(resolved_ts)));
  }
}
