//! Per-process engine instance and the `N + 1` core topology.

use core::{
  cell::RefCell, future::Future, marker::PhantomData, mem::take, result::Result as CoreResult,
  time::Duration,
};
use std::{path::PathBuf, rc::Rc, time::Instant};

use anydb_base::{
  DatabaseId, EffectiveTimeout, EngineKind, LeaseOwnerId, RoleId, TenantId, TimeoutBudget,
  TimeoutCfg, UsageSlice,
};
use anydb_catalog::{
  CatalogInvalidation, DatabaseMeta, MetaStream, RoleMeta, TenantMeta, usage_bucket_key,
  usage_current_key, usage_lease_key,
};
use anydb_ddl::{GcAdvance, GcQueue, Result as DdlResult};
use anydb_engine_spi::{EngineAuthSpi, EngineLoginReq, SessionIdentity};
use anydb_kv::{
  CdcBatch, CdcClient, GcCoordinator, GcPd, GrpcCdcSource, KvClient, KvResult, MockCluster,
};
use anydb_pg_binder::rls::Cmd as RlsCmd;
use anydb_pg_proto::{ExecOutput, PgResult, SqlSessionSpi, TransactionStatus};
use anydb_plugin::builtin_plugin_set;
use anydb_plugin_spi::{PgPlugin, PluginSet};
use anydb_usage::UsageRollup;
use hio::{
  CoreCtx, CoreState,
  chan::{AsyncRx, MAsyncRx, MAsyncTx, TryRecvErr, mpmc, mpsc},
  rt::PlatWake,
  time::{sleep, timeout},
  topo::{Placement, Topology, pin_verify, probe},
  try_current_driver,
};
use hio_mesh::{MeshSpscMatrix, WakeMatrix};
use hio_sync::AbortSource;
use hio_trait::IoDriver;
use ihash::HashMap;

use crate::{
  auth::{EmbedAuthLookup, auth_diag, session_identity},
  config::AnyDbConfig,
  engine::EngineCtx,
  error::{Error, Result},
  sql::{EmbedSqlSession, QueryOutcome, util::unix_now_ms},
  usage::UsageFlushMsg,
};

/// Tenant created for an embedded instance that starts from an empty cluster.
pub const DEFAULT_TENANT: &str = "anydb";
/// Lease TTL granted to the active GC coordinator core (in milliseconds).
const GC_LEASE_TTL_MS: u64 = 60_000;
/// Lease TTL passed to `GcAdvance` (`i64` milliseconds).
const GC_ADVANCE_TTL_MS: i64 = 60_000;
/// Minimum interval between GC lease renewal and safe-point drain ticks.
const GC_LEASE_RENEW_INTERVAL_MS: u64 = 20_000;
/// Fixed non-zero owner core tag for Infra GC coordination.
/// Database created for an embedded instance.
pub const DEFAULT_DATABASE: &str = "anydb";
/// Compatibility database expected by upstream PostgreSQL fuzz drivers.
pub const DEFAULT_TEST_DATABASE: &str = "test";
/// Login role created for an embedded instance.
pub const DEFAULT_ROLE: &str = "anydb";
/// Ring depth of the cross-core invalidation mesh.
const MESH_RING_CAP: usize = 256;
/// Ring depth of the worker-to-Infra control queue.
const CONTROL_RING_CAP: usize = 256;
/// Depth of the worker usage flush queue.
const USAGE_RING_CAP: usize = 8192;
/// Lease identifier of the usage compactor.
pub const SYS_USAGE_LEASE: u64 = 131;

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

/// Wake handle of the active platform loop.
type WakeHandle = PlatWake;
/// One worker's catalog invalidation sender.
type InvalidationTx = MAsyncTx<mpmc::Ring<CatalogInvalidation>>;
/// One worker's catalog invalidation receiver.
pub type InvalidationRx = MAsyncRx<mpmc::Ring<CatalogInvalidation>>;
/// Live wake handle, executor state and invalidation sender of one SQL core.
type WakePair = (PlatWake, CoreState, InvalidationTx);
/// Wake-pair receiver of the Infra core.
type WakeRx = MAsyncRx<mpmc::Ring<WakePair>>;
/// Usage slice sender shared by the workers.
type UsageTx = MAsyncTx<mpmc::Ring<UsageFlushMsg>>;
/// Usage slice receiver of the Infra core.
type UsageRx = MAsyncRx<mpmc::Ring<UsageFlushMsg>>;
/// Mirror sender of usage slices observed by the Infra core.
pub type UsageMirrorTx = MAsyncTx<mpmc::Ring<UsageSlice>>;
/// Completion sender of one SQL worker.
type DoneTx = MAsyncTx<mpmc::Ring<()>>;
/// Completion receiver of the Infra core.
type DoneRx = MAsyncRx<mpmc::Ring<()>>;
/// Shutdown receiver paired with a `CloseHandle`.
type StopRx = MAsyncRx<mpmc::Null>;

/// Control channels handed to one SQL worker core.
struct SqlChannel<'a> {
  usage: &'a UsageTx,
  wake: &'a MAsyncTx<mpmc::Ring<WakePair>>,
  done: &'a DoneTx,
}

/// Inputs of the dedicated Infra core.
struct InfraInput<'a> {
  stop: &'a StopRx,
  source: &'a InvalidationRx,
  worker_cnt: usize,
  wake_rx: &'a WakeRx,
  usage_rx: &'a UsageRx,
  usage_tx: Option<&'a UsageMirrorTx>,
  done_rx: &'a DoneRx,
}

/// Runs a real `worker_core_cnt + 1` pinned topology on `hio::run_each` with default plugins.
///
/// Core zero owns the Infra loop: it drains invalidations and usage slices,
/// wakes the SQL gates built from each worker's live [`CoreState`], and advances
/// the GC safe point when the engine targets a real PD cluster. Cores
/// `1..=N` build their own engine and hand it to `worker`. `pin_verify` runs on
/// the pinned OS thread, never on the unpinned caller.
///
/// `stop` closes when the caller drops every [`hio::chan::CloseHandle`] of the
/// paired channel; `source` carries catalog invalidations (for example from a
/// CDC feed) that the Infra core broadcasts to every SQL worker.
///
/// # Errors
///
/// Returns a configuration, topology, engine, mesh or worker failure.
pub fn run_topology<W, Fut>(
  cfg: AnyDbConfig,
  stop: &StopRx,
  source: &InvalidationRx,
  worker: W,
) -> Result<Vec<CoreBoot>>
where
  W: Fn(usize, Rc<EngineCtx>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
{
  let plugins = builtin_plugin_set();
  run_topology_with_plugins(cfg, &plugins, stop, source, worker)
}

/// Runs the `worker_core_cnt + 1` pinned topology applying `plugin_set` to every SQL worker core.
///
/// Each worker thread invokes the factories inside `plugin_set` once on its own thread to
/// populate its thread-local [`anydb_plugin_spi::PluginRegistry`] with zero locks or atomics.
///
/// # Errors
///
/// Returns a configuration, topology, engine, mesh or worker failure.
pub fn run_topology_with_plugins<W, Fut>(
  cfg: AnyDbConfig,
  plugin_set: &PluginSet,
  stop: &StopRx,
  source: &InvalidationRx,
  worker: W,
) -> Result<Vec<CoreBoot>>
where
  W: Fn(usize, Rc<EngineCtx>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
{
  run_topology_with_plugins_and_usage(cfg, plugin_set, stop, source, None, worker)
}

/// Runs the pinned topology and mirrors every usage slice to `usage_tx`.
///
/// The admin core uses the mirror to answer `/v1/usage` from the same slices
/// the Infra core persists, without a cross-core lock.
///
/// # Errors
///
/// Returns a configuration, topology, engine, mesh or worker failure.
pub fn run_topology_with_plugins_and_usage<W, Fut>(
  cfg: AnyDbConfig,
  plugin_set: &PluginSet,
  stop: &StopRx,
  source: &InvalidationRx,
  usage_mirror: Option<UsageMirrorTx>,
  worker: W,
) -> Result<Vec<CoreBoot>>
where
  W: Fn(usize, Rc<EngineCtx>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
{
  let cfg = cfg.validate()?;
  let place = if cfg.pin_cpu_li.is_empty() {
    Placement::Auto
  } else {
    Placement::PinList(cfg.pin_cpu_li.clone())
  };
  let topo = probe().map_err(|err| Error::Runtime(format!("topology probe failed: {err}")))?;
  let core_cnt = topo.select_core_li(cfg.core_cnt(), place.clone()).len();
  if core_cnt < 2 {
    return Err(Error::Runtime(String::from(
      "the N + 1 topology needs one Infra and at least one SQL core",
    )));
  }
  let worker_cnt = core_cnt.saturating_sub(1);
  let (usage_tx, usage_rx) = mpmc::bounded_async::<UsageFlushMsg>(USAGE_RING_CAP);
  let (wake_tx, wake_rx) = mpmc::bounded_async::<WakePair>(core_cnt);
  let (done_tx, done_rx) = mpmc::bounded_async::<()>(core_cnt);
  let usage_mirror = usage_mirror.as_ref();
  let result = hio::run_each(core_cnt, place, |ctx| {
    let cfg = &cfg;
    let worker = &worker;
    let usage_tx = &usage_tx;
    let wake_tx = &wake_tx;
    let done_tx = &done_tx;
    let done_rx = &done_rx;
    let wake_rx = &wake_rx;
    let usage_rx = &usage_rx;
    async move {
      let pinned = pin_verify(ctx.cpu.id);
      let role = if ctx.core_idx == 0 {
        CoreRole::Infra
      } else {
        CoreRole::Sql
      };
      let boot = CoreBoot {
        core_idx: ctx.core_idx,
        cpu_id: ctx.cpu.id,
        pinned,
        role,
      };
      let outcome = if role == CoreRole::Infra {
        let input = InfraInput {
          stop,
          source,
          worker_cnt,
          wake_rx,
          usage_rx,
          usage_tx: usage_mirror,
          done_rx,
        };
        infra_core(cfg, &input).await
      } else {
        let channel = SqlChannel {
          usage: usage_tx,
          wake: wake_tx,
          done: done_tx,
        };
        sql_core(cfg, plugin_set, &ctx, worker, &channel).await
      };
      (boot, outcome)
    }
  })
  .map_err(|err| Error::Runtime(format!("topology boot failed: {err}")))?;
  if result.len() != core_cnt {
    return Err(Error::Runtime(format!(
      "topology started {} of {core_cnt} cores",
      result.len()
    )));
  }
  let mut boot_li = Vec::with_capacity(result.len());
  let mut failure = None;
  for (boot, outcome) in result {
    boot_li.push(boot);
    if let Err(err) = outcome
      && (failure.is_none() || boot.role == CoreRole::Sql)
    {
      // A worker failure explains why the Infra core would time out waiting
      // for its state, so prefer it as the reported cause.
      failure = Some(err);
    }
  }
  match failure {
    Some(err) => Err(Error::Runtime(err)),
    None => Ok(boot_li),
  }
}

/// Runs one SQL worker core.
async fn sql_core<W, Fut>(
  cfg: &AnyDbConfig,
  plugin_set: &PluginSet,
  ctx: &CoreCtx,
  worker: &W,
  channel: &SqlChannel<'_>,
) -> CoreResult<(), String>
where
  W: Fn(usize, Rc<EngineCtx>, InvalidationRx) -> Fut + Sync,
  Fut: Future<Output = CoreResult<(), String>>,
{
  let (inv_tx, inv_rx) = mpmc::bounded_async::<CatalogInvalidation>(MESH_RING_CAP);
  // Multi-producer `try_send` may report a spurious full ring under contention,
  // so the start handshake awaits the enqueue instead.
  if channel
    .wake
    .send((ctx.local_wake(), ctx.core_state().clone(), inv_tx))
    .await
    .is_err()
  {
    let _ = channel.done.send(()).await;
    return Err(String::from("Infra core closed the wake channel"));
  }
  let engine = match build_engine(cfg).await {
    Ok(engine) => {
      if let Err(err) = engine.apply_plugin_set(plugin_set) {
        let _ = channel.done.send(()).await;
        return Err(err.to_string());
      }
      if !cfg.is_mock()
        && let Err(err) = engine.reload_embed_meta().await
      {
        let _ = channel.done.send(()).await;
        return Err(err.to_string());
      }
      Rc::new(engine)
    }
    Err(err) => {
      let _ = channel.done.send(()).await;
      return Err(err.to_string());
    }
  };
  engine.set_usage_tx(channel.usage.clone());
  let outcome = worker(ctx.core_idx, engine, inv_rx).await;
  let _ = channel.done.send(()).await;
  outcome
}

/// Runs the dedicated Infra core until the stop channel closes.
async fn infra_core(cfg: &AnyDbConfig, input: &InfraInput<'_>) -> CoreResult<(), String> {
  let engine = build_engine(cfg).await.map_err(|err| err.to_string())?;
  let mut state_li = Vec::with_capacity(input.worker_cnt);
  let mut worker_tx_li: Vec<InvalidationTx> = Vec::with_capacity(input.worker_cnt);
  while state_li.len() < input.worker_cnt {
    let pair = timeout(Duration::from_secs(5), input.wake_rx.recv())
      .await
      .map_err(|_| {
        format!(
          "SQL worker did not report its core state ({}/{})",
          state_li.len(),
          input.worker_cnt
        )
      })?
      .map_err(|err| err.to_string())?;
    let (wake, state, tx) = pair;
    state_li.push((wake, state));
    worker_tx_li.push(tx);
  }
  let wake = WakeMatrix::new_with_state(state_li).map_err(|err| err.to_string())?;
  let gc = GcCoordinator::new(
    &engine.keyspace,
    u16::try_from(anydb_catalog::SYS_GC_LEASE).unwrap_or(u16::MAX),
  );
  let backend = engine.kv_backend();
  let keyspace_id = engine.keyspace.id().get();
  let mut cdc = build_infra_cdc(cfg, &engine);
  let mut usage_map: HashMap<(u64, u64, u64), UsageFlushMsg> = HashMap::default();
  let mut done_cnt = 0_usize;
  let mut gc_epoch = 1_u64;
  let gc_owner_id = LeaseOwnerId::generate();
  let usage_flush_ms = cfg.usage_flush_interval_ms.max(1);
  let mut last_usage_flush_ms = unix_now_ms();
  let mut last_gc_ms = 0_u64;
  loop {
    if matches!(input.stop.try_recv(), Err(TryRecvErr::Closed)) {
      break;
    }
    while input.done_rx.try_recv().is_ok() {
      done_cnt = done_cnt.saturating_add(1);
    }
    if done_cnt >= input.worker_cnt {
      break;
    }
    if let Some(feed) = &mut cdc
      && let Ok(Ok(batch)) = timeout(Duration::from_millis(10), feed.poll()).await
    {
      for event in &batch.event_li {
        if let Some(msg) = MetaStream::invalidation(event) {
          engine.bump_catalog_epoch();
          broadcast_invalidation(&wake, &worker_tx_li, msg);
        }
      }
    }
    while let Ok(msg) = input.source.try_recv() {
      broadcast_invalidation(&wake, &worker_tx_li, msg);
    }
    while let Ok(msg) = input.usage_rx.try_recv() {
      fold_usage_into(&mut usage_map, msg);
      mirror_usage(input.usage_tx, msg);
    }
    let now_ms = unix_now_ms();
    if !usage_map.is_empty() && now_ms.saturating_sub(last_usage_flush_ms) >= usage_flush_ms {
      last_usage_flush_ms = now_ms;
      for (_, slice) in usage_map.drain() {
        let _ = persist_usage_slice(&engine, slice).await;
      }
    }
    if last_gc_ms == 0 || now_ms.saturating_sub(last_gc_ms) >= GC_LEASE_RENEW_INTERVAL_MS {
      last_gc_ms = now_ms;
      let lease_held = GcQueue::acquire_lease(
        &engine.catalog,
        keyspace_id,
        gc_owner_id,
        gc_epoch,
        GC_LEASE_TTL_MS,
        TimeoutBudget::empty(),
      )
      .await
      .ok()
      .flatten()
      .is_some();
      if lease_held {
        gc_epoch = gc_epoch.saturating_add(1);
        if let Ok(ts) = engine.tso.tso().await {
          let policy = GcAdvance {
            lease_held: true,
            candidate: ts,
            ttl: GC_ADVANCE_TTL_MS,
          };
          if let Some(pd) = &engine.real_pd {
            let _ =
              advance_drain_queue(engine.gc_queue(), &gc, pd.as_ref(), &backend, policy).await;
          } else {
            let _ =
              advance_drain_queue(engine.gc_queue(), &gc, &engine.cluster, &backend, policy).await;
          }
        }
      }
    }
    sleep(Duration::from_millis(10)).await;
  }
  while let Ok(msg) = input.usage_rx.try_recv() {
    fold_usage_into(&mut usage_map, msg);
    mirror_usage(input.usage_tx, msg);
  }
  for (_, slice) in usage_map.drain() {
    let _ = persist_usage_slice(&engine, slice).await;
  }
  Ok(())
}

/// Copies one compacted usage message to the admin mirror without blocking.
fn mirror_usage(tx: Option<&UsageMirrorTx>, msg: UsageFlushMsg) {
  if let Some(tx) = tx {
    let _ = tx.try_send(msg.into());
  }
}

/// Folds one worker usage report into the `(tenant_id, db_id, bucket_hour)` map.
fn fold_usage_into(map: &mut HashMap<(u64, u64, u64), UsageFlushMsg>, msg: UsageFlushMsg) {
  if msg.is_zero() || msg.tenant_id == 0 {
    return;
  }
  let bucket_hour = msg.window_start_ms / 3_600_000;
  let key = (msg.tenant_id, msg.db_id, bucket_hour);
  map
    .entry(key)
    .and_modify(|prev| prev.merge(msg))
    .or_insert(msg);
}

/// Queues one invalidation on every worker and wakes its executor.
#[doc(hidden)]
pub fn broadcast_invalidation(
  wake: &WakeMatrix<PlatWake>,
  worker_tx_li: &[InvalidationTx],
  msg: CatalogInvalidation,
) {
  for (index, tx) in worker_tx_li.iter().enumerate() {
    let _ = tx.try_send(msg);
    if let Ok(gate) = wake.gate(index) {
      let _ = gate.notify();
    }
  }
}

/// Builds one core's engine.
async fn build_engine(cfg: &AnyDbConfig) -> Result<EngineCtx> {
  if cfg.is_mock() {
    EngineCtx::new_mock(cfg)
  } else {
    EngineCtx::new_real(cfg).await
  }
}

/// Cross-core mesh shared by the Infra core and every SQL worker.
///
/// The matrix owns its rings for the instance lifetime; endpoints are resolved
/// on demand by directed `(from, to)` index, so no reference outlives the
/// owning struct and no `Box::leak` is needed.
struct CrossCore {
  matrix: MeshSpscMatrix<CatalogInvalidation>,
  wake: Option<WakeMatrix<WakeHandle>>,
  core_cnt: usize,
  broadcast_cnt: u64,
}

impl CrossCore {
  fn new(core_cnt: usize) -> Result<Self> {
    let matrix = MeshSpscMatrix::<CatalogInvalidation>::new(core_cnt, MESH_RING_CAP)?;
    // Each gate shares the executor state of the target core. The embedded
    // assembler runs before the per-core executors exist, so every gate starts
    // from its own state; a pinned launcher replaces it with
    // `executor.core_state().clone()` when it owns real loops.
    let wake = match try_current_driver() {
      Some(driver) => {
        let remote_state_li = (0..core_cnt)
          .map(|_| (driver.local_wake(), CoreState::new()))
          .collect();
        Some(WakeMatrix::new_with_state(remote_state_li)?)
      }
      None => None,
    };
    Ok(Self {
      matrix,
      wake,
      core_cnt,
      broadcast_cnt: 0,
    })
  }

  /// Publishes one invalidation from the Infra core to every SQL worker.
  fn broadcast(&mut self, msg: CatalogInvalidation) -> usize {
    let mut sent = 0_u64;
    for core in 1..self.core_cnt {
      if self.matrix.try_push(0, core, msg).is_ok() {
        if let Some(wake) = &self.wake {
          let _ = wake.gate(core).map(|gate| gate.notify());
        }
        sent = sent.saturating_add(1);
      }
    }
    self.broadcast_cnt = self.broadcast_cnt.saturating_add(sent);
    usize::try_from(sent).unwrap_or(usize::MAX)
  }

  /// Drains the invalidations addressed to one SQL worker.
  fn drain(&self, core: usize) -> Vec<CatalogInvalidation> {
    let mut out = Vec::new();
    while let Ok(Some(msg)) = self.matrix.try_pop(0, core) {
      out.push(msg);
    }
    out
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
///
/// The instance is `!Send` and lives on exactly one `hio` reactor, so a
/// thread-local slot gives the same single-instance guarantee as a global
/// singleton without a lock or atomic.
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

/// Persistent CDC feed consumed by the Infra core in either mock or real mode.
enum InfraCdc {
  /// In-memory mock CDC stream.
  Mock(Box<CdcClient<MockCluster>>),
  /// Real gRPC TiCDC stream.
  Grpc(Box<CdcClient<GrpcCdcSource>>),
}

impl InfraCdc {
  async fn poll(&mut self) -> KvResult<CdcBatch> {
    match self {
      Self::Mock(client) => client.poll().await,
      Self::Grpc(client) => client.poll().await,
    }
  }
}

/// Embedded engine instance owning the Infra core and the SQL worker topology.
pub struct AnyDbInstance {
  cfg: AnyDbConfig,
  core_li: Vec<CoreSpec>,
  engine: Rc<EngineCtx>,
  auth: EmbedAuthLookup,
  default_auth: SessionIdentity,
  default_bypass_rls: bool,
  mesh: CrossCore,
  usage_tx: MAsyncTx<mpmc::Ring<UsageFlushMsg>>,
  usage_rx: MAsyncRx<mpmc::Ring<UsageFlushMsg>>,
  control_tx: MAsyncTx<mpsc::Ring<WorkerReq>>,
  control_rx: AsyncRx<mpsc::Ring<WorkerReq>>,
  /// Catalog CDC feed of the Infra core.
  cdc: Option<InfraCdc>,
  /// Last commit timestamp consumed from the feed.
  cdc_checkpoint: u64,
  /// Merged per-`(tenant, db, window)` billing slices waiting for the next usage-lease write.
  usage_pending_map: HashMap<(u64, u64, u64), UsageFlushMsg>,
  /// Cumulative per-`(tenant, db, window)` billing slices compacted by this instance.
  usage_total_map: HashMap<(u64, u64, u64), UsageFlushMsg>,
  /// Cross-engine usage rollup served by `/v1/usage`.
  usage_rollup: Rc<RefCell<UsageRollup>>,
  /// Monotonic lease epoch held by the embedded coordinator.
  gc_lease_epoch: u64,
  /// Process-unique GC lease holder nonce.
  gc_owner_id: LeaseOwnerId,
  /// Last timestamp (ms) when GC lease acquisition/drain ran.
  last_gc_ms: u64,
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
      plugin_set: builtin_plugin_set(),
    }
  }

  /// Controls whether feature-enabled built-in extensions (`pg_trgm`, `pgvector`, etc.) are included.
  #[must_use]
  pub fn with_default_builtins(mut self, enabled: bool) -> Self {
    if enabled {
      self.plugin_set = builtin_plugin_set();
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

  /// Registers a custom Rust [`PgPlugin`] as available for `CREATE EXTENSION` (or auto-install).
  #[must_use]
  pub fn with_plugin<P>(mut self, plugin: P) -> Self
  where
    P: PgPlugin + Clone + Send + Sync + 'static,
  {
    self.plugin_set = self.plugin_set.with_plugin(plugin);
    self
  }

  /// Registers a custom Rust [`PgPlugin`] and automatically installs it on core boot.
  #[must_use]
  pub fn with_auto_plugin<P>(mut self, plugin: P) -> Self
  where
    P: PgPlugin + Clone + Send + Sync + 'static,
  {
    self.plugin_set = self.plugin_set.with_auto_plugin(plugin);
    self
  }

  /// Registers a per-core factory for plugins holding `!Send` / `Rc` state.
  #[must_use]
  pub fn with_plugin_factory<P, F>(mut self, factory: F) -> Self
  where
    P: PgPlugin + 'static,
    F: Fn() -> P + Send + Sync + 'static,
  {
    self.plugin_set = self.plugin_set.with_plugin_factory(factory);
    self
  }

  /// Registers a per-core factory whose plugin is automatically installed on core boot.
  #[must_use]
  pub fn with_auto_plugin_factory<P, F>(mut self, factory: F) -> Self
  where
    P: PgPlugin + 'static,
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
  /// Returns a configuration, topology, catalog, plugin or mesh failure.
  pub async fn build(self) -> Result<AnyDbInstance> {
    AnyDbInstance::build_with_plugins(self.cfg, &self.plugin_set).await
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
  /// Returns a configuration, topology, catalog or mesh failure. A second live
  /// instance in the same process reports [`Error::DuplicateInstance`].
  pub async fn new(cfg: AnyDbConfig) -> Result<Self> {
    Self::builder(cfg).build().await
  }

  /// Boots an embedded instance applying `plugin_set` during engine initialization.
  async fn build_with_plugins(cfg: AnyDbConfig, plugin_set: &PluginSet) -> Result<Self> {
    let cfg = cfg.validate()?;
    let guard = SingletonGuard::acquire()?;
    let core_li = select_core_li(&cfg)?;
    let engine = Rc::new(if cfg.is_mock() {
      let ctx = EngineCtx::new_mock(&cfg)?;
      ctx.apply_plugin_set(plugin_set)?;
      ctx
    } else {
      let ctx = EngineCtx::new_real(&cfg).await?;
      ctx.apply_plugin_set(plugin_set)?;
      let _ = ctx.reload_embed_meta().await?;
      ctx
    });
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
    let auth = EmbedAuthLookup::new(
      Rc::clone(&engine.catalog),
      Rc::clone(&engine.dir),
      Some(DEFAULT_TENANT),
    )
    .with_engine(Rc::clone(&engine));
    let default_auth = session_auth(&tenant, &database, &role);
    let default_bypass_rls = role.bypass_rls;
    let mesh = CrossCore::new(core_li.len())?;
    let (usage_tx, usage_rx) = mpmc::bounded_async(USAGE_RING_CAP);
    let (control_tx, control_rx) = mpsc::bounded_async(CONTROL_RING_CAP);
    engine.set_usage_tx(usage_tx.clone());
    let cdc = build_infra_cdc(&cfg, &engine);
    Ok(Self {
      cfg,
      core_li,
      engine,
      auth,
      default_auth,
      default_bypass_rls,
      mesh,
      usage_tx,
      usage_rx,
      control_tx,
      control_rx,
      cdc,
      cdc_checkpoint: 0,
      usage_pending_map: HashMap::default(),
      usage_total_map: HashMap::default(),
      usage_rollup: Rc::new(RefCell::new(UsageRollup::new())),
      gc_lease_epoch: 1,
      gc_owner_id: LeaseOwnerId::generate(),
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
  pub const fn auth(&self) -> &EmbedAuthLookup {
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
    self.mesh.broadcast(msg)
  }

  /// Number of invalidation messages the Infra core published.
  #[inline]
  pub const fn invalidation_cnt(&self) -> u64 {
    self.mesh.broadcast_cnt
  }

  /// Drains the invalidations parked for one SQL worker.
  pub fn drain_invalidation(&self, core: usize) -> Vec<CatalogInvalidation> {
    self.mesh.drain(core)
  }

  /// Queues one usage slice for the Infra core without allocating.
  pub fn flush_usage(&self, msg: UsageFlushMsg) -> bool {
    self.usage_tx.try_send(msg).is_ok()
  }

  /// Drains the usage slices received by the Infra core.
  pub fn drain_usage(&self) -> Vec<UsageFlushMsg> {
    let mut out = Vec::new();
    while let Ok(msg) = self.usage_rx.try_recv() {
      out.push(msg);
    }
    out
  }

  /// Drains the usage queue and folds each slice into its `(tenant_id, db_id, window_start_ms)` bucket.
  ///
  /// This is one tick of the Infra core's `SYS_USAGE_LEASE` compactor.
  pub fn compact_usage(&mut self) -> u64 {
    let mut flush_cnt = 0_u64;
    let mut rollup = self.usage_rollup.borrow_mut();
    while let Ok(msg) = self.usage_rx.try_recv() {
      fold_usage_into(&mut self.usage_pending_map, msg);
      fold_usage_into(&mut self.usage_total_map, msg);
      rollup.ingest(msg.into());
      flush_cnt = flush_cnt.saturating_add(1);
    }
    flush_cnt
  }

  /// Aggregate billing counters accumulated across compacted buckets.
  #[must_use]
  pub fn usage_total(&self) -> UsageFlushMsg {
    let mut agg = UsageFlushMsg::default();
    for msg in self.usage_total_map.values() {
      if agg.tenant_id == 0 {
        agg.tenant_id = msg.tenant_id;
        agg.db_id = msg.db_id;
        agg.node_id = msg.node_id;
        agg.window_start_ms = msg.window_start_ms;
      }
      agg.merge(*msg);
    }
    agg
  }

  /// Compacted billing slice accumulated specifically for `(tenant_id, db_id)`.
  #[must_use]
  pub fn usage_for(&self, tenant_id: TenantId, db_id: DatabaseId) -> UsageFlushMsg {
    let mut out = UsageFlushMsg {
      tenant_id: tenant_id.get(),
      db_id: db_id.get(),
      ..UsageFlushMsg::default()
    };
    for (&(tid, did, _), msg) in &self.usage_total_map {
      if tid == tenant_id.get() && did == db_id.get() {
        if out.node_id == 0 {
          out.node_id = msg.node_id;
          out.window_start_ms = msg.window_start_ms;
        }
        out.merge(*msg);
      }
    }
    out
  }

  /// Shared cross-engine usage rollup served by the admin endpoint.
  #[inline]
  pub fn usage_rollup(&self) -> Rc<RefCell<UsageRollup>> {
    Rc::clone(&self.usage_rollup)
  }

  /// Whether [`Self::shutdown`] has completed.
  #[inline]
  pub const fn is_shutdown(&self) -> bool {
    self.shutdown
  }

  /// One tick of the Infra core: catalog CDC invalidation broadcast, billing
  /// compaction, `SYS_GC_LEASE` acquisition + safe-point drain and worker
  /// control requests.
  ///
  /// # Errors
  ///
  /// Returns the CDC, catalog lease or GC failure.
  pub async fn infra_tick(&mut self) -> Result<usize> {
    if self.shutdown {
      return Ok(0);
    }
    let mut sent = 0_usize;
    if let Some(cdc) = &mut self.cdc {
      let batch = cdc.poll().await.map_err(Error::Kv)?;
      for event in &batch.event_li {
        if let Some(msg) = MetaStream::invalidation(event) {
          self.engine.bump_catalog_epoch();
          sent = sent.saturating_add(self.mesh.broadcast(msg));
        }
        self.cdc_checkpoint = self.cdc_checkpoint.max(event.commit_ts);
      }
    }
    let _ = self.compact_usage();
    let pending: Vec<UsageFlushMsg> = self
      .usage_pending_map
      .drain()
      .map(|(_, slice)| slice)
      .collect();
    for slice in pending {
      persist_usage_slice(&self.engine, slice).await?;
    }
    for req in self.drain_worker_req() {
      if req.kind == 3 {
        let _ = req.seq;
      }
    }
    let keyspace_id = self.engine.keyspace.id().get();
    let now_ms = unix_now_ms();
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
          if let Some(pd) = &self.engine.real_pd {
            let _ = advance_drain_queue(self.engine.gc_queue(), &gc, pd.as_ref(), &backend, policy)
              .await?;
          } else {
            let _ = advance_drain_queue(
              self.engine.gc_queue(),
              &gc,
              &self.engine.cluster,
              &backend,
              policy,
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
    let _ = self.compact_usage();
    let pending: Vec<UsageFlushMsg> = self
      .usage_pending_map
      .drain()
      .map(|(_, slice)| slice)
      .collect();
    for slice in pending {
      persist_usage_slice(&self.engine, slice).await?;
    }
    let _ = self.drain_worker_req();
    self.engine.stop_all_subscription();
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
    let mut out = Vec::new();
    while let Ok(req) = self.control_rx.try_recv() {
      out.push(req);
    }
    out
  }

  /// Opens an embedded session for the default login.
  ///
  /// # Errors
  ///
  /// Returns the auto-increment cache construction failure.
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
    let _ = &self.cfg;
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

/// Builds one owned query outcome from a borrowed executor output.
pub fn own_output(out: ExecOutput<'_>) -> QueryOutcome {
  match out {
    ExecOutput::Command { cmd_tag } => QueryOutcome {
      col_li: Vec::new(),
      row_li: Vec::new(),
      tag: cmd_tag.into_owned(),
      suspended: false,
    },
    ExecOutput::RowSet(batch) => QueryOutcome {
      col_li: batch.col_li.iter().map(|col| col.name.to_owned()).collect(),
      row_li: batch
        .row_li
        .iter()
        .map(|row| row.iter().map(|value| value.map(<[u8]>::to_vec)).collect())
        .collect(),
      tag: batch.cmd_tag.into_owned(),
      suspended: batch.suspended,
    },
    ExecOutput::CopyIn { .. } => QueryOutcome {
      col_li: vec![String::from("COPY")],
      row_li: Vec::new(),
      tag: String::from("COPY 0"),
      suspended: false,
    },
    ExecOutput::CopyOut(start) => QueryOutcome {
      col_li: vec![String::from("COPY")],
      row_li: Vec::new(),
      tag: start.cmd_tag.into_owned(),
      suspended: false,
    },
  }
}

/// Embedded SQL handle pinned to one worker reactor.
///
/// The handle is `!Send`: a session buffer is borrowed by the executor and must
/// never move to another core.
pub struct SessionHandle {
  session: EmbedSqlSession,
  _not_send: PhantomData<Rc<()>>,
}

impl SessionHandle {
  /// Wraps one authenticated session.
  #[must_use]
  pub fn new(engine: Rc<EngineCtx>, auth: SessionIdentity, bypass_rls: bool) -> Self {
    Self {
      session: EmbedSqlSession::new(engine, auth).with_bypass_rls(bypass_rls),
      _not_send: PhantomData,
    }
  }

  /// Authentication facts of the bound session.
  #[inline]
  pub const fn auth(&self) -> &SessionIdentity {
    self.session.auth()
  }

  /// Current transaction status.
  #[inline]
  pub fn txn_status(&self) -> TransactionStatus {
    self.session.txn_status()
  }

  /// Session-requested timeouts before policy resolution.
  #[inline]
  pub fn timeout_cfg(&self) -> TimeoutCfg {
    self.session.timeout_cfg()
  }

  /// Effective timeouts after the four policy layers.
  #[inline]
  pub fn effective_timeout(&self) -> EffectiveTimeout {
    self.session.effective_timeout()
  }

  /// Tenant currently selected.
  #[inline]
  pub const fn tenant_id(&self) -> TenantId {
    self.session.auth().tenant_id
  }

  /// Database currently selected.
  #[inline]
  pub const fn database_id(&self) -> DatabaseId {
    self.session.auth().db_id
  }

  /// Role currently selected.
  #[inline]
  pub const fn role_id(&self) -> RoleId {
    self.session.auth().role_id
  }

  /// Notifications delivered to this session by `NOTIFY`.
  pub fn take_notification_li(&mut self) -> Vec<(String, String)> {
    self.session.take_notification_li()
  }

  /// Routes one key through the hash partition directory of `table`.
  ///
  /// Returns `None` when the table is not declaratively partitioned.
  pub fn partition_for(&self, table: &str, key: i64) -> Option<CoreResult<i64, String>> {
    self.session.partition_for(table, key)
  }

  /// Evaluates the row-security policies of `table` for the session role.
  pub fn rls_visible(
    &self,
    table: &str,
    cmd: RlsCmd,
    pred_li: &[(&str, bool)],
  ) -> Option<CoreResult<bool, String>> {
    self.session.rls_visible(table, cmd, pred_li)
  }

  /// Executes one statement and owns its result.
  ///
  /// # Errors
  ///
  /// Returns the PostgreSQL diagnostic of the statement.
  pub async fn execute(&mut self, sql: &str) -> PgResult<QueryOutcome> {
    Box::pin(async move {
      let budget = self.session.budget_at(Instant::now());
      let abort = AbortSource::new();
      let token = abort.token();
      let out = self.session.execute_simple(sql, budget, &token).await?;
      match out.into_iter().next() {
        Some(ExecOutput::CopyOut(start)) => {
          let binary = start.binary;
          let tag = start.cmd_tag.into_owned();
          let mut row_li = Vec::new();
          loop {
            let Some(mut chunk) = self.session.next_copy_out(budget, &token).await? else {
              break;
            };
            if !binary && chunk.last() == Some(&b'\n') {
              chunk.pop();
            }
            row_li.push(vec![Some(chunk)]);
          }
          Ok(QueryOutcome {
            col_li: vec![String::from("COPY")],
            row_li,
            tag,
            suspended: false,
          })
        }
        other => Ok(other.map_or_else(QueryOutcome::default, own_output)),
      }
    })
    .await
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

#[inline]
/// Advances and drains `GcQueue` without holding a `RefCell` borrow across `.await`.
async fn advance_drain_queue<P: GcPd, B: KvClient>(
  slot: &RefCell<GcQueue>,
  gc: &GcCoordinator,
  pd: &P,
  backend: &B,
  policy: GcAdvance,
) -> DdlResult<usize> {
  let mut taken = take(&mut *slot.borrow_mut());
  let res = taken
    .advance_and_drain(gc, pd, backend, policy, TimeoutBudget::empty())
    .await;
  *slot.borrow_mut() = taken;
  res
}

fn build_infra_cdc(cfg: &AnyDbConfig, engine: &EngineCtx) -> Option<InfraCdc> {
  if !cfg.cdc_enabled {
    return None;
  }
  if let Some(client) = &engine.real_client {
    let src =
      GrpcCdcSource::new(client.grpc_channel(), client.cluster_id()).with_kv(client.clone());
    Some(InfraCdc::Grpc(Box::new(CdcClient::subscribe(
      src,
      engine.keyspace.clone(),
      0,
      true,
      false,
    ))))
  } else {
    Some(InfraCdc::Mock(Box::new(CdcClient::subscribe(
      engine.cluster.clone(),
      engine.keyspace.clone(),
      0,
      true,
      false,
    ))))
  }
}

/// Encodes one usage slice into fixed big-endian fields for `SYS_USAGE_*` storage.
fn encode_usage_slice(msg: UsageFlushMsg) -> [u8; 80] {
  let mut out = [0_u8; 80];
  out[0..8].copy_from_slice(&msg.node_id.to_be_bytes());
  out[8..16].copy_from_slice(&msg.tenant_id.to_be_bytes());
  out[16..24].copy_from_slice(&msg.db_id.to_be_bytes());
  out[24..32].copy_from_slice(&msg.sql_cpu_us.to_be_bytes());
  out[32..40].copy_from_slice(&msg.tikv_cpu_us.to_be_bytes());
  out[40..48].copy_from_slice(&msg.processed_key_cnt.to_be_bytes());
  out[48..56].copy_from_slice(&msg.processed_byte_cnt.to_be_bytes());
  out[56..64].copy_from_slice(&msg.write_byte_cnt.to_be_bytes());
  out[64..72].copy_from_slice(&msg.request_cnt.to_be_bytes());
  out[72..80].copy_from_slice(&msg.window_start_ms.to_be_bytes());
  out
}

/// Persists compacted billing usage to `SYS_USAGE_CURRENT`, `SYS_USAGE_BUCKET` and `SYS_USAGE_LEASE`.
async fn persist_usage_slice(engine: &EngineCtx, msg: UsageFlushMsg) -> Result<()> {
  let raw = encode_usage_slice(msg).to_vec();
  let cur_key = usage_current_key(msg.tenant_id, msg.db_id, msg.node_id);
  let bucket_hour = msg.window_start_ms / 3_600_000;
  let bucket_key = usage_bucket_key(msg.tenant_id, msg.db_id, bucket_hour, msg.node_id);
  let lease_key = usage_lease_key(msg.tenant_id, msg.db_id, msg.node_id);
  let lease_val = unix_now_ms().to_be_bytes().to_vec();
  engine
    .catalog
    .put_raw_li(
      &[
        (cur_key, raw.clone()),
        (bucket_key, raw),
        (lease_key, lease_val),
      ],
      TimeoutBudget::empty(),
    )
    .await?;
  engine.record_usage_compaction(msg);
  Ok(())
}
