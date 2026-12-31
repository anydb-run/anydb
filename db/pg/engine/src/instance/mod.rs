//! Per-process engine instance and the `N + 1` core topology.

use core::future::Future;
use std::io;

use cdc::CatalogFeed;
mod builder;
mod cdc;
mod gc_maint;
mod index_recovery;
pub mod infra;
mod renew;
mod session;
pub mod topology;
mod watch;
pub(crate) mod watermark;

use core::cell::Cell;
use std::{collections::VecDeque, path::PathBuf, rc::Rc, time::Duration};

use anydb_base::{Error as BaseError, LeaseOwnerId, TimeoutBudget, Tso, now_instant};
use anydb_catalog::CatalogInvalidation;
use anydb_cdc::{InvalidationKey, WatchEvent, WatchKind, WatchPayload};
use anydb_ddl::GcRun;
use anydb_pg_proto::PgResult;
use anydb_plugin_core::PluginSet;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::{EngineAuthSpi, EngineLoginReq, SessionIdentity, TenantPlaneSpi};
use anydb_spi_type::EngineId;
use anydb_usage::{KvUsageStore, UsageCollector, channel_pair};
use hio_chan::{AsyncRx, MAsyncTx, mpsc};
use hio_exec::{sleep, spawn_local};
use hio_mesh::{MeshError, MeshSpscMatrix};
use hio_sync::AbortSource;
use hio_trait::{Placement, Topology};
pub use session::{BindParam, SessionHandle, TypedQueryOutcome, decode_pg_bytea_text, own_output};
pub use topology::InvalidationRx;
use topology::{
  CONTROL_RING_CAP, MESH_RING_CAP, USAGE_RING_CAP, pin_verify, probe, usage_flush_budget,
  usage_flush_budget_for,
};

use crate::{
  AnyDbConfig, Error, Result,
  cdc_feed::{BackgroundCdcFeed, CdcFeedSpi, CdcOpen, advance_gc, coalesce_batch_invalidation_li},
  tier2::HioSpill,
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
    Some(now_instant() + Duration::from_millis(INFRA_RPC_TIMEOUT_MS)),
    None,
    None,
  )
}

/// Engine boot and plugin wiring of one topology run.
pub struct TopologyRuntime<'a, Boot> {
  /// Plugin set applied to every SQL worker core.
  pub plugin_set: &'a PluginSet,
  /// Per-core engine factory.
  pub boot: Boot,
}

use crate::{
  auth::{PgOrgAuth, auth_diag},
  engine::{EngineCtx, NodeCoreSlot, RuntimeInvalidation},
  sql::{pinned, util::unix_now_ms},
};

/// Org created for an embedded instance that starts from an empty cluster.
pub const DEFAULT_ORG: &str = "default";
/// Lease TTL granted to the active GC coordinator core (in milliseconds).
pub(crate) const GC_LEASE_TTL_MS: u64 = 60_000;
/// Safety-point barrier TTL passed to `GcAdvance`, in seconds.
///
/// The cluster metadata coordinator interprets the barrier lease in seconds, so the value must not carry the
/// millisecond TTL of the local `SYS_GC_LEASE` row.
pub(crate) const GC_ADVANCE_TTL_SEC: i64 = 60;
/// Minimum interval between GC lease renewal and safe-point drain ticks.
pub(crate) const GC_LEASE_RENEW_INTERVAL_MS: u64 = 20_000;
/// Database created for an embedded instance.
pub const DEFAULT_DATABASE: &str = "anydb";
/// PostgreSQL maintenance database expected by upstream clients and admin tools.
pub const DEFAULT_PG_DATABASE: &str = "postgres";
/// Compatibility database expected by upstream PostgreSQL fuzz drivers.
pub(crate) const DEFAULT_TEST_DATABASE: &str = "test";
/// Login role created for an embedded instance.
pub const DEFAULT_ROLE: &str = "anydb";

/// Worker request forwarded to the Infra core.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WorkerReq {
  /// Worker core that submitted the request.
  pub worker: u32,
  /// Request family: 1 starts a subscription, 2 stops one, 3 queues GC.
  pub kind: u8,
  /// Org of the request.
  pub org_id: u64,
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
/// The backend and CDC feed body are static generics with production defaults,
/// so a boot path may inject the simulator or a recording source without naming
/// any storage enum.
pub struct AnyDbInstance<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
  S: CdcFeedSpi = BackgroundCdcFeed,
> {
  cfg: AnyDbConfig,
  core_li: Vec<CoreSpec>,
  engine: Rc<EngineCtx<B, P>>,
  /// Registration guard of this core in the node watermark registry.
  _node_core_slot: NodeCoreSlot,
  auth: PgOrgAuth<B, P>,
  default_auth: Option<SessionIdentity>,
  default_bypass_rls: bool,
  /// Directed invalidation mesh of the Infra core.
  watch: MeshSpscMatrix<WatchEvent>,
  /// One cache fence and at most one batch of revocations per slow worker.
  watch_dirty_li: Vec<VecDeque<(InvalidationKey, Tso)>>,
  /// Number of invalidation messages the Infra core published.
  invalidation_cnt: u64,
  /// Collector that folds worker raw batches into durable hourly rows.
  usage_collector: UsageCollector,
  /// KV-backed usage store of this instance.
  usage_store: KvUsageStore<B>,
  /// Cancellation source bounding each usage flush.
  usage_abort: AbortSource,
  /// Cancellation source stopping the background advisory-lease renewal.
  advisory_abort: AbortSource,
  /// Cancellation source stopping the background index recovery task.
  ddl_abort: AbortSource,
  control_tx: MAsyncTx<mpsc::Ring<WorkerReq>>,
  control_rx: AsyncRx<mpsc::Ring<WorkerReq>>,
  /// Mandatory catalog CDC feed of the Infra core.
  cdc: cdc::CatalogFeed<S>,
  /// Monotonic lease epoch held by the embedded coordinator.
  gc_lease_epoch: u64,
  /// Streaming cursor retained across SSI epoch GC ticks.
  gc_ssi_cursor: infra::SsiGcCursor,
  /// Low-frequency GC lease state and resumable cleanup cursors.
  gc_maint: gc_maint::MaintCursorState,
  /// Process-unique GC lease holder nonce.
  gc_owner_id: LeaseOwnerId,
  /// Last timestamp (ms) when GC lease acquisition/drain ran.
  last_gc_ms: u64,
  shutdown: bool,
  _guard: SingletonGuard,
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static, S: CdcFeedSpi>
  AnyDbInstance<B, P, S>
{
  /// Boots an embedded instance over an already built static engine.
  ///
  /// The caller owns engine construction, so an injected backend never has to
  /// be expressed as a storage enum.
  ///
  /// # Errors
  ///
  /// Returns a configuration, topology, catalog, plugin or watcher failure. A
  /// second live instance in the same process reports
  /// [`Error::DuplicateInstance`].
  pub async fn from_engine(
    cfg: AnyDbConfig,
    engine: EngineCtx<B, P>,
    plugin_set: &PluginSet,
    cdc_start_ts: Tso,
  ) -> Result<Self>
  where
    S: CdcOpen<B>,
  {
    pinned(|| Self::from_engine_opt(cfg, engine, plugin_set, cdc_start_ts, true)).await
  }

  /// Boots an instance over an already built engine with optional default catalog seeding.
  ///
  /// Passing `seed = false` leaves the tenant root uninitialized so `admin_uds`
  /// bootstrap can enforce its startup gate on a fresh cluster.
  ///
  /// # Errors
  ///
  /// Returns a configuration, topology, catalog, plugin or watcher failure. A
  /// second live instance in the same process reports
  /// [`Error::DuplicateInstance`].
  pub async fn from_engine_opt(
    cfg: AnyDbConfig,
    engine: EngineCtx<B, P>,
    plugin_set: &PluginSet,
    cdc_start_ts: Tso,
    seed: bool,
  ) -> Result<Self>
  where
    S: CdcOpen<B>,
  {
    let cfg = cfg.validate()?;
    let guard = SingletonGuard::acquire()?;
    let core_li = select_core_li(&cfg)?;
    engine.apply_plugin_set(plugin_set)?;
    let node_core_slot = engine.register_applied_control_watermark();
    let engine = Rc::new(engine);
    let (default_auth, default_bypass_rls) = if seed {
      let (auth, bypass_rls) = pinned(|| builder::bootstrap_default_catalog(&engine)).await?;
      (Some(auth), bypass_rls)
    } else {
      (None, false)
    };
    let auth = PgOrgAuth::new(Rc::clone(&engine), Some(DEFAULT_ORG));
    let watch = MeshSpscMatrix::new(core_li.len(), MESH_RING_CAP)?;
    let watch_dirty_li = vec![VecDeque::new(); core_li.len()];
    let (usage_sender, usage_receiver) = channel_pair(USAGE_RING_CAP);
    let usage_sink = usage_sender.sink();
    engine.set_usage_sink(usage_sink.clone());
    let cdc = CatalogFeed::open(&engine, cdc_start_ts, cdc_start_ts)?;
    let usage_store = engine.usage_store()?;
    let usage_abort = AbortSource::new();
    let usage_collector = usage_receiver
      .into_collector(engine.node_id.get())
      .with_engine(EngineId::PG);
    let (control_tx, control_rx) = mpsc::bounded_async(CONTROL_RING_CAP);
    // Advisory leases outlive individual statements, so this core renews them
    // on the engine lifecycle instead of only at statement boundaries.
    let advisory_abort = AbortSource::new();
    {
      let renew_engine = Rc::clone(&engine);
      let renew_stop = advisory_abort.token();
      spawn_local(run_advisory_renewal(renew_engine, async move {
        renew_stop.aborted().await
      }));
    }
    let ddl_abort = AbortSource::new();
    {
      let recovery_engine = Rc::clone(&engine);
      let recovery_stop = ddl_abort.token();
      spawn_local(pinned(|| {
        index_recovery::run(recovery_engine, recovery_stop)
      }));
    }
    spawn_local(async {
      if let Err(err) = HioSpill::sweep_default_orphans().await {
        log::warn!("startup orphan spill sweep failed: {err}");
      }
    });
    let gc_owner_id = engine.gc_lease_owner_id();
    Ok(Self {
      cfg: cfg.into_inner(),
      core_li,
      engine,
      _node_core_slot: node_core_slot,
      auth,
      default_auth,
      default_bypass_rls,
      watch,
      watch_dirty_li,
      invalidation_cnt: 0,
      usage_collector,
      usage_store,
      usage_abort,
      advisory_abort,
      ddl_abort,
      control_tx,
      control_rx,
      cdc,
      gc_lease_epoch: 1,
      gc_ssi_cursor: infra::SsiGcCursor::default(),
      gc_maint: gc_maint::MaintCursorState::default(),
      gc_owner_id,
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
    self.cfg.shared.worker_core_cnt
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
  pub const fn auth(&self) -> &PgOrgAuth<B, P> {
    &self.auth
  }

  /// Engine context of this instance.
  #[inline]
  pub fn engine(&self) -> &EngineCtx<B, P> {
    &self.engine
  }

  /// Shared engine handle used to open sessions and core servers.
  #[inline]
  pub fn engine_handle(&self) -> Rc<EngineCtx<B, P>> {
    Rc::clone(&self.engine)
  }

  /// Opens an embedded session for the default login.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Runtime`] when the instance booted without default catalog
  /// seeding, or the session construction failure.
  pub fn session(&self) -> Result<SessionHandle<B, P>> {
    let default_auth = self.default_auth.clone().ok_or_else(|| {
      Error::Runtime(Box::new(String::from(
        "embedded session unavailable: instance booted without catalog seed",
      )))
    })?;
    Ok(SessionHandle::new(
      Rc::clone(&self.engine),
      default_auth,
      self.default_bypass_rls,
    ))
  }

  /// Opens an embedded session for an explicit org, database and role.
  /// Returns the lookup failure of an unknown org or role.
  pub async fn session_as(
    &mut self,
    org: &str,
    database: &str,
    role: &str,
  ) -> PgResult<SessionHandle<B, P>> {
    let req = EngineLoginReq {
      engine_id: EngineId::PG,
      principal_name: role,
      database_name: database,
      tenant_hint: Some(org),
      sni_host: None,
      is_tls: false,
      default_tenant: Some(DEFAULT_ORG),
    };
    let abort = AbortSource::new();
    let token = abort.token();
    let lookup = self
      .auth
      .resolve_auth(&req, None, &token)
      .await
      .map_err(|err| auth_diag(BaseError::Io(io::Error::other(err.to_string()))))?;
    if lookup.identity.principal_id.get() == 0 {
      return Err(auth_diag(BaseError::Auth));
    }
    let admitted = self
      .engine
      .validate_session_access(&lookup.identity, false, TimeoutBudget::empty())
      .await?;
    Ok(SessionHandle::admitted(
      Rc::clone(&self.engine),
      lookup.identity,
      lookup.bypass_rls,
      admitted,
    ))
  }

  /// Retries the final shutdown usage flush across bounded transient backend errors.
  async fn flush_usage_for_shutdown(&mut self) -> Result<()> {
    const MAX_ATTEMPTS: u32 = 5;
    const RETRY_DELAY: Duration = Duration::from_millis(50);
    let mut attempt = 0_u32;
    loop {
      match self.flush_usage_store(true).await {
        Ok(_) => return Ok(()),
        Err(err) if err.is_transient_infra() && attempt + 1 < MAX_ATTEMPTS => {
          attempt = attempt.saturating_add(1);
          sleep(RETRY_DELAY).await;
        }
        Err(err) => return Err(err),
      }
    }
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

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static, S: CdcFeedSpi> Drop
  for AnyDbInstance<B, P, S>
{
  fn drop(&mut self) {
    // Embedded sessions can outlive the instance owning the receiver.
    self.engine.runtime.usage_sink.borrow_mut().take();
    self.usage_abort.abort();
    self.advisory_abort.abort();
    self.ddl_abort.abort();
    self.cdc.abort();
  }
}

use builder::select_core_li;
/// Builds the immutable facts of one seeded session.
pub use builder::{AnyDbBuilder, is_tenant_spi_conflict};

/// Runs the background advisory-lease renewal loop of one engine core until
/// `stop` resolves.
///
/// The interval between two renewals comes from
/// [`AnyDbConfig::advisory_renew_interval_ms`]; the loop itself parks while the
/// core holds no lease, so an idle core issues no renewal write.
pub async fn run_advisory_renewal<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: Rc<EngineCtx<B, P>>,
  stop: impl Future<Output = ()>,
) {
  renew::run_advisory_renewal(engine, stop).await;
}
