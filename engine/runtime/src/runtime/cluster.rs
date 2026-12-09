//! Protocol-neutral cluster runtime: keyspaces, catalog, tenants and usage.
//!
//! One compute node owns exactly one runtime per core. It resolves the API v2
//! keyspace views once, then hands out the catalog, tenant store, usage ring and
//! CDC feed handles a protocol server needs. Nothing in this module depends on a
//! wire protocol, so the PostgreSQL, MariaDB, Oracle and Valkey front ends all
//! build on the same assembly.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::{EngineKind, KeyspaceSlot, LeaseOwnerId, Tso};
use anydb_catalog::Catalog;
use anydb_cdc::PipelineCfg;
use anydb_ddl::GcQueue;
#[cfg(feature = "mock")]
use anydb_kv::MockCluster;
use anydb_kv::{
  ClusterBackend, GcCoordinator, GcPd, KeyspaceCodec, KvBackend, KvClient, PdClient, TiKvTransport,
};
use anydb_net::{CancelHub, CancelPort, CancelRegistry};
use anydb_tenant::{TenantPlane, TiKvTenantStore};
use anydb_usage::{TiKvUsageStore, UsageReceiver, UsageRollup, UsageSender, channel_pair};
use ihash::{HashSet, HashSetExt};

use super::{
  cdc::{CdcFeedSpi, FeedKind, RuntimeCdcFeed},
  gc::CatalogGcQueue,
  keyspace::CoreKeyspaceSet,
  safepoint::RuntimeGc,
};
use crate::{
  config::AnyDbConfig,
  error::{Error, Result},
};

/// Tenant plane bound to one core's `<prefix>_sys` control plane.
pub type CoreTenantPlane<B = KvBackend> = TenantPlane<TiKvTenantStore<B>, TiKvTenantStore<B>>;

/// Builds one CDC feed over a resolved keyspace view.
///
/// The runtime stores this factory instead of matching a storage enum, so a
/// generic backend keeps its static dispatch and a caller can inject a source
/// the engine does not know about. The feed body defaults to [`FeedKind`] and
/// any static [`CdcFeedSpi`] implementation may replace it.
pub type CdcFactory<B, S = FeedKind> =
  fn(&B, &KeyspaceCodec, PipelineCfg) -> Result<RuntimeCdcFeed<S>>;

/// Node-local cluster runtime shared by every engine front end.
///
/// The backend, GC source and CDC feed body are static generics with
/// production defaults, so a caller keeps `CoreClusterRuntime` until it
/// injects another cluster or feed source.
pub struct CoreClusterRuntime<
  B: KvClient = KvBackend,
  G: GcPd = RuntimeGc,
  S: CdcFeedSpi = FeedKind,
> {
  /// Compute-node identifier stamped into usage and lease rows.
  pub(crate) node_id: u32,
  /// Resolved API v2 keyspace views.
  pub(crate) keyspace: CoreKeyspaceSet<B>,
  /// PD client of a real cluster; `None` for an injected set.
  pub(crate) real_pd: Option<Rc<PdClient>>,
  /// Shared per-core TiKV transport of a real cluster.
  pub(crate) transport: Option<TiKvTransport>,
  /// Catalog bound to the control-plane keyspace.
  pub(crate) catalog: Rc<Catalog<B>>,
  /// Cross-engine usage rollup exposed by the admin surface.
  pub(crate) usage_rollup: Rc<RefCell<UsageRollup>>,
  /// Catalog rows awaiting safe-point destruction.
  pub(crate) gc_queue: RefCell<CatalogGcQueue>,
  /// GC safe-point and barrier control plane.
  pub(crate) gc: Rc<G>,
  /// Builder of a CDC feed over one resolved keyspace view.
  pub(crate) cdc_factory: Option<CdcFactory<B, S>>,
}

/// Cluster runtime of one [`ClusterBackend`] over one static CDC feed body.
///
/// Every associated type of the backend is threaded into the generic runtime,
/// so a deployment names one backend and keeps monomorphised calls.
pub type ClusterRuntimeOf<C, S = FeedKind> =
  CoreClusterRuntime<<C as ClusterBackend>::Kv, <C as ClusterBackend>::Gc, S>;

/// Keyspace set of one [`ClusterBackend`] over its transaction client.
pub type KeyspaceSetOf<C> = CoreKeyspaceSet<<C as ClusterBackend>::Kv>;

impl CoreClusterRuntime<KvBackend, RuntimeGc, FeedKind> {
  /// Connects to a real PD/TiKV cluster and resolves every enabled keyspace.
  ///
  /// # Errors
  ///
  /// Returns a PD connection, keyspace resolution, transport or catalog
  /// failure.
  pub async fn connect_real(cfg: &AnyDbConfig, enabled_li: &[EngineKind]) -> Result<Self> {
    if cfg.pd_endpoint_li.is_empty() {
      return Err(Error::Config(String::from(
        "pd_endpoint_li must not be empty",
      )));
    }
    let pd = Rc::new(
      PdClient::connect_li(cfg.pd_endpoint_li.clone(), Default::default())
        .await
        .map_err(Error::Kv)?,
    );
    let keyspace = CoreKeyspaceSet::connect_real(cfg, enabled_li, &pd).await?;
    let transport = keyspace.transport().cloned();
    let catalog = Rc::new(Catalog::new(keyspace.sys().clone())?);
    let node_id = cfg.node_id.unwrap_or_else(unique_node_id);
    log::debug!(
      "anydb: cluster runtime node {node_id} resolved {} engine keyspaces",
      keyspace.enabled_engine_li().count()
    );
    let gc = Rc::new(RuntimeGc::Real(Rc::clone(&pd)));
    Ok(Self {
      node_id,
      keyspace,
      real_pd: Some(pd),
      transport,
      catalog,
      usage_rollup: Rc::new(RefCell::new(UsageRollup::new())),
      gc_queue: RefCell::new(GcQueue::new()),
      gc,
      cdc_factory: Some(open_backend_cdc),
    })
  }

  /// Builds the deterministic simulator runtime used by tests and local runs.
  ///
  /// # Errors
  ///
  /// Returns a keyspace or catalog construction failure.
  #[cfg(feature = "mock")]
  pub async fn new_mock(cfg: &AnyDbConfig, enabled_li: &[EngineKind]) -> Result<Self> {
    Self::from_mock(cfg, enabled_li, MockCluster::new()).await
  }

  /// Builds a simulator runtime over an existing deterministic cluster.
  ///
  /// A caller that owns the cluster can seed keyspace lifecycle states before
  /// the runtime resolves them, so a disabled or archived keyspace surfaces as
  /// an error instead of being re-created.
  ///
  /// # Errors
  ///
  /// Returns a keyspace or catalog construction failure.
  #[cfg(feature = "mock")]
  pub async fn from_mock(
    cfg: &AnyDbConfig,
    enabled_li: &[EngineKind],
    cluster: MockCluster,
  ) -> Result<Self> {
    let gc = Rc::new(RuntimeGc::Mock(cluster.clone()));
    let keyspace = CoreKeyspaceSet::new_mock(cfg, enabled_li, cluster).await?;
    let catalog = Rc::new(Catalog::new(keyspace.sys().clone())?);
    Ok(Self {
      node_id: cfg.node_id.unwrap_or(1),
      keyspace,
      real_pd: None,
      transport: None,
      catalog,
      usage_rollup: Rc::new(RefCell::new(UsageRollup::new())),
      gc_queue: RefCell::new(GcQueue::new()),
      gc,
      cdc_factory: Some(open_backend_cdc),
    })
  }
}

impl<B: KvClient, G: GcPd, S: CdcFeedSpi> CoreClusterRuntime<B, G, S> {
  /// Assembles one runtime from already resolved views and a GC source.
  ///
  /// The caller owns keyspace resolution and the GC control plane, so the
  /// runtime never inspects a storage enum to discover a simulator.
  ///
  /// # Errors
  ///
  /// Returns a catalog construction failure.
  pub fn from_part(node_id: u32, keyspace: CoreKeyspaceSet<B>, gc: G) -> Result<Self> {
    let catalog = Rc::new(Catalog::new(keyspace.sys().clone())?);
    let transport = keyspace.transport().cloned();
    Ok(Self {
      node_id,
      keyspace,
      real_pd: None,
      transport,
      catalog,
      usage_rollup: Rc::new(RefCell::new(UsageRollup::new())),
      gc_queue: RefCell::new(GcQueue::new()),
      gc: Rc::new(gc),
      cdc_factory: None,
    })
  }

  /// Attaches the PD client of a real cluster to a purely injected runtime.
  #[must_use]
  pub fn with_real_pd(mut self, pd: Rc<PdClient>) -> Self {
    self.real_pd = Some(pd);
    self
  }

  /// Attaches the CDC factory used by the open feed entry points.
  #[must_use]
  pub fn with_cdc_factory(mut self, factory: CdcFactory<B, S>) -> Self {
    self.cdc_factory = Some(factory);
    self
  }

  /// Compute-node identifier of this runtime.
  #[inline]
  pub const fn node_id(&self) -> u32 {
    self.node_id
  }

  /// Resolved API v2 keyspace views.
  #[inline]
  pub fn keyspace(&self) -> &CoreKeyspaceSet<B> {
    &self.keyspace
  }

  /// Catalog bound to the control-plane keyspace.
  #[inline]
  pub fn catalog(&self) -> &Rc<Catalog<B>> {
    &self.catalog
  }

  /// Real PD client, when this runtime targets a cluster.
  #[inline]
  pub fn real_pd(&self) -> Option<Rc<PdClient>> {
    self.real_pd.clone()
  }

  /// Shared real TiKV transport, when this runtime targets a cluster.
  #[inline]
  pub fn transport(&self) -> Option<&TiKvTransport> {
    self.transport.as_ref()
  }

  /// Cross-engine usage rollup exposed by the admin surface.
  #[inline]
  pub fn usage_rollup(&self) -> Rc<RefCell<UsageRollup>> {
    Rc::clone(&self.usage_rollup)
  }

  /// TiKV-backed tenant control-plane store of `<prefix>_sys`.
  ///
  /// # Errors
  ///
  /// Returns a configuration failure when no control-plane backend exists.
  pub fn sys_tenant_store(&self) -> Result<TiKvTenantStore<B>> {
    Ok(TiKvTenantStore::new(self.keyspace.sys().clone()))
  }

  /// Opens one worker core's tenant plane over `<prefix>_sys`.
  ///
  /// # Errors
  ///
  /// Returns a worker identity or tenant cache construction failure.
  pub fn open_tenant_plane(&self, cap: usize, core_id: u32) -> Result<CoreTenantPlane<B>> {
    let store = self.sys_tenant_store()?;
    TenantPlane::with_node(
      cap,
      store.clone(),
      store,
      self.node_id,
      core_id,
      LeaseOwnerId::generate(),
    )
    .map_err(Error::Tenant)
  }

  /// Usage store that writes the control plane and every enabled engine plane.
  ///
  /// # Errors
  ///
  /// Returns a configuration failure when an engine slot lacks a backend.
  pub fn usage_store(&self) -> Result<TiKvUsageStore<B>> {
    let mut store = TiKvUsageStore::new(self.keyspace.sys().clone());
    for engine in self.keyspace.enabled_engine_li() {
      let backend = self
        .keyspace
        .engine(engine)
        .ok_or_else(|| Error::Config(format!("engine {engine} keyspace is not resolved")))?;
      store = store.with_engine(engine, backend.clone());
    }
    Ok(store)
  }

  /// Creates one bounded worker-to-Infra usage ring.
  #[inline]
  pub fn open_usage_channel(&self, cap: usize) -> (UsageSender, UsageReceiver) {
    channel_pair(cap)
  }

  /// Builds the GC coordinator of the control-plane keyspace.
  #[inline]
  pub fn gc_coordinator(&self) -> GcCoordinator {
    GcCoordinator::new(
      self.keyspace.sys_codec(),
      u16::try_from(anydb_catalog::SYS_GC_LEASE).unwrap_or(u16::MAX),
    )
  }

  /// Builds one cross-core cancellation hub and its per-core ports.
  #[inline]
  pub fn cancel_hub(&self, worker_cnt: usize) -> (CancelHub, Vec<CancelPort>) {
    CancelHub::new(worker_cnt)
  }

  /// Builds one per-core cancellation registry.
  ///
  /// # Errors
  ///
  /// Returns a runtime failure when the operating-system CSPRNG is unavailable.
  pub fn cancel_registry(&self) -> Result<CancelRegistry> {
    CancelRegistry::new().map_err(|err| Error::Runtime(err.to_string()))
  }

  /// Whether this runtime enables `engine`.
  #[inline]
  pub fn engine_enabled(&self, engine: EngineKind) -> bool {
    self.keyspace.engine(engine).is_some()
  }

  /// Engine kinds resolved by this runtime as a set.
  #[must_use]
  pub fn enabled_engine_set(&self) -> HashSet<EngineKind> {
    let mut out = HashSet::new();
    for engine in self.keyspace.enabled_engine_li() {
      out.insert(engine);
    }
    out
  }

  /// Local name of the control-plane keyspace.
  ///
  /// The resolved codec owns the authoritative name, so a single-keyspace
  /// deployment that pins an explicit `keyspace_id` reports the same name its
  /// backends actually use instead of the layout-derived default.
  #[must_use]
  pub fn sys_keyspace_name(&self) -> &str {
    self.keyspace.sys_codec().name()
  }
}

impl<B: KvClient, G: GcPd, S: CdcFeedSpi> CoreClusterRuntime<B, G, S> {
  /// Opens the control-plane metadata CDC feed.
  ///
  /// # Errors
  ///
  /// Returns a configuration failure when no CDC source is attached.
  pub fn open_sys_meta_cdc(&self, start_ts: Tso) -> Result<RuntimeCdcFeed<S>> {
    self.open_cdc(KeyspaceSlot::Sys, super::cdc::sys_meta_cfg(start_ts))
  }

  /// Opens an engine keyspace CDC feed over one logical key range.
  ///
  /// # Errors
  ///
  /// Returns a configuration failure when the engine keyspace is disabled or
  /// no CDC source is attached.
  pub fn open_key_range_cdc(
    &self,
    engine: EngineKind,
    start_ts: Tso,
    start: Vec<u8>,
    end: Vec<u8>,
  ) -> Result<RuntimeCdcFeed<S>> {
    let cfg = PipelineCfg::new(engine, start_ts).with_key_range(start, end);
    self.open_cdc(KeyspaceSlot::Engine(engine), cfg)
  }
}

/// Opens one feed over a resolved [`KvBackend`] view.
///
/// This is the factory installed by the real and simulator constructors; an
/// injected generic backend supplies its own through
/// [`CoreClusterRuntime::with_cdc_factory`].
fn open_backend_cdc(
  backend: &KvBackend,
  keyspace: &KeyspaceCodec,
  cfg: PipelineCfg,
) -> Result<RuntimeCdcFeed> {
  RuntimeCdcFeed::open(backend, keyspace, cfg)
}

/// Builds one deterministic non-zero compute-node identifier.
pub fn unique_node_id() -> u32 {
  let raw = LeaseOwnerId::generate().get();
  let mut bytes = [0_u8; 4];
  bytes.copy_from_slice(&raw[..4]);
  u32::from_le_bytes(bytes).max(1)
}
