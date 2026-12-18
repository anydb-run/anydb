//! Protocol-neutral cluster runtime: keyspaces, catalog, orgs and usage.
//!
//! One compute node owns exactly one runtime per core. It resolves the API v2
//! keyspace views once, then hands out the catalog, org store, usage ring and
//! CDC feed handles a protocol server needs. Nothing in this module depends on a
//! wire protocol, so the PostgreSQL, MariaDB, Oracle and Valkey front ends all
//! build on the same assembly.

use core::{cell::RefCell, marker::PhantomData};
use std::rc::Rc;

use anydb_base::{EngineKind, KeyspaceSlot, LeaseOwnerId, Tso};
use anydb_catalog::Catalog;
use anydb_cdc::PipelineCfg;
use anydb_ddl::GcQueue;
use anydb_kv::{
  ClusterBackend, GcCoordinator, GcPd, KvClient, PdClient, TiKvClient, TiKvTransport,
};
use anydb_net::{CancelHub, CancelPort, CancelRegistry, PID_NODE_MASK};
use anydb_org::{OrgPlane, TiKvOrgStore};
use anydb_usage::{TiKvUsageStore, UsageReceiver, UsageRollup, UsageSender, channel_pair};
use ihash::{HashSet, HashSetExt};

use super::{
  cdc::{CdcFeedSpi, CdcOpen, GrpcFeed, RuntimeCdcFeed},
  gc::CatalogGcQueue,
  keyspace::CoreKeyspaceSet,
};
use crate::{
  config::AnyDbConfig,
  error::{Error, Result},
};

/// Org plane bound to one core's `<prefix>_sys` control plane.
pub type CoreOrgPlane<B = TiKvClient> = OrgPlane<TiKvOrgStore<B>, TiKvOrgStore<B>>;

/// Node-local cluster runtime shared by every engine front end.
///
/// The backend, GC source and CDC feed body are static generics with
/// production defaults, so a caller keeps `CoreClusterRuntime` until it
/// injects another cluster or feed source.
pub struct CoreClusterRuntime<
  B: KvClient = TiKvClient,
  G: GcPd = PdClient,
  S: CdcFeedSpi = GrpcFeed,
> {
  /// Compute-node identifier stamped into usage and lease rows.
  pub(crate) node_id: u32,
  /// Resolved API v2 keyspace views for user traffic.
  pub(crate) keyspace: CoreKeyspaceSet<B>,
  /// Keyspace views carrying the internal resource group for maintenance.
  pub(crate) internal_keyspace: CoreKeyspaceSet<B>,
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
  /// Static CDC feed body selected by this runtime.
  pub(crate) cdc: PhantomData<S>,
}

/// Cluster runtime of one [`ClusterBackend`] over one static CDC feed body.
///
/// Every associated type of the backend is threaded into the generic runtime,
/// so a deployment names one backend and keeps monomorphised calls.
pub type ClusterRuntimeOf<C, S = GrpcFeed> =
  CoreClusterRuntime<<C as ClusterBackend>::Kv, <C as ClusterBackend>::Gc, S>;

/// Keyspace set of one [`ClusterBackend`] over its transaction client.
pub type KeyspaceSetOf<C> = CoreKeyspaceSet<<C as ClusterBackend>::Kv>;

impl CoreClusterRuntime<TiKvClient, PdClient, GrpcFeed> {
  /// Connects to a real PD/TiKV cluster and resolves every enabled keyspace.
  ///
  /// # Errors
  ///
  /// Returns a PD connection, keyspace resolution, transport or catalog
  /// failure.
  pub async fn connect_real(cfg: &AnyDbConfig, enabled_li: &[EngineKind]) -> Result<Self> {
    if cfg.pd_endpoint_li.is_empty() {
      return Err(Error::config("pd_endpoint_li must not be empty"));
    }
    let pd = Rc::new(
      PdClient::connect_li(cfg.pd_endpoint_li.clone(), Default::default())
        .await
        .map_err(Error::from)?,
    );
    let keyspace = CoreKeyspaceSet::connect_real(cfg, enabled_li, &pd).await?;
    let policy = cfg.resource_group_policy()?;
    let internal_keyspace = keyspace.with_resource_groups(policy.internal(), policy.internal());
    let transport = keyspace.transport().cloned();
    let catalog = Rc::new(Catalog::new(internal_keyspace.sys().clone())?);
    let node_id = match cfg.node_id {
      Some(node_id) => node_id,
      None => unique_node_id()?,
    };
    log::debug!(
      "anydb: cluster runtime node {node_id} resolved {} engine keyspaces",
      keyspace.enabled_engine_li().count()
    );
    let gc = Rc::clone(&pd);
    Ok(Self {
      node_id,
      keyspace,
      internal_keyspace,
      real_pd: Some(pd),
      transport,
      catalog,
      usage_rollup: Rc::new(RefCell::new(UsageRollup::new())),
      gc_queue: RefCell::new(GcQueue::new()),
      gc,
      cdc: PhantomData,
    })
  }
}

impl<B: KvClient, G: GcPd, S: CdcFeedSpi> CoreClusterRuntime<B, G, S> {
  /// Assembles one runtime from already resolved views and a GC source.
  ///
  /// The caller owns keyspace resolution and the GC control plane, so the
  /// runtime never has to discover a storage variant at runtime.
  ///
  /// # Errors
  ///
  /// Returns a catalog construction failure.
  pub fn from_part(node_id: u32, keyspace: CoreKeyspaceSet<B>, gc: G) -> Result<Self> {
    let catalog = Rc::new(Catalog::new(keyspace.sys().clone())?);
    let transport = keyspace.transport().cloned();
    let internal_keyspace = keyspace.clone();
    Ok(Self {
      node_id,
      keyspace,
      internal_keyspace,
      real_pd: None,
      transport,
      catalog,
      usage_rollup: Rc::new(RefCell::new(UsageRollup::new())),
      gc_queue: RefCell::new(GcQueue::new()),
      gc: Rc::new(gc),
      cdc: PhantomData,
    })
  }

  /// Attaches the PD client of a real cluster to a purely injected runtime.
  #[must_use]
  pub fn with_real_pd(mut self, pd: Rc<PdClient>) -> Self {
    self.real_pd = Some(pd);
    self
  }

  /// Compute-node identifier of this runtime.
  #[inline]
  pub const fn node_id(&self) -> u32 {
    self.node_id
  }

  /// Resolved API v2 keyspace views for user traffic.
  #[inline]
  pub fn keyspace(&self) -> &CoreKeyspaceSet<B> {
    &self.keyspace
  }

  /// Resolved keyspace views carrying the internal resource group.
  ///
  /// Background maintenance and control-plane writes use this set so their
  /// storage calls stay inside the internal group while sharing connections.
  #[inline]
  pub fn internal_keyspace(&self) -> &CoreKeyspaceSet<B> {
    &self.internal_keyspace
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

  /// TiKV-backed org control-plane store of `<prefix>_sys`.
  ///
  /// # Errors
  ///
  /// Returns a configuration failure when no control-plane backend exists.
  pub fn sys_org_store(&self) -> Result<TiKvOrgStore<B>> {
    Ok(TiKvOrgStore::new(self.internal_keyspace.sys().clone()))
  }

  /// Opens one worker core's org plane over `<prefix>_sys`.
  ///
  /// # Errors
  ///
  /// Returns a worker identity or org cache construction failure.
  pub fn open_org_plane(&self, cap: usize, core_id: u32) -> Result<CoreOrgPlane<B>> {
    let store = self.sys_org_store()?;
    OrgPlane::with_node(
      cap,
      store.clone(),
      store,
      self.node_id,
      core_id,
      LeaseOwnerId::generate().map_err(|err| Error::runtime(err.to_string()))?,
    )
    .map_err(Error::from)
  }

  /// Usage store that writes the control plane and every enabled engine plane.
  ///
  /// # Errors
  ///
  /// Returns a configuration failure when an engine slot lacks a backend.
  pub fn usage_store(&self) -> Result<TiKvUsageStore<B>> {
    let mut store = TiKvUsageStore::new(self.internal_keyspace.sys().clone());
    for engine in self.internal_keyspace.enabled_engine_li() {
      let backend = self
        .internal_keyspace
        .engine(engine)
        .ok_or_else(|| Error::config(format!("engine {engine} keyspace is not resolved")))?;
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
      self.internal_keyspace.sys_codec(),
      anydb_catalog::SYS_GC_LEASE_TABLE,
    )
  }

  /// Builds one cross-core cancellation hub and its per-core ports.
  ///
  /// # Errors
  ///
  /// Returns a runtime failure when `worker_cnt` is zero or exceeds the pid
  /// core field.
  #[inline]
  pub fn cancel_hub(&self, worker_cnt: usize) -> Result<(CancelHub, Vec<CancelPort>)> {
    CancelHub::new(worker_cnt).map_err(|err| Error::runtime(err.to_string()))
  }

  /// Builds one per-core cancellation registry.
  ///
  /// # Errors
  ///
  /// Returns a runtime failure when the operating-system CSPRNG is unavailable.
  pub fn cancel_registry(&self) -> Result<CancelRegistry> {
    CancelRegistry::new().map_err(|err| Error::runtime(err.to_string()))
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

impl<B: KvClient, G: GcPd, S: CdcOpen<B>> CoreClusterRuntime<B, G, S> {
  /// Opens the control-plane metadata CDC feed over the resolved `_sys` view.
  ///
  /// The feed body is the static `S` selected by [`CdcOpen`], so the caller
  /// never discovers a storage variant or feed source at run time.
  ///
  /// # Errors
  ///
  /// Returns a configuration failure when the control-plane keyspace is not
  /// resolved, or a runtime failure from the static feed constructor.
  pub fn open_sys_meta_cdc(&self, start_ts: Tso) -> Result<RuntimeCdcFeed<S>> {
    self.open_cdc(KeyspaceSlot::Sys, super::cdc::sys_meta_cfg(start_ts))
  }

  /// Opens an engine keyspace CDC feed over one logical key range.
  ///
  /// The same static [`CdcOpen`] body builds the feed; a disabled engine
  /// keyspace is rejected before construction.
  ///
  /// # Errors
  ///
  /// Returns a configuration failure when the engine keyspace is disabled, or a
  /// runtime failure from the static feed constructor.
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

/// Project the full compute-node ID into the PostgreSQL backend PID.
#[inline]
pub const fn pid_node_field(node_id: u32) -> u32 {
  node_id & PID_NODE_MASK
}

/// Builds one cluster-global compute-node identifier.
///
/// The full identity and its wire PID projection must both be nonzero.
/// Deployments can assign an explicit node ID to resolve projection collisions.
///
/// # Errors
///
/// Returns [`Error::Runtime`] when the operating-system CSPRNG is unavailable
/// or repeatedly yields an id with a zero pid projection.
pub fn unique_node_id() -> Result<u32> {
  for _ in 0..8 {
    let raw = LeaseOwnerId::generate()
      .map_err(|err| Error::runtime(err.to_string()))?
      .get();
    let mut bytes = [0_u8; 4];
    bytes.copy_from_slice(&raw[..4]);
    let node_id = u32::from_le_bytes(bytes);
    if node_id != 0 && pid_node_field(node_id) != 0 {
      return Ok(node_id);
    }
  }
  Err(Error::runtime(
    "operating-system CSPRNG repeated a node id with a zero pid projection",
  ))
}
