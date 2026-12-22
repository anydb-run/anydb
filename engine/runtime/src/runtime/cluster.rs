//! Protocol-neutral cluster runtime: keyspaces, catalog, orgs and usage.
//!
//! One compute node owns exactly one runtime per core. It holds the resolved
//! API v2 keyspace views once, then hands out the catalog, org store, usage ring,
//! GC safe-point plane, and CDC feed handles a protocol server needs. Nothing in
//! this module depends on a wire protocol, so every front end builds on the
//! same assembly.

use core::marker::PhantomData;
use std::{rc::Rc, time::Instant};

use anydb_base::{EngineKind, KeyspaceSlot, LeaseOwnerId, Tso};
use anydb_catalog::Catalog;
use anydb_cdc::{Error as CdcError, PipelineCfg};
use anydb_ddl::SafePointSet;
use anydb_spi_kv::KvStore;
use anydb_net::{CancelHub, CancelPort, CancelRegistry, PID_NODE_MASK};
use anydb_org::{OrgPlane, OrgStore};
use anydb_usage::{KvUsageStore, UsageReceiver, UsageSender, channel_pair};
use ihash::{HashSet, HashSetExt};

use super::{
  cdc::{BackgroundCdcFeed, CdcFeedSpi, CdcOpen, RuntimeCdcFeed},
  keyspace::CoreKeyspaceSet,
};
use crate::error::{Error, Result};

/// Org plane bound to one core's `<prefix>_sys` control plane.
pub type CoreOrgPlane<B> = OrgPlane<OrgStore<B>, OrgStore<B>>;

/// Node-local cluster runtime shared by every engine front end.
///
/// The backend and CDC feed body are static generics, so every storage and
/// stream call stays monomorphised without dynamic dispatch.
pub struct CoreClusterRuntime<B: KvStore, S: CdcFeedSpi = BackgroundCdcFeed> {
  /// Compute-node identifier stamped into usage and lease rows.
  pub(crate) node_id: u32,
  /// Resolved API v2 keyspace views.
  pub(crate) keyspace: CoreKeyspaceSet<B>,
  /// Catalog bound to the control-plane keyspace.
  pub(crate) catalog: Rc<Catalog<B>>,
  /// Per-keyspace GC safe-point and barrier coordinator.
  pub(crate) safe_point: Rc<SafePointSet>,
  /// Static CDC feed body selected by this runtime.
  pub(crate) cdc: PhantomData<S>,
}

impl<B: KvStore, S: CdcFeedSpi> CoreClusterRuntime<B, S> {
  /// Assembles one runtime from already resolved keyspace views and a fresh
  /// safe-point registry.
  ///
  /// # Errors
  ///
  /// Returns a catalog construction failure.
  pub fn new(node_id: u32, keyspace: CoreKeyspaceSet<B>) -> Result<Self>
  where
    B: Clone,
  {
    Self::from_part(node_id, keyspace, Rc::new(SafePointSet::new()))
  }

  /// Assembles one runtime from resolved views and a caller-supplied
  /// [`SafePointSet`].
  ///
  /// # Errors
  ///
  /// Returns a catalog construction failure.
  pub fn from_part(
    node_id: u32,
    keyspace: CoreKeyspaceSet<B>,
    safe_point: Rc<SafePointSet>,
  ) -> Result<Self>
  where
    B: Clone,
  {
    safe_point.register(keyspace.sys_codec().id().get());
    for engine in keyspace.enabled_engine_li() {
      if let Some(codec) = keyspace.engine_codec(engine) {
        safe_point.register(codec.id().get());
      }
    }
    let catalog = Rc::new(Catalog::without_metering(keyspace.sys().clone())?);
    Ok(Self {
      node_id,
      keyspace,
      catalog,
      safe_point,
      cdc: PhantomData,
    })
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

  /// Shared per-keyspace GC safe-point and barrier registry.
  #[inline]
  pub fn safe_point(&self) -> &Rc<SafePointSet> {
    &self.safe_point
  }

  /// Control-plane org store of `<prefix>_sys`.
  ///
  /// # Errors
  ///
  /// Returns a configuration failure when no control-plane backend exists.
  pub fn sys_org_store(&self) -> Result<OrgStore<B>>
  where
    B: Clone,
  {
    Ok(OrgStore::without_metering(self.keyspace.sys().clone()))
  }

  /// Opens one worker core's org plane over `<prefix>_sys`.
  ///
  /// # Errors
  ///
  /// Returns a worker identity or org cache construction failure.
  pub fn open_org_plane(&self, cap: usize, core_id: u32) -> Result<CoreOrgPlane<B>>
  where
    B: Clone,
  {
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
  pub fn usage_store(&self) -> Result<KvUsageStore<B>>
  where
    B: Clone + 'static,
  {
    let mut store = KvUsageStore::new(self.keyspace.sys().clone());
    for engine in self.keyspace.enabled_engine_li() {
      let backend = self
        .keyspace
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

  /// Validates that `[start, end)` remains inside `slot`'s keyspace and calls
  /// `KvStore::delete_range`.
  ///
  /// # Errors
  ///
  /// Returns a configuration failure when `slot` is unresolved, or a range /
  /// backend error from `delete_range`.
  pub async fn delete_keyspace_range(
    &self,
    slot: KeyspaceSlot,
    start: &[u8],
    end: &[u8],
    deadline: Option<Instant>,
  ) -> Result<u64> {
    let (backend, codec) = match slot {
      KeyspaceSlot::Sys => (self.keyspace.sys(), self.keyspace.sys_codec()),
      KeyspaceSlot::Engine(engine) => {
        let backend = self
          .keyspace
          .engine(engine)
          .ok_or_else(|| Error::config("delete_range slot names no resolved engine"))?;
        let codec = self
          .keyspace
          .engine_codec(engine)
          .ok_or_else(|| Error::config("delete_range slot names no resolved codec"))?;
        (backend, codec)
      }
    };
    let (phys_start, phys_end) = codec.pack_range(start, end);
    codec
      .validate_physical_range(&phys_start, &phys_end)
      .map_err(CdcError::from)?;
    Ok(backend.delete_range(start, end, deadline).await?)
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
  #[must_use]
  pub fn sys_keyspace_name(&self) -> &str {
    self.keyspace.sys_codec().name()
  }
}

impl<B: KvStore, S: CdcOpen<B>> CoreClusterRuntime<B, S> {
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
