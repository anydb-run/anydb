//! Single-owner shard lease lifecycle, atomic `EpochFence` takeover, and hot-prefix split planning.

#[cfg(feature = "test-support")]
use std::cell::Cell;
use std::{cell::RefCell, rc::Rc};

use anydb_cache_hybrid::HybridCache;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoOp};
use anydb_kv_format::{DEFAULT_BLOCK_SIZE, FilterKeyDomain, ShardBackupSpanMeta};
use anydb_kv_lsm::{
  DEFAULT_MEMTABLE_MAX_BYTE, LsmCfg, LsmEngine, LsmErr, SharedWalSegCache, WalSegCacheStats,
};
use anydb_spi_cache::BlockCache;
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_type::{Epoch, NodeId, ShardId};
use hio_trait::FsExtDriver;
use ihash::{HashMap, HashMapExt};

use crate::{
  error::{ShardErr, ShardResult},
  hot::{HotCfg, HotTracker},
  read::ReadWindow,
};

/// Discounts `ttl_ms` by a conservative clock-frequency-skew margin so the holder
/// never serves past the witness majority's authoritative lease window.
pub(crate) fn safe_local_ttl_ms(ttl_ms: u64) -> u64 {
  if ttl_ms <= 1 {
    return ttl_ms;
  }
  let skew_margin = (ttl_ms / 50).max(1);
  ttl_ms.saturating_sub(skew_margin).max(1)
}

/// Active ownership lease held by one node for a single virtual shard.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ShardLease {
  /// Virtual shard identifier.
  pub shard_id: ShardId,
  /// Node holding exclusive read/write authority.
  pub owner: NodeId,
  /// Monotonic fencing epoch enforced in object storage.
  pub epoch: Epoch,
  /// Expiration timestamp in milliseconds.
  pub expire_ms: u64,
}

/// Actionable plan isolating a hot key prefix onto a dedicated shard owner.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SplitPlan {
  /// Source shard where the hotspot was detected.
  pub source_shard: ShardId,
  /// Dedicated shard allocated for the isolated prefix.
  pub target_shard: ShardId,
  /// Hot key prefix bytes to redirect.
  pub prefix: Vec<u8>,
  /// Target node taking ownership of the isolated prefix.
  pub new_owner: NodeId,
  /// Topology mutation ready for QuePaxa/delta broadcast.
  pub topo_op: TopoOp,
}

pub(crate) struct OpenShard<O, D, C> {
  engine: LsmEngine<O, D, C>,
  read: Rc<ReadWindow>,
}

pub(crate) struct HeldShard<O, D, C = HybridCache<D>> {
  pub(crate) lease: ShardLease,
  pub(crate) draining: bool,
  pub(crate) read: Rc<ReadWindow>,
  engine: LsmEngine<O, D, C>,
}

impl<O, D, C> HeldShard<O, D, C> {
  pub(crate) fn check_active(&self, now_ms: u64) -> ShardResult<()> {
    if self.draining {
      return Err(ShardErr::Draining(self.lease.shard_id));
    }
    if now_ms >= self.lease.expire_ms {
      return Err(ShardErr::LeaseExpired(self.lease.shard_id));
    }
    Ok(())
  }
}

pub(crate) type HeldShardMap<O, D, C> = HashMap<ShardId, HeldShard<O, D, C>>;

/// Per-node `!Send` shard lease manager coordinating open, fence, renew, drain, and hot split.
pub struct ShardMgr<O, D, C = HybridCache<D>> {
  pub(crate) self_node: NodeId,
  pub(crate) lease_ttl_ms: u64,
  memtable_max_byte: usize,
  block_size_byte: usize,
  pub(crate) obj: O,
  cache: C,
  wal_cache: SharedWalSegCache,
  pub(crate) held_map: RefCell<HeldShardMap<O, D, C>>,
  hot_cfg: HotCfg,
  hot: RefCell<Option<HotTracker>>,
  #[cfg(feature = "test-support")]
  mono_clock_ms: Option<Rc<Cell<u64>>>,
  #[cfg(feature = "test-support")]
  wall_clock_ms: Option<Rc<Cell<u64>>>,
}

impl<O: ObjStore + Clone + 'static, D: FsExtDriver> ShardMgr<O, D, HybridCache<D>> {
  /// Creates a shard manager owned by `self_node` backed by [`HybridCache`].
  pub fn new(
    self_node: NodeId,
    lease_ttl_ms: u64,
    obj: O,
    cache: HybridCache<D>,
    hot_cfg: HotCfg,
  ) -> ShardResult<Self> {
    Self::new_with_cache(self_node, lease_ttl_ms, obj, cache, hot_cfg)
  }
}

impl<O: ObjStore + Clone + 'static, D, C: BlockCache + Clone + 'static> ShardMgr<O, D, C> {
  /// Creates a shard manager owned by `self_node` backed by any [`BlockCache`].
  pub fn new_with_cache(
    self_node: NodeId,
    lease_ttl_ms: u64,
    obj: O,
    cache: C,
    hot_cfg: HotCfg,
  ) -> ShardResult<Self> {
    if lease_ttl_ms == 0 {
      return Err(ShardErr::InvalidCfg(Box::from("lease_ttl_ms must be > 0")));
    }
    hot_cfg.validate()?;
    Ok(Self {
      self_node,
      lease_ttl_ms,
      memtable_max_byte: DEFAULT_MEMTABLE_MAX_BYTE,
      block_size_byte: DEFAULT_BLOCK_SIZE,
      obj,
      cache,
      wal_cache: SharedWalSegCache::default(),
      held_map: RefCell::new(HashMap::new()),
      hot_cfg,
      hot: RefCell::new(None),
      #[cfg(feature = "test-support")]
      mono_clock_ms: None,
      #[cfg(feature = "test-support")]
      wall_clock_ms: None,
    })
  }

  pub(crate) async fn open_shard_engine(
    &self,
    shard_id: ShardId,
    epoch: Epoch,
  ) -> ShardResult<OpenShard<O, D, C>> {
    // The raw MVCC trailer must never participate in user-key ordering.
    let mut cfg = LsmCfg::mvcc(shard_id.0, epoch);
    cfg.memtable_max_byte = self.memtable_max_byte;
    cfg.block_size_byte = self.block_size_byte;
    cfg.wal_seg_cache = Some(self.wal_cache.clone());
    let scope = cfg.scope.clone();
    let engine = LsmEngine::open_with_cache(cfg, self.obj.clone(), self.cache.clone())
      .await
      .map_err(|e| match e {
        LsmErr::Fenced { expected, actual } => ShardErr::Fenced {
          shard: shard_id,
          expected,
          actual,
        },
        other => ShardErr::Lsm(other),
      })?;
    if engine.key_domain() != FilterKeyDomain::UserKeyPrefix {
      return Err(ShardErr::InvalidCfg(Box::from(
        "transaction shard engine must use UserKeyPrefix domain",
      )));
    }
    // The engine fenced this exact scope. Inherit protection before publishing ownership.
    let read = ReadWindow::inherit(&self.obj, shard_id, epoch, scope).await?;
    engine.enable_bg_wal_flusher();
    Ok(OpenShard { engine, read })
  }
}

impl<O: ObjStore + Clone, D, C: BlockCache + Clone> ShardMgr<O, D, C> {
  /// Attaches an explicit monotonic millisecond clock for deterministic lease verification.
  #[cfg(feature = "test-support")]
  #[must_use]
  pub fn with_clock_ms(mut self, clock_ms: Rc<Cell<u64>>) -> Self {
    self.mono_clock_ms = Some(clock_ms);
    self
  }

  /// Attaches an explicit Unix wall-clock millisecond cell for deterministic HLC/ceiling tests.
  #[cfg(feature = "test-support")]
  #[must_use]
  pub fn with_wall_clock_ms(mut self, wall_clock_ms: Rc<Cell<u64>>) -> Self {
    self.wall_clock_ms = Some(wall_clock_ms);
    self
  }

  /// Configures the `memtable_max_byte` and `block_size_byte` passed to opened shard engines.
  #[must_use]
  pub fn with_lsm_limits(mut self, memtable_max_byte: usize, block_size_byte: usize) -> Self {
    self.memtable_max_byte = memtable_max_byte;
    self.block_size_byte = block_size_byte;
    self
  }

  /// Returns the configured `(memtable_max_byte, block_size_byte)` used for newly opened shards.
  #[must_use]
  pub fn lsm_limits(&self) -> (usize, usize) {
    (self.memtable_max_byte, self.block_size_byte)
  }

  /// Configures the shared per-core WAL segment cache budget from a core DRAM budget (`<= dram / 8`).
  #[must_use]
  pub fn with_wal_cache_budget(mut self, dram_budget_bytes: usize) -> Self {
    self.wal_cache = SharedWalSegCache::from_dram_budget(dram_budget_bytes);
    self
  }

  /// Configures an explicit byte cap for the shared per-core WAL segment cache.
  #[must_use]
  pub fn with_wal_cache_max_bytes(mut self, max_bytes: usize) -> Self {
    self.wal_cache = SharedWalSegCache::new(max_bytes);
    self
  }

  /// Returns live byte occupancy and eviction statistics for the shared WAL segment cache.
  #[must_use]
  pub fn wal_cache_stats(&self) -> WalSegCacheStats {
    self.wal_cache.stats()
  }

  /// Returns the live millisecond timestamp in the local monotonic clock domain, or an error
  /// when neither an explicit test clock nor an active `hio_exec` runtime clock is present.
  pub fn try_current_now_ms(&self) -> ShardResult<u64> {
    #[cfg(feature = "test-support")]
    if let Some(clock) = &self.mono_clock_ms {
      return Ok(clock.get());
    }
    hio_exec::try_now_ms()
      .map_err(|_| ShardErr::InvalidCfg(Box::from("active hio executor clock required")))
  }

  /// Returns the fresh millisecond timestamp in the local monotonic clock domain for
  /// lease and floor control-plane transitions, or the explicit test clock when configured.
  pub fn try_current_fresh_now_ms(&self) -> ShardResult<u64> {
    self.try_current_now_ms()
  }

  /// Returns the per-tick cached millisecond timestamp in the local monotonic clock domain
  /// for hot-path read-only window checks, or the explicit test clock when configured.
  pub fn try_current_cached_now_ms(&self) -> ShardResult<u64> {
    #[cfg(feature = "test-support")]
    if let Some(clock) = &self.mono_clock_ms {
      return Ok(clock.get());
    }
    hio_exec::try_cached_now_ms()
      .ok_or_else(|| ShardErr::InvalidCfg(Box::from("active hio executor clock required")))
  }

  /// Returns the live Unix epoch millisecond timestamp in the wall-clock domain, or the
  /// explicit wall test clock when configured under `test-support`.
  pub fn try_current_wall_ms(&self) -> ShardResult<u64> {
    #[cfg(feature = "test-support")]
    if let Some(clock) = &self.wall_clock_ms {
      return Ok(clock.get());
    }
    hio_exec::try_wall_clock_ms()
      .map_err(|_| ShardErr::InvalidCfg(Box::from("active hio executor wall clock required")))
  }

  pub(crate) fn commit_held_shard(
    &self,
    shard_id: ShardId,
    epoch: Epoch,
    expire_ms: u64,
    open: OpenShard<O, D, C>,
  ) -> ShardResult<ShardLease> {
    let mut map = self.held_map.borrow_mut();
    if let Some(existing) = map.get(&shard_id)
      && existing.lease.epoch >= epoch
    {
      return Err(ShardErr::Fenced {
        shard: shard_id,
        expected: existing.lease.epoch,
        actual: epoch,
      });
    }
    let lease = ShardLease {
      shard_id,
      owner: self.self_node,
      epoch,
      expire_ms,
    };
    if let Some(removed) = map.insert(
      shard_id,
      HeldShard {
        lease,
        draining: false,
        engine: open.engine,
        read: open.read,
      },
    ) {
      removed.engine.mark_closed();
    }
    Ok(lease)
  }

  pub(crate) fn remove_held_if_stale(&self, shard_id: ShardId, newer_epoch: Epoch) {
    let mut map = self.held_map.borrow_mut();
    if let Some(held) = map.get(&shard_id)
      && held.lease.epoch < newer_epoch
      && let Some(removed) = map.remove(&shard_id)
    {
      removed.engine.mark_closed();
    }
  }

  /// Removes the held shard entry when its lease is revoked or expired at `<= epoch` and not draining.
  pub fn remove_held_if_revoked(&self, shard_id: ShardId, epoch: Epoch) {
    let mut map = self.held_map.borrow_mut();
    if let Some(held) = map.get(&shard_id)
      && held.lease.epoch <= epoch
      && !held.draining
      && let Some(removed) = map.remove(&shard_id)
    {
      removed.engine.mark_closed();
    }
  }

  /// Returns `true` when a held, non-draining shard can only clear its uncertain
  /// commit floor through a fenced reopen at a higher epoch.
  #[must_use]
  pub fn shard_needs_fenced_reopen(&self, shard_id: ShardId) -> bool {
    self
      .held_map
      .borrow()
      .get(&shard_id)
      .is_some_and(|held| !held.draining && held.engine.needs_fenced_reopen())
  }

  pub(crate) fn is_draining(&self, shard_id: ShardId, epoch: Epoch) -> bool {
    self
      .held_map
      .borrow()
      .get(&shard_id)
      .is_some_and(|held| held.lease.epoch == epoch && held.draining)
  }

  pub(crate) fn update_held_expire(
    &self,
    shard_id: ShardId,
    epoch: Epoch,
    next_expire: u64,
  ) -> bool {
    let mut map = self.held_map.borrow_mut();
    let Some(held) = map.get_mut(&shard_id) else {
      return false;
    };
    if held.lease.epoch != epoch || held.draining {
      return false;
    }
    held.lease.expire_ms = next_expire;
    true
  }

  /// Returns the held lease metadata, if present.
  pub fn lease(&self, shard_id: ShardId) -> Option<ShardLease> {
    self.held_map.borrow().get(&shard_id).map(|h| h.lease)
  }

  /// Lists all shard leases currently registered on this manager.
  pub fn held_shard_li(&self) -> Vec<ShardLease> {
    self.held_map.borrow().values().map(|h| h.lease).collect()
  }

  /// Returns a cloned handle to the shard's [`LsmEngine`] when held, active, and unexpired
  /// at [`Self::try_current_now_ms`].
  pub fn engine_live(&self, shard_id: ShardId) -> ShardResult<LsmEngine<O, D, C>> {
    let now_ms = self.try_current_now_ms()?;
    self.engine(shard_id, now_ms)
  }

  /// Returns a cloned handle to the shard's [`LsmEngine`] when held, active, and unexpired.
  pub fn engine(&self, shard_id: ShardId, now_ms: u64) -> ShardResult<LsmEngine<O, D, C>> {
    let map = self.held_map.borrow();
    let held = map.get(&shard_id).ok_or(ShardErr::ShardNotHeld(shard_id))?;
    held.check_active(now_ms)?;
    Ok(held.engine.clone())
  }

  /// Derives one verified backup span for a live held shard.
  ///
  /// Fails closed when the shard is absent, draining, expired, or its retained WAL window
  /// no longer covers the manifest replay boundary.
  pub async fn backup_span_meta(
    &self,
    shard_id: ShardId,
    now_wall_ms: u64,
  ) -> ShardResult<ShardBackupSpanMeta> {
    let engine = self.engine_live(shard_id)?;
    Ok(engine.backup_span_meta(now_wall_ms).await?)
  }

  /// Derives verified backup spans for every live held shard in ascending shard order.
  ///
  /// Any absent, draining, expired, or retention-gapped shard rejects the whole snapshot so a
  /// backup root is never published with a partial cross-shard view.
  pub async fn backup_span_li(&self, now_wall_ms: u64) -> ShardResult<Vec<ShardBackupSpanMeta>> {
    let lease_li = self.held_shard_li();
    let mut span_li = Vec::with_capacity(lease_li.len());
    for lease in lease_li {
      let engine = self.engine_live(lease.shard_id)?;
      span_li.push(engine.backup_span_meta(now_wall_ms).await?);
    }
    span_li.sort_by_key(|span| span.shard_id);
    Ok(span_li)
  }

  /// Records one key access inside the sliding-window hotspot tracker.
  ///
  /// The tracker is allocated lazily on the first recorded access, so a manager
  /// that never enables hot-prefix splitting pays no `HotTracker` heap footprint.
  pub fn record_access(&self, key: &[u8], byte_len: u64, now_ms: u64) {
    let mut hot = self.hot.borrow_mut();
    if hot.is_none()
      && let Ok(tracker) = HotTracker::try_new(self.hot_cfg)
    {
      *hot = Some(tracker);
    }
    if let Some(tracker) = hot.as_mut() {
      tracker.record(key, byte_len, now_ms);
    }
  }

  /// Whether a [`HotTracker`] has been lazily allocated on this manager.
  #[must_use]
  pub fn hot_tracker_allocated(&self) -> bool {
    self.hot.borrow().is_some()
  }

  /// Produces a hot-prefix isolation plan and `TopoOp::SetPrefixOverride` when a hotspot exists.
  pub fn plan_hot_split(
    &self,
    source_shard: ShardId,
    target_shard: ShardId,
    new_owner: NodeId,
    epoch: Epoch,
    now_ms: u64,
  ) -> Option<SplitPlan> {
    let prefix = {
      let hot = self.hot.borrow();
      hot.as_ref()?.hottest(now_ms)?.to_vec()
    };
    let topo_op = TopoOp::SetPrefixOverride {
      prefix: prefix.clone(),
      target_shard,
      entry: OwnerOverride {
        owner: new_owner,
        epoch,
        expire_ms: None,
        reason: OverrideReason::HotSplit,
      },
    };
    Some(SplitPlan {
      source_shard,
      target_shard,
      prefix,
      new_owner,
      topo_op,
    })
  }
}

impl<O: ObjStore + ObjStreamStore + Clone, D, C: BlockCache + Clone> ShardMgr<O, D, C> {
  /// Gracefully drains `shard_id`, flushing WAL and MemTable to fenced object storage.
  pub async fn drain_shard(&self, shard_id: ShardId) -> ShardResult<()> {
    let engine = {
      let mut map = self.held_map.borrow_mut();
      let held = map
        .get_mut(&shard_id)
        .ok_or(ShardErr::ShardNotHeld(shard_id))?;
      held.draining = true;
      held.engine.clone()
    };
    engine.close().await?;
    // A newer owner may have taken over while the final flush was in flight.
    if self.is_draining(shard_id, engine.epoch()) {
      self.held_map.borrow_mut().remove(&shard_id);
    }
    Ok(())
  }
}
