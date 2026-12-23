//! Single-owner shard lease lifecycle, atomic `EpochFence` takeover, and hot-prefix split planning.

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_cache_hybrid::HybridCache;
use anydb_cluster_topo::{OverrideReason, OwnerOverride, TopoOp};
use anydb_kv_format::DEFAULT_BLOCK_SIZE;
use anydb_kv_lsm::{LsmCfg, LsmEngine, LsmErr};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{Epoch, NodeId as SpiNodeId, ShardId as SpiShardId};
use hio_trait::FsExtDriver;
use ihash::{HashMap, HashMapExt};
use memento_hash::{NodeId, ShardId};

use crate::{
  error::{ShardErr, ShardResult},
  hot::{HotCfg, HotTracker},
};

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

pub(crate) struct HeldShard<O, D: FsExtDriver> {
  pub(crate) lease: ShardLease,
  pub(crate) draining: bool,
  engine: LsmEngine<O, D>,
}

pub(crate) type HeldShardMap<O, D> = HashMap<ShardId, HeldShard<O, D>>;

/// Per-node `!Send` shard lease manager coordinating open, fence, renew, drain, and hot split.
pub struct ShardMgr<O, D: FsExtDriver> {
  pub(crate) self_node: NodeId,
  pub(crate) lease_ttl_ms: u64,
  memtable_max_byte: usize,
  block_size_byte: usize,
  pub(crate) obj: O,
  cache: HybridCache<O, D>,
  pub(crate) held_map: RefCell<HeldShardMap<O, D>>,
  hot: RefCell<HotTracker>,
  clock_ms: Option<Rc<Cell<u64>>>,
}

impl<O: ObjStore + Clone, D: FsExtDriver> ShardMgr<O, D> {
  /// Creates a shard manager owned by `self_node`.
  pub fn new(
    self_node: NodeId,
    lease_ttl_ms: u64,
    obj: O,
    cache: HybridCache<O, D>,
    hot_cfg: HotCfg,
  ) -> ShardResult<Self> {
    if lease_ttl_ms == 0 {
      return Err(ShardErr::InvalidCfg(Box::from("lease_ttl_ms must be > 0")));
    }
    Ok(Self {
      self_node,
      lease_ttl_ms,
      memtable_max_byte: 256 * 1024,
      block_size_byte: DEFAULT_BLOCK_SIZE,
      obj,
      cache,
      held_map: RefCell::new(HashMap::new()),
      hot: RefCell::new(HotTracker::try_new(hot_cfg)?),
      clock_ms: None,
    })
  }

  /// Attaches an explicit logical millisecond clock for deterministic lease verification.
  #[must_use]
  pub fn with_clock_ms(mut self, clock_ms: Rc<Cell<u64>>) -> Self {
    self.clock_ms = Some(clock_ms);
    self
  }

  pub(crate) fn now_ms(&self) -> u64 {
    if let Some(clock) = &self.clock_ms {
      return clock.get();
    }
    SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
  }

  /// Acquires or takes over `shard_id` by atomically fencing `epoch` and replaying WAL/Manifest.
  pub async fn acquire_or_takeover(
    &self,
    shard_id: ShardId,
    epoch: Epoch,
    now_ms: u64,
  ) -> ShardResult<ShardLease> {
    self
      .acquire_or_takeover_with_ttl(shard_id, epoch, now_ms, self.lease_ttl_ms)
      .await
  }

  pub(crate) async fn acquire_or_takeover_with_ttl(
    &self,
    shard_id: ShardId,
    epoch: Epoch,
    now_ms: u64,
    ttl_ms: u64,
  ) -> ShardResult<ShardLease> {
    let mut cfg = LsmCfg::new(shard_id.0, epoch);
    cfg.memtable_max_byte = self.memtable_max_byte;
    cfg.block_size_byte = self.block_size_byte;
    let engine = LsmEngine::open(cfg, self.obj.clone(), self.cache.clone())
      .await
      .map_err(|e| match e {
        LsmErr::Fenced { expected, actual } => ShardErr::Fenced {
          shard: shard_id,
          expected,
          actual,
        },
        other => ShardErr::Lsm(other),
      })?;
    let lease = ShardLease {
      shard_id,
      owner: self.self_node,
      epoch,
      expire_ms: now_ms.saturating_add(ttl_ms),
    };
    self.held_map.borrow_mut().insert(
      shard_id,
      HeldShard {
        lease,
        draining: false,
        engine,
      },
    );
    Ok(lease)
  }

  /// Renews a held, non-draining shard lease.
  pub fn renew_lease(&self, shard_id: ShardId, now_ms: u64) -> ShardResult<ShardLease> {
    let mut map = self.held_map.borrow_mut();
    let held = map
      .get_mut(&shard_id)
      .ok_or(ShardErr::ShardNotHeld(shard_id))?;
    if held.draining {
      return Err(ShardErr::Draining(shard_id));
    }
    if now_ms >= held.lease.expire_ms {
      return Err(ShardErr::LeaseExpired(shard_id));
    }
    held.lease.expire_ms = now_ms.saturating_add(self.lease_ttl_ms);
    Ok(held.lease)
  }

  /// Returns the held lease metadata, if present.
  pub fn lease(&self, shard_id: ShardId) -> Option<ShardLease> {
    self.held_map.borrow().get(&shard_id).map(|h| h.lease)
  }

  /// Returns a cloned handle to the shard's [`LsmEngine`] when held, active, and unexpired.
  pub fn engine(&self, shard_id: ShardId, now_ms: u64) -> ShardResult<LsmEngine<O, D>> {
    let map = self.held_map.borrow();
    let held = map.get(&shard_id).ok_or(ShardErr::ShardNotHeld(shard_id))?;
    if held.draining {
      return Err(ShardErr::Draining(shard_id));
    }
    if now_ms >= held.lease.expire_ms {
      return Err(ShardErr::LeaseExpired(shard_id));
    }
    Ok(held.engine.clone())
  }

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
    let _ = engine.flush_wal().await?;
    let _ = engine.flush().await?;
    self.held_map.borrow_mut().remove(&shard_id);
    Ok(())
  }

  /// Records one key access inside the sliding-window hotspot tracker.
  pub fn record_access(&self, key: &[u8], byte_len: u64, now_ms: u64) {
    self.hot.borrow_mut().record(key, byte_len, now_ms);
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
    let prefix = self.hot.borrow().hottest(now_ms)?.to_vec();
    let topo_op = TopoOp::SetPrefixOverride {
      prefix: prefix.clone(),
      target_shard: SpiShardId(target_shard.0),
      entry: OwnerOverride {
        owner: SpiNodeId(new_owner.0),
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
