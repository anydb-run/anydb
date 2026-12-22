//! Deterministic in-memory shard lease manager with preemption fault injection.

use anydb_spi_cluster::{DriverErr, DriverResult, LeaseInfo, LeaseSpi};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use ihash::HashMap;

/// Per-core deterministic [`LeaseSpi`] implementation supporting lease preemption.
#[derive(Default)]
pub struct MemLeaseMgr {
  lease_map: HashMap<ShardId, LeaseInfo>,
  epoch_map: HashMap<ShardId, u64>,
}

impl MemLeaseMgr {
  /// Creates an empty lease manager.
  pub fn new() -> Self {
    Self::default()
  }

  /// Fault-injection hook that forcibly preempts `shard` to `new_owner` under a higher epoch.
  pub fn preempt(
    &mut self,
    shard: ShardId,
    new_owner: NodeId,
    now_ms: DeadlineMs,
    ttl_ms: u64,
  ) -> LeaseInfo {
    let next_epoch = self.alloc_epoch(shard);
    let info = LeaseInfo {
      shard,
      owner: new_owner,
      epoch: next_epoch,
      expire_ms: DeadlineMs(now_ms.0.saturating_add(ttl_ms)),
    };
    self.lease_map.insert(shard, info);
    info
  }

  /// Returns the current raw lease record without deadline checks.
  pub fn inspect(&self, shard: ShardId) -> Option<LeaseInfo> {
    self.lease_map.get(&shard).copied()
  }

  fn alloc_epoch(&mut self, shard: ShardId) -> Epoch {
    let slot = self.epoch_map.entry(shard).or_insert(0);
    *slot = slot.saturating_add(1);
    Epoch(*slot)
  }
}

impl LeaseSpi for MemLeaseMgr {
  async fn acquire(
    &mut self,
    shard: ShardId,
    owner: NodeId,
    now_ms: DeadlineMs,
    ttl_ms: u64,
  ) -> DriverResult<LeaseInfo> {
    if let Some(cur) = self.lease_map.get(&shard)
      && now_ms.0 < cur.expire_ms.0
      && cur.owner != owner
    {
      return Err(DriverErr::NotLeader {
        hint: Some(cur.owner),
      });
    }
    let epoch = self.alloc_epoch(shard);
    let info = LeaseInfo {
      shard,
      owner,
      epoch,
      expire_ms: DeadlineMs(now_ms.0.saturating_add(ttl_ms)),
    };
    self.lease_map.insert(shard, info);
    Ok(info)
  }

  async fn renew(
    &mut self,
    shard: ShardId,
    owner: NodeId,
    epoch: Epoch,
    now_ms: DeadlineMs,
    ttl_ms: u64,
  ) -> DriverResult<LeaseInfo> {
    let cur = self
      .lease_map
      .get_mut(&shard)
      .ok_or_else(|| DriverErr::NotFound("shard lease not found".into()))?;
    if cur.epoch != epoch {
      return Err(DriverErr::StaleEpoch {
        expected: cur.epoch,
        actual: epoch,
      });
    }
    if cur.owner != owner {
      return Err(DriverErr::NotLeader {
        hint: Some(cur.owner),
      });
    }
    if now_ms.0 >= cur.expire_ms.0 {
      return Err(DriverErr::LeaseExpired);
    }
    cur.expire_ms = DeadlineMs(now_ms.0.saturating_add(ttl_ms));
    Ok(*cur)
  }

  async fn revoke(&mut self, shard: ShardId, epoch: Epoch) -> DriverResult<()> {
    let cur = self
      .lease_map
      .get(&shard)
      .ok_or_else(|| DriverErr::NotFound("shard lease not found".into()))?;
    if cur.epoch != epoch {
      return Err(DriverErr::StaleEpoch {
        expected: cur.epoch,
        actual: epoch,
      });
    }
    self.lease_map.remove(&shard);
    Ok(())
  }

  async fn check_epoch(
    &self,
    shard: ShardId,
    epoch: Epoch,
    now_ms: DeadlineMs,
  ) -> DriverResult<LeaseInfo> {
    let cur = self
      .lease_map
      .get(&shard)
      .ok_or_else(|| DriverErr::NotFound("shard lease not found".into()))?;
    if cur.epoch != epoch {
      return Err(DriverErr::StaleEpoch {
        expected: cur.epoch,
        actual: epoch,
      });
    }
    if now_ms.0 >= cur.expire_ms.0 {
      return Err(DriverErr::LeaseExpired);
    }
    Ok(*cur)
  }
}
