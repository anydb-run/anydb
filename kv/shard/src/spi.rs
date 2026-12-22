//! `anydb_spi_cluster::LeaseSpi` adapter for [`ShardMgr`].

use anydb_kv_lsm::LsmErr;
use anydb_spi_cluster::{DriverErr, DriverResult, LeaseInfo, LeaseSpi};
use anydb_spi_obj::{Epoch, ObjStore};
use anydb_spi_type::{DeadlineMs, Epoch as SpiEpoch, NodeId as SpiNodeId, ShardId as SpiShardId};
use memento_hash::{NodeId, ShardId};

use crate::{
  error::ShardErr,
  mgr::{ShardLease, ShardMgr},
};

#[inline]
fn map_lease(lease: ShardLease) -> LeaseInfo {
  LeaseInfo {
    shard: SpiShardId(lease.shard_id.0),
    owner: SpiNodeId(lease.owner.0),
    epoch: SpiEpoch(lease.epoch.0),
    expire_ms: DeadlineMs(lease.expire_ms),
  }
}

fn map_shard_err(err: ShardErr) -> DriverErr {
  match err {
    ShardErr::ShardNotHeld(id) => DriverErr::NotFound(format!("shard {id} lease not found").into()),
    ShardErr::Draining(_) => DriverErr::Fenced,
    ShardErr::LeaseExpired(_) => DriverErr::LeaseExpired,
    ShardErr::Fenced {
      expected, actual, ..
    }
    | ShardErr::Lsm(LsmErr::Fenced { expected, actual }) => DriverErr::StaleEpoch {
      expected: SpiEpoch(expected.0),
      actual: SpiEpoch(actual.0),
    },
    ShardErr::Lsm(other) => DriverErr::Io(other.to_string().into()),
    ShardErr::InvalidCfg(msg) => DriverErr::Internal(msg),
  }
}

fn not_found(shard: SpiShardId) -> DriverErr {
  DriverErr::NotFound(format!("shard {shard} lease not found").into())
}

impl<O: ObjStore + Clone> LeaseSpi for ShardMgr<O> {
  async fn acquire(
    &mut self,
    shard: SpiShardId,
    owner: SpiNodeId,
    now_ms: DeadlineMs,
    ttl_ms: u64,
  ) -> DriverResult<LeaseInfo> {
    let shard_id = ShardId(shard.0);
    let target_owner = NodeId(owner.0);

    // Check active local ownership before issuing an object-store fence.
    {
      let map = self.held_map.borrow();
      if let Some(held) = map.get(&shard_id) {
        if held.draining {
          return Err(DriverErr::Fenced);
        }
        if now_ms.0 < held.lease.expire_ms && held.lease.owner != target_owner {
          return Err(DriverErr::NotLeader {
            hint: Some(SpiNodeId(held.lease.owner.0)),
          });
        }
      }
    }

    if target_owner != self.self_node {
      return Err(DriverErr::NotLeader { hint: None });
    }

    let next_epoch = Epoch(
      self
        .epoch_map
        .borrow()
        .get(&shard_id)
        .copied()
        .unwrap_or(0)
        .saturating_add(1),
    );
    let lease = self
      .acquire_or_takeover_with_ttl(shard_id, next_epoch, now_ms.0, ttl_ms)
      .await
      .map_err(map_shard_err)?;
    Ok(map_lease(lease))
  }

  async fn renew(
    &mut self,
    shard: SpiShardId,
    owner: SpiNodeId,
    epoch: SpiEpoch,
    now_ms: DeadlineMs,
    ttl_ms: u64,
  ) -> DriverResult<LeaseInfo> {
    let shard_id = ShardId(shard.0);
    let mut map = self.held_map.borrow_mut();
    let held = map.get_mut(&shard_id).ok_or_else(|| not_found(shard))?;
    if held.draining {
      return Err(DriverErr::Fenced);
    }
    if held.lease.epoch != Epoch(epoch.0) {
      return Err(DriverErr::StaleEpoch {
        expected: SpiEpoch(held.lease.epoch.0),
        actual: epoch,
      });
    }
    if held.lease.owner != NodeId(owner.0) {
      return Err(DriverErr::NotLeader {
        hint: Some(SpiNodeId(held.lease.owner.0)),
      });
    }
    if now_ms.0 >= held.lease.expire_ms {
      return Err(DriverErr::LeaseExpired);
    }
    held.lease.expire_ms = now_ms.0.saturating_add(ttl_ms);
    Ok(map_lease(held.lease))
  }

  async fn revoke(&mut self, shard: SpiShardId, epoch: SpiEpoch) -> DriverResult<()> {
    let shard_id = ShardId(shard.0);
    let held_epoch = {
      let map = self.held_map.borrow();
      let held = map.get(&shard_id).ok_or_else(|| not_found(shard))?;
      held.lease.epoch
    };
    if held_epoch != Epoch(epoch.0) {
      return Err(DriverErr::StaleEpoch {
        expected: SpiEpoch(held_epoch.0),
        actual: epoch,
      });
    }
    self.drain_shard(shard_id).await.map_err(map_shard_err)
  }

  async fn check_epoch(
    &self,
    shard: SpiShardId,
    epoch: SpiEpoch,
    now_ms: DeadlineMs,
  ) -> DriverResult<LeaseInfo> {
    let shard_id = ShardId(shard.0);
    let map = self.held_map.borrow();
    let held = map.get(&shard_id).ok_or_else(|| not_found(shard))?;
    if held.draining {
      return Err(DriverErr::Fenced);
    }
    if held.lease.epoch != Epoch(epoch.0) {
      return Err(DriverErr::StaleEpoch {
        expected: SpiEpoch(held.lease.epoch.0),
        actual: epoch,
      });
    }
    if now_ms.0 >= held.lease.expire_ms {
      return Err(DriverErr::LeaseExpired);
    }
    Ok(map_lease(held.lease))
  }
}
