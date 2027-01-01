//! Deadline and shard-fence verification helpers for [`super::RemoteKvStore`].

use std::collections::BTreeMap;

use anydb_kv_rpc::{KvLocalStore, KvRpcErr, map_rpc_to_kv_err};
use anydb_spi_kv::{KvErr, KvResult, ShardFence, WriteItem};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};

use super::{MAX_KEY_LEN, RemoteKvStore};

pub(in crate::server) fn map_rpc_err_with_fences(err: KvRpcErr, fence_li: &[ShardFence]) -> KvErr {
  let actual = match &err {
    KvRpcErr::StaleEpoch { shard, .. } => fence_li
      .iter()
      .find(|f| f.shard == *shard)
      .map_or(Epoch::new(0), |f| f.epoch),
    _ => Epoch::new(0),
  };
  map_rpc_to_kv_err(err, actual)
}

/// Rejects already-expired deadlines cleanly on the remote path.
pub(in crate::server) fn check_remote_deadline<S: KvLocalStore + 'static>(
  remote: &RemoteKvStore<S>,
  deadline: Option<DeadlineMs>,
) -> KvResult<()> {
  let now = remote.refresh_now()?;
  match deadline {
    Some(dl) if dl.get() == 0 || now >= dl.get() => Err(KvErr::LockTimeout),
    _ => Ok(()),
  }
}

fn verify_target_fence(
  fence: ShardFence,
  owner: NodeId,
  shard_epoch: Option<Epoch>,
) -> KvResult<()> {
  if fence.owner != owner {
    return Err(KvErr::NotOwner {
      expected: owner,
      actual: fence.owner,
    });
  }
  let Some(expected) = shard_epoch else {
    return Err(KvErr::StaleEpoch {
      expected: Epoch::new(0),
      actual: fence.epoch,
    });
  };
  if fence.epoch != expected {
    return Err(KvErr::StaleEpoch {
      expected,
      actual: fence.epoch,
    });
  }
  Ok(())
}

/// Validates caller shard fences against the client's current routing epoch and shard owner.
pub(in crate::server) fn check_remote_fences<S: KvLocalStore + 'static>(
  remote: &RemoteKvStore<S>,
  fence_li: &[ShardFence],
  item_li: &[WriteItem],
) -> KvResult<()> {
  let now_ms = remote.refresh_now()?;
  if fence_li.is_empty() {
    let target = item_li
      .first()
      .and_then(|item| remote.client.route_key(&item.key, now_ms).ok());
    if let Some(t) = target.as_ref()
      && t.shard_epoch.is_none()
    {
      remote.client.nudge_topo_refresh(t.shard);
    }
    let expected = target
      .and_then(|t| t.shard_epoch)
      .unwrap_or_else(|| Epoch::new(0));
    return Err(KvErr::StaleEpoch {
      expected,
      actual: Epoch::new(0),
    });
  }
  let mut fence_map: BTreeMap<ShardId, ShardFence> = BTreeMap::new();
  for &fence in fence_li {
    if let Some(prev) = fence_map.insert(fence.shard, fence)
      && prev != fence
    {
      return Err(KvErr::StaleEpoch {
        expected: prev.epoch,
        actual: fence.epoch,
      });
    }
  }
  if item_li.is_empty() {
    for &fence in fence_map.values() {
      let target = remote
        .client
        .route_shard(fence.shard, now_ms)
        .map_err(|e| KvErr::Internal(e.to_string().into()))?;
      if target.shard_epoch.is_none() {
        remote.client.nudge_topo_refresh(target.shard);
      }
      verify_target_fence(fence, target.owner, target.shard_epoch)?;
    }
    return Ok(());
  }
  for item in item_li {
    let target = remote
      .client
      .route_key(&item.key, now_ms)
      .map_err(|e| KvErr::Internal(e.to_string().into()))?;
    if target.shard_epoch.is_none() {
      remote.client.nudge_topo_refresh(target.shard);
    }
    let Some(&fence) = fence_map.get(&target.shard) else {
      return Err(KvErr::StaleEpoch {
        expected: target.shard_epoch.unwrap_or_else(|| Epoch::new(0)),
        actual: Epoch::new(0),
      });
    };
    verify_target_fence(fence, target.owner, target.shard_epoch)?;
  }
  Ok(())
}

/// Derives route lookup shard fence from a remote client (`IF17`).
pub(in crate::server) fn remote_shard_fence<S: KvLocalStore + 'static>(
  remote: &RemoteKvStore<S>,
  key: &[u8],
) -> KvResult<ShardFence> {
  if key.len() > MAX_KEY_LEN {
    return Err(KvErr::KeyTooLarge);
  }
  let now_ms = remote.refresh_now()?;
  let target = remote
    .client
    .route_key(key, now_ms)
    .map_err(|err| KvErr::Internal(err.to_string().into()))?;
  if !target.is_local && !remote.client.has_open_peer(target.owner) {
    remote.client.nudge_topo_refresh(target.shard);
    return Err(KvErr::StaleEpoch {
      expected: Epoch::new(0),
      actual: Epoch::new(0),
    });
  }
  let Some(epoch) = target.shard_epoch else {
    remote.client.nudge_topo_refresh(target.shard);
    #[cfg(feature = "role-kv")]
    if target.is_local {
      remote.nudge_local_acquire(target.shard);
    }
    return Err(KvErr::StaleEpoch {
      expected: Epoch::new(0),
      actual: Epoch::new(0),
    });
  };
  Ok(ShardFence::new(target.shard, target.owner, epoch))
}
