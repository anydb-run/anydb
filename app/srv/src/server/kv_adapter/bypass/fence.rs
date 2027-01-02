//! Local-primary fence validation and shard error mapping helpers.

use anydb_cluster_route::RouteTarget;
use anydb_kv_rpc::{KvRpcErr, map_rpc_to_kv_err};
use anydb_kv_shard::ShardErr;
use anydb_spi_kv::{KvErr, KvResult, ShardFence};
use anydb_spi_type::{Epoch, NodeId, ShardId};

use super::local_dispatch;
use crate::server::{kv_remote::RemoteKvStore, node_kv_dispatch::NodeCoreKvDispatch};

pub(super) const fn is_route_stale_shard_err(err: &ShardErr) -> bool {
  matches!(
    err,
    ShardErr::ShardNotHeld(_)
      | ShardErr::Draining(_)
      | ShardErr::LeaseExpired(_)
      | ShardErr::Fenced { .. }
  )
}

pub(super) fn map_unregistered_shard_err(err: ShardErr) -> KvErr {
  match err {
    ShardErr::ShardNotHeld(_) | ShardErr::Draining(_) | ShardErr::LeaseExpired(_) => {
      KvErr::StaleEpoch {
        expected: Epoch::new(0),
        actual: Epoch::new(0),
      }
    }
    ShardErr::Fenced { expected, .. } => KvErr::StaleEpoch {
      expected,
      actual: Epoch::new(0),
    },
    ShardErr::SnapshotTooOld { .. } => KvErr::SnapshotTooOld,
    other => KvErr::Internal(other.to_string().into()),
  }
}

pub(super) fn map_registered_shard_err(
  dispatch: &NodeCoreKvDispatch,
  shard: ShardId,
  err: ShardErr,
) -> KvErr {
  map_rpc_to_kv_err(
    dispatch.local_store.map_reader_err(shard, err),
    Epoch::new(0),
  )
}

pub(super) fn map_register_shard_err(
  dispatch: &NodeCoreKvDispatch,
  shard: ShardId,
  expected_epoch: Epoch,
  err: ShardErr,
) -> KvErr {
  let rpc_err = match err {
    ShardErr::LeaseExpired(_) => {
      let now_ms = match dispatch.mgr.try_current_now_ms() {
        Ok(ms) => ms,
        Err(e) => return KvErr::Internal(e.to_string().into()),
      };
      match dispatch.mgr.engine(shard, now_ms) {
        Ok(eng) => {
          if eng.epoch() != expected_epoch {
            KvRpcErr::StaleEpoch {
              shard,
              expected: eng.epoch(),
              hint_owner: dispatch.mgr.lease(shard).map(|l| l.owner),
            }
          } else {
            KvRpcErr::Unavailable("reader registration lease window elapsed".into())
          }
        }
        Err(ShardErr::ShardNotHeld(_) | ShardErr::Draining(_) | ShardErr::LeaseExpired(_)) => {
          KvRpcErr::NotHeld(shard)
        }
        Err(other) => {
          return map_unregistered_shard_err(other);
        }
      }
    }
    other => dispatch.local_store.map_reader_err(shard, other),
  };
  map_rpc_to_kv_err(rpc_err, Epoch::new(0))
}

pub(super) fn bound_route_mismatch_kv_err(bound: RouteTarget, target: RouteTarget) -> KvErr {
  if let Some(expected) = target.shard_epoch
    && bound.shard_epoch != Some(expected)
  {
    return KvErr::StaleEpoch {
      expected,
      actual: bound.shard_epoch.unwrap_or_else(|| Epoch::new(0)),
    };
  }
  if bound.owner != target.owner {
    return KvErr::NotOwner {
      expected: target.owner,
      actual: bound.owner,
    };
  }
  KvErr::SnapshotTooOld
}

fn check_local_primary_lease(
  dispatch: &NodeCoreKvDispatch,
  shard: ShardId,
  expected_owner: NodeId,
  expected_epoch: Epoch,
  mgr_now_ms: u64,
) -> Option<KvResult<()>> {
  if expected_owner != dispatch.self_node {
    return None;
  }
  let lease = dispatch.mgr.lease(shard)?;
  if lease.owner != expected_owner {
    return Some(Err(KvErr::NotOwner {
      expected: lease.owner,
      actual: expected_owner,
    }));
  }
  if lease.epoch != expected_epoch {
    return Some(Err(KvErr::StaleEpoch {
      expected: lease.epoch,
      actual: expected_epoch,
    }));
  }
  match dispatch.mgr.engine(shard, mgr_now_ms) {
    Ok(_) => Some(Ok(())),
    Err(ShardErr::Fenced { expected, .. }) => Some(Err(KvErr::StaleEpoch {
      expected,
      actual: expected_epoch,
    })),
    Err(ShardErr::Draining(_) | ShardErr::LeaseExpired(_) | ShardErr::ShardNotHeld(_)) => {
      Some(Err(KvErr::StaleEpoch {
        expected: Epoch::new(0),
        actual: expected_epoch,
      }))
    }
    Err(other) => Some(Err(KvErr::Internal(other.to_string().into()))),
  }
}

/// Validates a same-core local primary shard fence before returning it to callers.
pub(in crate::server::kv_adapter) fn check_local_shard_fence(
  store: &RemoteKvStore,
  key: &[u8],
) -> KvResult<Option<ShardFence>> {
  let Some(dispatch) = local_dispatch(store) else {
    return Ok(None);
  };
  if key.len() > 4096 {
    return Err(KvErr::KeyTooLarge);
  }
  let route_now_ms = store.refresh_now()?;
  let Ok(target) = store.client.route_key(key, route_now_ms) else {
    return Ok(None);
  };
  let Some(epoch) = target.shard_epoch else {
    return Ok(None);
  };
  if !target.is_local {
    return Ok(None);
  }
  let mgr_now_ms = dispatch
    .mgr
    .try_current_now_ms()
    .map_err(|err| KvErr::Internal(err.to_string().into()))?;
  match check_local_primary_lease(dispatch, target.shard, target.owner, epoch, mgr_now_ms) {
    Some(Ok(())) => Ok(Some(ShardFence::new(target.shard, target.owner, epoch))),
    Some(Err(err)) => {
      store.client.invalidate_shard_route(target.shard);
      Err(err)
    }
    None => Ok(None),
  }
}

/// Pre-write check validating locally held shard leases before committing writes.
pub(in crate::server::kv_adapter) fn check_local_fences(
  store: &RemoteKvStore,
  fence_li: &[ShardFence],
) -> KvResult<()> {
  let Some(dispatch) = local_dispatch(store) else {
    return Ok(());
  };
  if fence_li.is_empty() {
    return Ok(());
  }
  let mgr_now_ms = dispatch
    .mgr
    .try_current_now_ms()
    .map_err(|err| KvErr::Internal(err.to_string().into()))?;
  for &fence in fence_li {
    if fence.owner == dispatch.self_node
      && let Some(Err(err)) =
        check_local_primary_lease(dispatch, fence.shard, fence.owner, fence.epoch, mgr_now_ms)
    {
      store.client.invalidate_shard_route(fence.shard);
      return Err(err);
    }
  }
  Ok(())
}
