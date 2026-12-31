//! Sharded batch snapshot reads aggregating by `(owner_node, shard_id)` with local zero-hop bypass.

use std::collections::BTreeMap;

use anydb_cluster_route::RouteTarget;
use anydb_spi_type::{NodeId, ShardId};
use hio_exec::{join_all, sleep};
use hio_rpc::{CallBudget, RpcConn};
use hio_trait::UdpDriver;
use hlc_clock::{HlcTs, WallClock};

use super::{
  ClusterTxnCoord, INTENT_RESOLVE_MAX_RETRY, IntentLockRef,
  read_scan::{
    LOCK_BACKOFF_GUARD, LOCK_BACKOFF_POLICY, LOCK_BACKOFF_RETRY_MAX, backoff_key_locked,
  },
};
use crate::{
  KvLocalStore, KvRpcErr,
  proto::{
    KV_WIRE_VERSION, KvTxnBatchGetItem, KvTxnBatchGetLock, KvTxnBatchGetReq, MAX_BATCH_GET_KEYS,
  },
  proto_reader::{KvReaderLease, KvTxnBatchGetLeasedReq},
};

fn batch_internal(msg: &'static str) -> KvRpcErr {
  KvRpcErr::Internal(Box::from(msg))
}

pub(super) type BatchKeyGroup<'a> = Vec<(usize, &'a [u8])>;
type BatchLatestGroup<'a> = (RouteTarget, BatchKeyGroup<'a>);

/// Deduplicates batch request keys while preserving original slot order.
pub(super) fn dedup_batch_keys<'a>(key_li: &[&'a [u8]]) -> (Vec<usize>, Vec<&'a [u8]>) {
  let mut unique_map: BTreeMap<&'a [u8], usize> = BTreeMap::new();
  let mut slot_uid = Vec::with_capacity(key_li.len());
  let mut unique_key_li = Vec::with_capacity(key_li.len());
  for &key in key_li {
    if let Some(&uid) = unique_map.get(key) {
      slot_uid.push(uid);
      continue;
    }
    let uid = unique_key_li.len();
    unique_map.insert(key, uid);
    unique_key_li.push(key);
    slot_uid.push(uid);
  }
  (slot_uid, unique_key_li)
}

/// Expands unique-key results back into the original request slot order.
pub(super) fn fill_batch_slots(
  slot_uid: &[usize],
  unique_val_li: &[Option<Option<Vec<u8>>>],
) -> Result<Vec<Option<Vec<u8>>>, KvRpcErr> {
  let mut out = Vec::with_capacity(slot_uid.len());
  for &uid in slot_uid {
    let Some(slot) = unique_val_li.get(uid) else {
      return Err(batch_internal("batch_get missing result slot"));
    };
    let Some(val) = slot else {
      return Err(batch_internal("batch_get missing result slot"));
    };
    out.push(val.clone());
  }
  Ok(out)
}

#[derive(Clone, Copy)]
pub(super) enum BatchShardRead {
  Latest {
    target: RouteTarget,
    read_ts: HlcTs,
  },
  Leased {
    target: RouteTarget,
    lease: KvReaderLease,
  },
}

fn mark_batch_slot(pending: &[usize], seen: &mut [bool], raw_idx: u32) -> Result<usize, KvRpcErr> {
  let slot =
    usize::try_from(raw_idx).map_err(|_| batch_internal("batch_get response index overflow"))?;
  let Some(&uid) = pending.get(slot) else {
    return Err(batch_internal("batch_get response index out of range"));
  };
  let Some(flag) = seen.get_mut(slot) else {
    return Err(batch_internal("batch_get response slot out of range"));
  };
  if *flag {
    return Err(batch_internal("batch_get duplicate response slot"));
  }
  *flag = true;
  Ok(uid)
}

impl<
  D: UdpDriver + 'static,
  S: KvLocalStore + 'static,
  W: WallClock + 'static,
  C: RpcConn + 'static,
> ClusterTxnCoord<D, S, W, C>
{
  /// Executes a latest-snapshot batch read grouped by `(owner_node, shard_id)`.
  pub(super) async fn batch_get_latest_at(
    &self,
    key_li: &[&[u8]],
    read_ts: HlcTs,
    budget: CallBudget,
  ) -> Result<Vec<Option<Vec<u8>>>, KvRpcErr> {
    if key_li.is_empty() {
      return Ok(Vec::new());
    }
    let (slot_uid, unique_key_li) = dedup_batch_keys(key_li);
    let now_ms = self.now_ms.get();
    let mut group_map: BTreeMap<(NodeId, ShardId), BatchLatestGroup<'_>> = BTreeMap::new();
    for (uid, &key) in unique_key_li.iter().enumerate() {
      let target = self
        .client
        .route_key(key, now_ms)
        .map_err(|err| KvRpcErr::Internal(err.to_string().into()))?;
      group_map
        .entry((target.owner, target.shard))
        .or_insert((target, Vec::new()))
        .1
        .push((uid, key));
    }
    let fut_li: Vec<_> = group_map
      .into_values()
      .map(|(target, key_group)| async move {
        let keys: Vec<&[u8]> = key_group.iter().map(|&(_, key)| key).collect();
        let mode = BatchShardRead::Latest { target, read_ts };
        let vals = self.run_batch_group(&mode, &keys, budget, now_ms).await?;
        if vals.len() != key_group.len() {
          return Err(batch_internal("batch_get shard result count mismatch"));
        }
        let mut out = Vec::with_capacity(key_group.len());
        for ((uid, _), val) in key_group.into_iter().zip(vals) {
          out.push((uid, val));
        }
        Ok(out)
      })
      .collect();
    let res_li = join_all(fut_li).await;
    let mut unique_val_li: Vec<Option<Option<Vec<u8>>>> =
      (0..unique_key_li.len()).map(|_| None).collect();
    for res in res_li {
      let pairs = res?;
      for (uid, val) in pairs {
        let Some(slot) = unique_val_li.get_mut(uid) else {
          return Err(batch_internal("batch_get slot index out of range"));
        };
        if slot.is_some() {
          return Err(batch_internal("batch_get duplicate slot result"));
        }
        *slot = Some(val);
      }
    }
    fill_batch_slots(&slot_uid, &unique_val_li)
  }

  pub(super) async fn run_batch_group(
    &self,
    mode: &BatchShardRead,
    keys: &[&[u8]],
    budget: CallBudget,
    now_ms: u64,
  ) -> Result<Vec<Option<Vec<u8>>>, KvRpcErr> {
    if keys.len() <= MAX_BATCH_GET_KEYS {
      return self.run_batch_group_chunk(mode, keys, budget, now_ms).await;
    }
    let mut out = Vec::with_capacity(keys.len());
    for chunk in keys.chunks(MAX_BATCH_GET_KEYS) {
      let vals = self
        .run_batch_group_chunk(mode, chunk, budget, now_ms)
        .await?;
      out.extend(vals);
    }
    Ok(out)
  }

  async fn run_batch_group_chunk(
    &self,
    mode: &BatchShardRead,
    keys: &[&[u8]],
    budget: CallBudget,
    now_ms: u64,
  ) -> Result<Vec<Option<Vec<u8>>>, KvRpcErr> {
    let len = keys.len();
    let mut results: Vec<Option<Option<Vec<u8>>>> = (0..len).map(|_| None).collect();
    let mut pending: Vec<usize> = (0..len).collect();
    let mut backoff_li: Vec<u32> = vec![0; len];
    let mut rpc_lock_backoff_cnt = 0_u32;
    for attempt in 0..INTENT_RESOLVE_MAX_RETRY {
      if pending.is_empty() {
        break;
      }
      if budget.is_expired() {
        return Err(KvRpcErr::Timeout);
      }
      let mut req_key_li = Vec::with_capacity(pending.len());
      for &uid in &pending {
        let Some(&key) = keys.get(uid) else {
          return Err(batch_internal("batch_get key index out of range"));
        };
        req_key_li.push(key.to_vec());
      }
      let (item_li, lock_li) = match self
        .send_batch_request(mode, req_key_li, budget, now_ms)
        .await
      {
        Ok(res) => res,
        Err(KvRpcErr::KeyLocked) => {
          backoff_key_locked(&mut rpc_lock_backoff_cnt, budget).await?;
          continue;
        }
        Err(err) => return Err(err),
      };
      if item_li.len().saturating_add(lock_li.len()) != pending.len() {
        return Err(batch_internal("batch_get response slot count mismatch"));
      }
      let mut seen = vec![false; pending.len()];
      let mut retry_li = Vec::new();
      for item in item_li {
        let uid = mark_batch_slot(&pending, &mut seen, item.idx)?;
        let Some(slot) = results.get_mut(uid) else {
          return Err(batch_internal("batch_get result slot out of range"));
        };
        *slot = Some(if item.found { Some(item.val) } else { None });
      }
      let mut need_backoff = false;
      for lock in lock_li {
        let uid = mark_batch_slot(&pending, &mut seen, lock.idx)?;
        let Some(&key) = keys.get(uid) else {
          return Err(batch_internal("batch_get key index out of range"));
        };
        match self
          .resolve_intent_lock_with_budget(
            &IntentLockRef {
              key,
              txn_id: lock.txn_id,
              start_ts: HlcTs::new(lock.start_ms, lock.start_log),
              primary_key: &lock.primary_key,
              expire_ms: lock.expire_ms,
            },
            budget,
          )
          .await
        {
          Ok(()) => retry_li.push(uid),
          Err(KvRpcErr::KeyLocked) => {
            let Some(cnt) = backoff_li.get_mut(uid) else {
              return Err(batch_internal("batch_get backoff slot out of range"));
            };
            if *cnt < LOCK_BACKOFF_RETRY_MAX
              && budget
                .remaining()
                .is_some_and(|rem| rem > LOCK_BACKOFF_GUARD)
            {
              *cnt = cnt.saturating_add(1);
              need_backoff = true;
              retry_li.push(uid);
            } else {
              return Err(KvRpcErr::KeyLocked);
            }
          }
          Err(err) => return Err(err),
        }
      }
      if !seen.iter().all(|&slot| slot) {
        return Err(batch_internal("batch_get response missing slot"));
      }
      if need_backoff {
        sleep(LOCK_BACKOFF_POLICY.equal_jitter_delay(attempt)).await;
      }
      pending = retry_li;
    }
    if !pending.is_empty() {
      return Err(KvRpcErr::KeyLocked);
    }
    let mut out = Vec::with_capacity(len);
    for slot in results {
      let Some(val) = slot else {
        return Err(batch_internal("batch_get result slot missing"));
      };
      out.push(val);
    }
    Ok(out)
  }

  async fn send_batch_request(
    &self,
    mode: &BatchShardRead,
    key_li: Vec<Vec<u8>>,
    budget: CallBudget,
    now_ms: u64,
  ) -> Result<(Vec<KvTxnBatchGetItem>, Vec<KvTxnBatchGetLock>), KvRpcErr> {
    match *mode {
      BatchShardRead::Latest { target, read_ts } => {
        let req = KvTxnBatchGetReq {
          wire_ver: KV_WIRE_VERSION,
          shard_id: target.shard.0,
          epoch: target.shard_epoch.map(|epoch| epoch.0),
          read_ms: read_ts.physical_ms,
          read_log: read_ts.logical,
          key_li,
        };
        let resp = self
          .client
          .txn_batch_get_shard_with_budget(target, req, budget, now_ms)
          .await?;
        Ok((resp.item_li, resp.lock_li))
      }
      BatchShardRead::Leased { target, lease } => {
        let req = KvTxnBatchGetLeasedReq {
          wire_ver: KV_WIRE_VERSION,
          lease,
          key_li,
        };
        let resp = self
          .client
          .txn_batch_get_leased_with_budget(target, req, budget)
          .await?;
        Ok((resp.item_li, resp.lock_li))
      }
    }
  }
}
