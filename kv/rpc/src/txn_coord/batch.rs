//! Sharded batch snapshot reads aggregating by `(owner_node, shard_id)` with local zero-hop bypass.

use core::mem;
use std::{collections::BTreeMap, rc::Rc};

use anydb_cluster_route::RouteTarget;
use anydb_spi_type::{NodeId, ShardId};
use hio_exec::{debug_cold_pin, join, join_all, sleep};
use hio_rpc::{CallBudget, RpcConn};
use hio_trait::UdpDriver;
use hlc_clock::{HlcTs, WallClock};
use ihash::{HashMap, HashMapExt};

use super::{
  ClusterTxnCoord, INTENT_RESOLVE_MAX_RETRY, IntentLockRef,
  read_scan::{
    LATEST, LOCK_BACKOFF_GUARD, LOCK_BACKOFF_POLICY, LOCK_BACKOFF_RETRY_MAX, backoff_key_locked,
  },
};
use crate::{
  KvLocalStore, KvRpcErr,
  client::route_err_to_kv,
  proto::{
    KV_WIRE_VERSION, KvTxnBatchGetItem, KvTxnBatchGetLock, KvTxnBatchGetReq, KvTxnMultiBatchGetReq,
    KvTxnShardBatchGet, MAX_BATCH_GET_KEYS, decode_err,
  },
  proto_reader::{KvReaderLease, KvTxnBatchGetLeasedReq},
};

const LINEAR_DEDUP_LIMIT: usize = 16;

fn batch_internal(msg: &'static str) -> KvRpcErr {
  KvRpcErr::Internal(Box::from(msg))
}

pub(super) type BatchKeyGroup<'a> = Vec<(usize, &'a [u8])>;
type BatchLatestGroup<'a> = (RouteTarget, BatchKeyGroup<'a>);
type InitialBatchResp = Result<(Vec<KvTxnBatchGetItem>, Vec<KvTxnBatchGetLock>), KvRpcErr>;
type MultiShardSlotLi = Vec<(usize, Option<Vec<u8>>)>;

enum BatchDispatchUnit<'a> {
  Shard {
    target: RouteTarget,
    key_group: BatchKeyGroup<'a>,
  },
  MultiOwner {
    owner: NodeId,
    owner_shards: Rc<[ShardId]>,
    shards: Vec<BatchLatestGroup<'a>>,
  },
}

/// Deduplicates batch request keys while preserving original slot order.
pub(super) fn dedup_batch_keys<'a>(key_li: &[&'a [u8]]) -> (Vec<usize>, Vec<&'a [u8]>) {
  if key_li.len() <= 1 {
    return (vec![0; key_li.len()], key_li.to_vec());
  }
  let mut slot_uid = Vec::with_capacity(key_li.len());
  let mut unique_key_li = Vec::with_capacity(key_li.len());
  let mut unique_map =
    (key_li.len() > LINEAR_DEDUP_LIMIT).then(|| HashMap::with_capacity(key_li.len()));
  for &key in key_li {
    let existing = if let Some(map) = &unique_map {
      map.get(key).copied()
    } else {
      unique_key_li.iter().position(|&k| k == key)
    };
    if let Some(uid) = existing {
      slot_uid.push(uid);
      continue;
    }
    let uid = unique_key_li.len();
    if let Some(map) = &mut unique_map {
      map.insert(key, uid);
    }
    unique_key_li.push(key);
    slot_uid.push(uid);
  }
  (slot_uid, unique_key_li)
}

/// Expands single-shard unique-key results into original slot order without cloning
/// values on the last (or sole) occurrence of each unique key.
pub(super) fn expand_batch_slots(
  slot_uid: &[usize],
  unique_val_li: Vec<Option<Vec<u8>>>,
) -> Result<Vec<Option<Vec<u8>>>, KvRpcErr> {
  if slot_uid.len() == unique_val_li.len() {
    return Ok(unique_val_li);
  }
  fill_batch_slots(slot_uid, unique_val_li.into_iter().map(Some).collect())
}

/// Expands unique-key results back into the original request slot order without
/// cloning values on the last (or sole) occurrence of each unique key.
pub(super) fn fill_batch_slots(
  slot_uid: &[usize],
  mut unique_val_li: Vec<Option<Option<Vec<u8>>>>,
) -> Result<Vec<Option<Vec<u8>>>, KvRpcErr> {
  let mut out = Vec::with_capacity(slot_uid.len());
  if slot_uid.len() == unique_val_li.len() {
    for &uid in slot_uid {
      let val = unique_val_li
        .get_mut(uid)
        .and_then(Option::take)
        .ok_or_else(|| batch_internal("batch_get missing result slot"))?;
      out.push(val);
    }
    return Ok(out);
  }
  let mut rem_li = vec![0_usize; unique_val_li.len()];
  for &uid in slot_uid {
    let cnt = rem_li
      .get_mut(uid)
      .ok_or_else(|| batch_internal("batch_get missing result slot"))?;
    *cnt = cnt.saturating_add(1);
  }
  for &uid in slot_uid {
    let cnt = rem_li
      .get_mut(uid)
      .ok_or_else(|| batch_internal("batch_get missing result slot"))?;
    if *cnt == 0 {
      return Err(batch_internal("batch_get missing result slot"));
    }
    *cnt -= 1;
    let slot = unique_val_li
      .get_mut(uid)
      .ok_or_else(|| batch_internal("batch_get missing result slot"))?;
    let val = if *cnt == 0 { slot.take() } else { slot.clone() }
      .ok_or_else(|| batch_internal("batch_get missing result slot"))?;
    out.push(val);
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

fn mark_batch_slot(
  use_all: bool,
  pending: &[usize],
  seen: &mut [bool],
  raw_idx: u32,
) -> Result<usize, KvRpcErr> {
  let slot =
    usize::try_from(raw_idx).map_err(|_| batch_internal("batch_get response index overflow"))?;
  let uid = if use_all {
    if slot >= seen.len() {
      return Err(batch_internal("batch_get response index out of range"));
    }
    slot
  } else {
    let Some(&uid) = pending.get(slot) else {
      return Err(batch_internal("batch_get response index out of range"));
    };
    uid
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

fn apply_batch_shard_pairs(
  unique_val_li: &mut [Option<Option<Vec<u8>>>],
  pairs: MultiShardSlotLi,
) -> Result<(), KvRpcErr> {
  for (uid, val) in pairs {
    let Some(slot) = unique_val_li.get_mut(uid) else {
      return Err(batch_internal("batch_get slot index out of range"));
    };
    if slot.is_some() {
      return Err(batch_internal("batch_get duplicate slot result"));
    }
    *slot = Some(val);
  }
  Ok(())
}

fn apply_multi_shard_ok(
  key_group: &BatchKeyGroup<'_>,
  item_li: Vec<KvTxnBatchGetItem>,
) -> Result<MultiShardSlotLi, KvRpcErr> {
  if item_li.len() != key_group.len() {
    return Err(batch_internal("batch_get response slot count mismatch"));
  }
  let mut out = vec![None; key_group.len()];
  for item in item_li {
    let slot =
      usize::try_from(item.idx).map_err(|_| batch_internal("batch_get response index overflow"))?;
    let Some(dst) = out.get_mut(slot) else {
      return Err(batch_internal("batch_get response index out of range"));
    };
    if dst.is_some() {
      return Err(batch_internal("batch_get duplicate response slot"));
    }
    *dst = Some((key_group[slot].0, item.found.then_some(item.val)));
  }
  out
    .into_iter()
    .map(|slot| slot.ok_or_else(|| batch_internal("batch_get response missing slot")))
    .collect()
}

impl<
  D: UdpDriver + 'static,
  S: KvLocalStore + 'static,
  W: WallClock + 'static,
  C: RpcConn + 'static,
> ClusterTxnCoord<D, S, W, C>
{
  /// Executes an unpinned batch read with single-pass deduplication and routing.
  ///
  /// Single-shard batches keep `read_ts` (allowing `LATEST`); cross-shard batches
  /// always pin `clock.now()` and pack `>= 2` shards per remote owner into
  /// `M_TXN_MULTI_BATCH_GET` packets bounded by [`MAX_BATCH_GET_KEYS`].
  pub(super) async fn batch_get_latest_at(
    &self,
    key_li: &[&[u8]],
    read_ts: HlcTs,
    budget: CallBudget,
  ) -> Result<Vec<Option<Vec<u8>>>, KvRpcErr> {
    if key_li.is_empty() {
      return Ok(Vec::new());
    }
    let now_ms = self.now_ms.get();
    if key_li.len() == 1 {
      let target = self
        .client
        .route_key(key_li[0], now_ms)
        .map_err(route_err_to_kv)?;
      let mode = BatchShardRead::Latest { target, read_ts };
      return self.run_batch_group(&mode, key_li, budget, now_ms).await;
    }

    let mut slot_uid = Vec::with_capacity(key_li.len());
    let mut unique_keys: Vec<&[u8]> = Vec::with_capacity(key_li.len());
    let mut unique_map =
      (key_li.len() > LINEAR_DEDUP_LIMIT).then(|| HashMap::with_capacity(key_li.len()));
    let mut first_target: Option<RouteTarget> = None;
    let mut group_map: Option<BTreeMap<(NodeId, ShardId), BatchLatestGroup<'_>>> = None;

    for &key in key_li {
      let existing_uid = if let Some(map) = &unique_map {
        map.get(key).copied()
      } else {
        unique_keys.iter().position(|&k| k == key)
      };
      if let Some(uid) = existing_uid {
        slot_uid.push(uid);
        continue;
      }
      let uid = unique_keys.len();
      if let Some(map) = &mut unique_map {
        map.insert(key, uid);
      }
      unique_keys.push(key);
      slot_uid.push(uid);

      let target = self
        .client
        .route_key(key, now_ms)
        .map_err(route_err_to_kv)?;
      if let Some(map) = &mut group_map {
        map
          .entry((target.owner, target.shard))
          .or_insert((target, Vec::new()))
          .1
          .push((uid, key));
      } else if let Some(first) = first_target {
        if (target.owner, target.shard) != (first.owner, first.shard) {
          let mut map = BTreeMap::new();
          let first_group: BatchKeyGroup<'_> = unique_keys[..uid]
            .iter()
            .enumerate()
            .map(|(i, &k)| (i, k))
            .collect();
          map.insert((first.owner, first.shard), (first, first_group));
          map.insert((target.owner, target.shard), (target, vec![(uid, key)]));
          group_map = Some(map);
        }
      } else {
        first_target = Some(target);
      }
    }

    let Some(group_map) = group_map else {
      let Some(target) = first_target else {
        return Ok(Vec::new());
      };
      let mode = BatchShardRead::Latest { target, read_ts };
      let vals = self
        .run_batch_group(&mode, &unique_keys, budget, now_ms)
        .await?;
      if vals.len() != unique_keys.len() {
        return Err(batch_internal("batch_get shard result count mismatch"));
      }
      return expand_batch_slots(&slot_uid, vals);
    };

    // Never allow cross-shard reads to run unpinned at `LATEST`.
    let pinned_ts = if read_ts == LATEST {
      self
        .clock
        .now()
        .map_err(|err| KvRpcErr::Internal(err.to_string().into()))?
    } else {
      read_ts
    };
    self
      .batch_get_latest_multi(
        group_map,
        &slot_uid,
        unique_keys.len(),
        (pinned_ts, budget, now_ms),
      )
      .await
  }

  async fn run_batch_shard_latest(
    &self,
    target: RouteTarget,
    key_group: BatchKeyGroup<'_>,
    ctx: (HlcTs, CallBudget, u64),
    initial: Option<InitialBatchResp>,
  ) -> Result<MultiShardSlotLi, KvRpcErr> {
    let (read_ts, budget, now_ms) = ctx;
    let keys: Vec<&[u8]> = key_group.iter().map(|&(_, key)| key).collect();
    let mode = BatchShardRead::Latest { target, read_ts };
    let vals = if let Some(first) = initial {
      self
        .run_batch_group_chunk_with_initial(&mode, &keys, budget, now_ms, Some(first))
        .await?
    } else {
      self.run_batch_group(&mode, &keys, budget, now_ms).await?
    };
    if vals.len() != key_group.len() {
      return Err(batch_internal("batch_get shard result count mismatch"));
    }
    Ok(
      key_group
        .into_iter()
        .zip(vals)
        .map(|((uid, _), val)| (uid, val))
        .collect(),
    )
  }

  fn build_dispatch_units<'a>(
    group_map: BTreeMap<(NodeId, ShardId), BatchLatestGroup<'a>>,
  ) -> Vec<BatchDispatchUnit<'a>> {
    let mut units = Vec::with_capacity(group_map.len());
    let mut iter = group_map.into_iter().peekable();
    while let Some(((owner, _), first)) = iter.next() {
      let is_local = first.0.is_local;
      let mut owner_groups = vec![first];
      while iter.peek().is_some_and(|((next, _), _)| *next == owner) {
        if let Some((_, group)) = iter.next() {
          owner_groups.push(group);
        }
      }
      if is_local || owner_groups.len() == 1 {
        for (target, key_group) in owner_groups {
          units.push(BatchDispatchUnit::Shard { target, key_group });
        }
        continue;
      }
      let owner_shards: Rc<[ShardId]> = owner_groups.iter().map(|(t, _)| t.shard).collect();
      let mut cur_shards: Vec<BatchLatestGroup<'a>> = Vec::new();
      let mut cur_keys = 0_usize;
      let flush = |units: &mut Vec<BatchDispatchUnit<'a>>,
                   mut shards: Vec<BatchLatestGroup<'a>>| {
        if shards.len() == 1 {
          if let Some((target, key_group)) = shards.pop() {
            units.push(BatchDispatchUnit::Shard { target, key_group });
          }
        } else if !shards.is_empty() {
          units.push(BatchDispatchUnit::MultiOwner {
            owner,
            owner_shards: Rc::clone(&owner_shards),
            shards,
          });
        }
      };
      for (target, mut key_group) in owner_groups {
        while key_group.len() > MAX_BATCH_GET_KEYS {
          let rest = key_group.split_off(MAX_BATCH_GET_KEYS);
          units.push(BatchDispatchUnit::Shard { target, key_group });
          key_group = rest;
        }
        let klen = key_group.len();
        if klen == 0 {
          continue;
        }
        if !cur_shards.is_empty() && cur_keys.saturating_add(klen) > MAX_BATCH_GET_KEYS {
          flush(&mut units, mem::take(&mut cur_shards));
          cur_keys = 0;
        }
        cur_keys = cur_keys.saturating_add(klen);
        cur_shards.push((target, key_group));
      }
      flush(&mut units, cur_shards);
    }
    units
  }

  async fn run_dispatch_unit(
    &self,
    unit: BatchDispatchUnit<'_>,
    ctx: (HlcTs, CallBudget, u64),
  ) -> Result<MultiShardSlotLi, KvRpcErr> {
    match unit {
      BatchDispatchUnit::Shard { target, key_group } => {
        debug_cold_pin(|| self.run_batch_shard_latest(target, key_group, ctx, None)).await
      }
      BatchDispatchUnit::MultiOwner {
        owner,
        owner_shards,
        shards,
      } => debug_cold_pin(|| self.run_multi_batch_packet(owner, &owner_shards, shards, ctx)).await,
    }
  }

  async fn run_multi_batch_packet(
    &self,
    owner: NodeId,
    owner_shards: &[ShardId],
    shards: Vec<BatchLatestGroup<'_>>,
    ctx: (HlcTs, CallBudget, u64),
  ) -> Result<MultiShardSlotLi, KvRpcErr> {
    let (read_ts, budget, now_ms) = ctx;
    if budget.is_expired() {
      return Err(KvRpcErr::Timeout);
    }
    let req = KvTxnMultiBatchGetReq {
      wire_ver: KV_WIRE_VERSION,
      read_ms: read_ts.physical_ms,
      read_log: read_ts.logical,
      shard_li: shards
        .iter()
        .map(|(target, key_group)| KvTxnShardBatchGet {
          shard_id: target.shard.0,
          epoch: target.shard_epoch.map(|e| e.0),
          key_li: key_group.iter().map(|&(_, k)| k.to_vec()).collect(),
        })
        .collect(),
    };
    let resp = match self
      .client
      .txn_multi_batch_get_with_budget(owner, req, budget)
      .await
    {
      Ok(resp) => resp,
      Err(KvRpcErr::Timeout) if budget.is_expired() => return Err(KvRpcErr::Timeout),
      Err(_) => {
        self.client.invalidate_shard_routes(owner_shards);
        let res_li = join_all(shards.into_iter().map(|(target, key_group)| {
          let fresh = self
            .client
            .route_shard(target.shard, now_ms)
            .unwrap_or(target);
          self.run_batch_shard_latest(fresh, key_group, ctx, None)
        }))
        .await;
        return res_li.into_iter().try_fold(Vec::new(), |mut acc, r| {
          acc.extend(r?);
          Ok(acc)
        });
      }
    };
    if resp.shard_li.len() != shards.len() {
      return Err(batch_internal("multi_batch_get shard count mismatch"));
    }
    for ((target, _), sub) in shards.iter().zip(&resp.shard_li) {
      if sub.shard_id != target.shard.0 {
        return Err(batch_internal("multi_batch_get shard id mismatch"));
      }
      if sub.err_code != 0 && decode_err(sub.err_code, &sub.err_msg) == KvRpcErr::SnapshotTooOld {
        return Err(KvRpcErr::SnapshotTooOld);
      }
    }

    let mut out = Vec::new();
    let mut pending: Vec<(RouteTarget, BatchKeyGroup<'_>, Option<InitialBatchResp>)> = Vec::new();
    for ((target, key_group), sub) in shards.into_iter().zip(resp.shard_li) {
      if sub.err_code == 0 {
        if sub.lock_li.is_empty() {
          out.extend(apply_multi_shard_ok(&key_group, sub.item_li)?);
        } else {
          pending.push((target, key_group, Some(Ok((sub.item_li, sub.lock_li)))));
        }
        continue;
      }
      match decode_err(sub.err_code, &sub.err_msg) {
        KvRpcErr::StaleEpoch {
          shard: err_shard, ..
        }
        | KvRpcErr::NotHeld(err_shard) => {
          self.client.invalidate_shard_route(target.shard);
          if err_shard != target.shard {
            self.client.invalidate_shard_route(err_shard);
          }
          let fresh = self
            .client
            .route_shard(target.shard, now_ms)
            .unwrap_or(target);
          pending.push((fresh, key_group, None));
        }
        KvRpcErr::KeyLocked => pending.push((target, key_group, Some(Err(KvRpcErr::KeyLocked)))),
        KvRpcErr::Unavailable(_) => pending.push((target, key_group, None)),
        err => return Err(err),
      }
    }
    if !pending.is_empty() {
      let res_li = join_all(
        pending
          .into_iter()
          .map(|(t, g, init)| self.run_batch_shard_latest(t, g, ctx, init)),
      )
      .await;
      for res in res_li {
        out.extend(res?);
      }
    }
    Ok(out)
  }

  async fn batch_get_latest_multi(
    &self,
    group_map: BTreeMap<(NodeId, ShardId), BatchLatestGroup<'_>>,
    slot_uid: &[usize],
    unique_len: usize,
    ctx: (HlcTs, CallBudget, u64),
  ) -> Result<Vec<Option<Vec<u8>>>, KvRpcErr> {
    let mut iter = Self::build_dispatch_units(group_map).into_iter();
    let mut unique_val_li: Vec<Option<Option<Vec<u8>>>> = (0..unique_len).map(|_| None).collect();
    match (iter.next(), iter.next(), iter.next()) {
      (Some(u0), None, _) => {
        let r0 = debug_cold_pin(|| self.run_dispatch_unit(u0, ctx)).await?;
        apply_batch_shard_pairs(&mut unique_val_li, r0)?;
      }
      (Some(u0), Some(u1), None) => {
        let (r0, r1) = join(
          debug_cold_pin(|| self.run_dispatch_unit(u0, ctx)),
          debug_cold_pin(|| self.run_dispatch_unit(u1, ctx)),
        )
        .await;
        apply_batch_shard_pairs(&mut unique_val_li, r0?)?;
        apply_batch_shard_pairs(&mut unique_val_li, r1?)?;
      }
      (Some(u0), Some(u1), Some(u2)) => {
        for res in join_all(
          [u0, u1, u2]
            .into_iter()
            .chain(iter)
            .map(|u| debug_cold_pin(|| self.run_dispatch_unit(u, ctx))),
        )
        .await
        {
          apply_batch_shard_pairs(&mut unique_val_li, res?)?;
        }
      }
      (None, ..) => {}
    }
    fill_batch_slots(slot_uid, unique_val_li)
  }

  pub(super) async fn run_batch_group(
    &self,
    mode: &BatchShardRead,
    keys: &[&[u8]],
    budget: CallBudget,
    now_ms: u64,
  ) -> Result<Vec<Option<Vec<u8>>>, KvRpcErr> {
    if keys.len() <= MAX_BATCH_GET_KEYS {
      return self
        .run_batch_group_chunk_with_initial(mode, keys, budget, now_ms, None)
        .await;
    }
    let mut out = Vec::with_capacity(keys.len());
    for chunk in keys.chunks(MAX_BATCH_GET_KEYS) {
      let vals = self
        .run_batch_group_chunk_with_initial(mode, chunk, budget, now_ms, None)
        .await?;
      out.extend(vals);
    }
    Ok(out)
  }

  async fn run_batch_group_chunk_with_initial(
    &self,
    mode: &BatchShardRead,
    keys: &[&[u8]],
    budget: CallBudget,
    now_ms: u64,
    mut initial: Option<InitialBatchResp>,
  ) -> Result<Vec<Option<Vec<u8>>>, KvRpcErr> {
    let len = keys.len();
    if len == 0 {
      return Ok(Vec::new());
    }
    let mut results: Vec<Option<Option<Vec<u8>>>> = (0..len).map(|_| None).collect();
    let mut use_all = true;
    let mut pending: Vec<usize> = Vec::new();
    let mut backoff_li: Vec<u32> = Vec::new();
    let mut rpc_lock_backoff_cnt = 0_u32;
    for attempt in 0..INTENT_RESOLVE_MAX_RETRY {
      if !use_all && pending.is_empty() {
        break;
      }
      if budget.is_expired() {
        return Err(KvRpcErr::Timeout);
      }
      let pending_len = if use_all { len } else { pending.len() };
      let step = if let Some(first) = initial.take() {
        first
      } else {
        let req_key_li: Vec<Vec<u8>> = if use_all {
          keys.iter().map(|k| k.to_vec()).collect()
        } else {
          pending
            .iter()
            .map(|&uid| {
              keys
                .get(uid)
                .map(|k| k.to_vec())
                .ok_or_else(|| batch_internal("batch_get key index out of range"))
            })
            .collect::<Result<_, _>>()?
        };
        self
          .send_batch_request(mode, req_key_li, budget, now_ms)
          .await
      };
      let (item_li, lock_li) = match step {
        Ok(res) => res,
        Err(KvRpcErr::KeyLocked) => {
          backoff_key_locked(&mut rpc_lock_backoff_cnt, budget).await?;
          continue;
        }
        Err(err) => return Err(err),
      };
      if item_li.len().saturating_add(lock_li.len()) != pending_len {
        return Err(batch_internal("batch_get response slot count mismatch"));
      }
      let mut seen = vec![false; pending_len];
      let mut retry_li = Vec::new();
      for item in item_li {
        let uid = mark_batch_slot(use_all, &pending, &mut seen, item.idx)?;
        let Some(slot) = results.get_mut(uid) else {
          return Err(batch_internal("batch_get result slot out of range"));
        };
        *slot = Some(if item.found { Some(item.val) } else { None });
      }
      let mut need_backoff = false;
      if !lock_li.is_empty() && backoff_li.is_empty() {
        backoff_li.resize(len, 0);
      }
      for lock in lock_li {
        let uid = mark_batch_slot(use_all, &pending, &mut seen, lock.idx)?;
        let Some(&key) = keys.get(uid) else {
          return Err(batch_internal("batch_get key index out of range"));
        };
        let lock_ref = IntentLockRef {
          key,
          txn_id: lock.txn_id,
          start_ts: HlcTs::new(lock.start_ms, lock.start_log),
          primary_key: &lock.primary_key,
          expire_ms: lock.expire_ms,
        };
        match debug_cold_pin(|| self.resolve_intent_lock_with_budget(&lock_ref, budget)).await {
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
      if retry_li.is_empty() {
        use_all = false;
        pending.clear();
        break;
      }
      if matches!(mode, BatchShardRead::Latest { read_ts, .. } if *read_ts == LATEST) {
        // Latest reads have no pinned read_ts; resend the whole chunk to avoid
        // mixing pre-lock and post-lock values from different snapshots.
        results.fill(None);
        use_all = true;
        pending.clear();
      } else {
        use_all = false;
        pending = retry_li;
      }
    }
    if use_all || !pending.is_empty() {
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
