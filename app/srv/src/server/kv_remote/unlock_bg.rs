//! Bounded background pessimistic lock release queue and shard unlock dispatch (`IF152`).

use core::time::Duration;
use std::{
  cell::RefCell,
  collections::{BTreeMap, VecDeque},
  rc::Rc,
};

use anydb_kv_rpc::{
  KV_WIRE_VERSION, KvLocalStore, KvRpcErr, KvTxnUnlockPessReq, map_rpc_to_kv_err,
};
use anydb_spi_kv::KvErr;
use anydb_spi_type::{Epoch, NodeId, ShardId};
use hio_ctrl::{BackoffState, ExpBackoff};
use hio_exec::{join_all, sleep, try_spawn_local_in};
use hio_rpc::CallBudget;
use ihash::{HashMap, HashSet, HashSetExt};

use super::RemoteKvStore;
use crate::server::sched::BACKGROUND_GROUP;

pub(super) const DEFAULT_PESS_LEASE_TTL_MS: u64 = 30_000;
const MAX_PENDING_UNLOCK_ENTRY: usize = 4096;
const MAX_BG_UNLOCK_BATCH: usize = 64;
const MAX_BG_UNLOCK_ATTEMPT: u32 = 128;
const BG_UNLOCK_BACKOFF_BASE_US: u64 = 2_000;
const BG_UNLOCK_BACKOFF_CAP_US: u64 = 200_000;
const BG_UNLOCK_BACKOFF_MAX_SHIFT: u32 = 7;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct HeldLockMeta {
  pub(super) shard: ShardId,
  pub(super) owner: NodeId,
  pub(super) epoch: Option<Epoch>,
}

pub(super) struct PendingUnlockItem {
  pub(super) key: Vec<u8>,
  pub(super) meta: HeldLockMeta,
  pub(super) attempt: u32,
  pub(super) enqueued_ms: u64,
}

struct TxnUnlockBucket {
  items: VecDeque<PendingUnlockItem>,
}

#[derive(Default)]
pub(super) struct PendingUnlockQueue {
  buckets: HashMap<u64, TxnUnlockBucket>,
  order: VecDeque<u64>,
  total_items: usize,
  in_flight: usize,
  dropped_overflow_cnt: u64,
  draining: bool,
}

impl PendingUnlockQueue {
  pub(super) fn len(&self) -> usize {
    self.total_items.saturating_add(self.in_flight)
  }

  pub(super) fn dropped_overflow_cnt(&self) -> u64 {
    self.dropped_overflow_cnt
  }

  fn push_item(&mut self, txn_id: u64, item: PendingUnlockItem, now_ms: u64) {
    if self.len() >= MAX_PENDING_UNLOCK_ENTRY && self.total_items > 0 {
      self.evict_one(now_ms);
    }
    if let Some(bucket) = self.buckets.get_mut(&txn_id) {
      bucket.items.push_back(item);
    } else {
      let mut items = VecDeque::new();
      items.push_back(item);
      self.buckets.insert(txn_id, TxnUnlockBucket { items });
      self.order.push_back(txn_id);
    }
    self.total_items += 1;
  }

  fn evict_one(&mut self, now_ms: u64) {
    // Prefer evicting an entry whose server-side pessimistic lease already expired.
    for &tid in &self.order {
      if let Some(bucket) = self.buckets.get_mut(&tid)
        && let Some(pos) = bucket
          .items
          .iter()
          .position(|it| now_ms.saturating_sub(it.enqueued_ms) >= DEFAULT_PESS_LEASE_TTL_MS)
      {
        let _ = bucket.items.remove(pos);
        self.total_items -= 1;
        if bucket.items.is_empty() {
          self.buckets.remove(&tid);
          self.order.retain(|&id| id != tid);
        }
        return;
      }
    }

    while let Some(oldest_tid) = self.order.front().copied() {
      let empty = if let Some(bucket) = self.buckets.get_mut(&oldest_tid) {
        if bucket.items.pop_front().is_some() {
          self.total_items -= 1;
          self.dropped_overflow_cnt = self.dropped_overflow_cnt.saturating_add(1);
          log::warn!(
            "remote kv background unlock queue full (cap={MAX_PENDING_UNLOCK_ENTRY}); dropped oldest lock entry for txn_id={oldest_tid} total_dropped={}",
            self.dropped_overflow_cnt
          );
          let now_empty = bucket.items.is_empty();
          if !now_empty {
            return;
          }
          true
        } else {
          true
        }
      } else {
        true
      };
      if empty {
        let _ = self.order.pop_front();
        self.buckets.remove(&oldest_tid);
        if self.len() < MAX_PENDING_UNLOCK_ENTRY {
          return;
        }
      }
    }
  }

  fn pop_next_txn_batch(&mut self) -> Option<(u64, Vec<PendingUnlockItem>)> {
    while let Some(txn_id) = self.order.pop_front() {
      let Some(mut bucket) = self.buckets.remove(&txn_id) else {
        continue;
      };
      let take_cnt = bucket.items.len().min(MAX_BG_UNLOCK_BATCH);
      let mut out = Vec::with_capacity(take_cnt);
      for _ in 0..take_cnt {
        if let Some(item) = bucket.items.pop_front() {
          out.push(item);
        }
      }
      self.total_items = self.total_items.saturating_sub(out.len());
      if !bucket.items.is_empty() {
        self.order.push_back(txn_id);
        self.buckets.insert(txn_id, bucket);
      }
      if !out.is_empty() {
        self.in_flight = self.in_flight.saturating_add(out.len());
        return Some((txn_id, out));
      }
    }
    None
  }
}

pub(super) fn enqueue_pending_unlock_li<S: KvLocalStore + 'static>(
  store: &RemoteKvStore<S>,
  pending_unlock_q: &Rc<RefCell<PendingUnlockQueue>>,
  txn_id: u64,
  entry_li: Vec<(Vec<u8>, HeldLockMeta)>,
) {
  if entry_li.is_empty() {
    return;
  }
  let now_ms = hio_exec::try_now_ms().unwrap_or_else(|_| store.now_ms.get());
  let spawn = {
    let mut q = pending_unlock_q.borrow_mut();
    for (key, meta) in entry_li {
      q.push_item(
        txn_id,
        PendingUnlockItem {
          key,
          meta,
          attempt: 0,
          enqueued_ms: now_ms,
        },
        now_ms,
      );
    }
    if q.draining {
      false
    } else {
      q.draining = true;
      true
    }
  };
  if !spawn {
    return;
  }
  let store_bg = store.clone();
  let queue_bg = Rc::clone(pending_unlock_q);
  if try_spawn_local_in(BACKGROUND_GROUP, async move {
    drain_pending_unlock_q(store_bg, queue_bg).await;
  })
  .is_err()
  {
    pending_unlock_q.borrow_mut().draining = false;
  }
}

async fn drain_pending_unlock_q<S: KvLocalStore + 'static>(
  store: RemoteKvStore<S>,
  pending_unlock_q: Rc<RefCell<PendingUnlockQueue>>,
) {
  let mut backoff = BackoffState::new(ExpBackoff::new(
    BG_UNLOCK_BACKOFF_BASE_US,
    BG_UNLOCK_BACKOFF_CAP_US,
    BG_UNLOCK_BACKOFF_MAX_SHIFT,
  ));
  loop {
    let Some((txn_id, batch_li)) = ({
      let mut q = pending_unlock_q.borrow_mut();
      match q.pop_next_txn_batch() {
        Some(batch) => Some(batch),
        None => {
          q.draining = false;
          None
        }
      }
    }) else {
      return;
    };

    let target_li: Vec<(Vec<u8>, HeldLockMeta)> =
      batch_li.iter().map(|i| (i.key.clone(), i.meta)).collect();
    let (confirmed, first_err) = release_held_lock_li(&store, txn_id, &target_li).await;
    if let Some(err) = first_err {
      log::warn!("remote kv background unlock failed for txn_id={txn_id}: {err}");
    }
    let progressed = !confirmed.is_empty();
    let mut requeue = false;
    let now_ms = hio_exec::try_now_ms().unwrap_or_else(|_| store.now_ms.get());
    let batch_len = batch_li.len();
    {
      let mut q = pending_unlock_q.borrow_mut();
      q.in_flight = q.in_flight.saturating_sub(batch_len);
      for item in batch_li {
        if !confirmed.contains(&item.key) && item.attempt + 1 < MAX_BG_UNLOCK_ATTEMPT {
          q.push_item(
            txn_id,
            PendingUnlockItem {
              attempt: item.attempt + 1,
              ..item
            },
            now_ms,
          );
          requeue = true;
        }
      }
      if q.total_items == 0 {
        q.draining = false;
        return;
      }
    }
    if progressed {
      backoff.reset();
    }
    if requeue {
      if hio_exec::try_now_ms().is_err() {
        pending_unlock_q.borrow_mut().draining = false;
        return;
      }
      let delay = backoff.next_delay().max(Duration::from_millis(1));
      sleep(delay).await;
    }
  }
}

type UnlockShardBatch = (Vec<u8>, Option<Epoch>, Vec<Vec<u8>>);

#[derive(Clone, Copy)]
struct UnlockCtx {
  txn_id: u64,
  now_ms: u64,
  budget: CallBudget,
}

async fn release_shard_lock_batch<S: KvLocalStore + 'static>(
  store: &RemoteKvStore<S>,
  ctx: UnlockCtx,
  shard: ShardId,
  (route_key, lock_epoch, key_li): UnlockShardBatch,
) -> (Option<Vec<Vec<u8>>>, Option<KvErr>) {
  let route_target = match store.client.route_key(&route_key, ctx.now_ms) {
    Ok(t) => t,
    Err(err) => return (None, Some(KvErr::Internal(err.to_string().into()))),
  };
  let req = KvTxnUnlockPessReq {
    wire_ver: KV_WIRE_VERSION,
    shard_id: shard.0,
    epoch: route_target.shard_epoch.map(|e| e.0),
    txn_id: ctx.txn_id,
    key_li: key_li.clone(),
  };
  match store
    .client
    .txn_unlock_pess_with_budget(&route_key, req, ctx.now_ms, ctx.budget)
    .await
  {
    Ok(()) => (Some(key_li), None),
    Err(err) => {
      let server_superseded = matches!(
        err,
        KvRpcErr::StaleEpoch { expected, .. } if lock_epoch.is_some_and(|le| expected > le)
      );
      let check_now_ms = hio_exec::try_now_ms().unwrap_or(ctx.now_ms);
      let topo_superseded = match store.client.route_key(&route_key, check_now_ms) {
        Ok(t) => t
          .shard_epoch
          .is_some_and(|cur| lock_epoch.is_some_and(|le| cur > le)),
        Err(route_err) => {
          log::debug!("remote kv unlock route check failed for {shard}: {route_err}");
          false
        }
      };
      if server_superseded || topo_superseded {
        (Some(key_li), None)
      } else {
        (
          None,
          Some(map_rpc_to_kv_err(
            err,
            lock_epoch.unwrap_or_else(|| Epoch::new(0)),
          )),
        )
      }
    }
  }
}

pub(super) async fn release_held_lock_li<S: KvLocalStore + 'static>(
  store: &RemoteKvStore<S>,
  txn_id: u64,
  target_li: &[(Vec<u8>, HeldLockMeta)],
) -> (HashSet<Vec<u8>>, Option<KvErr>) {
  let mut confirmed = HashSet::new();
  if target_li.is_empty() {
    return (confirmed, None);
  }
  let now_ms = hio_exec::try_now_ms().unwrap_or_else(|_| store.now_ms.get());
  let mut by_shard: BTreeMap<ShardId, UnlockShardBatch> = BTreeMap::new();
  for (key, meta) in target_li {
    let entry = by_shard
      .entry(meta.shard)
      .or_insert_with(|| (key.clone(), meta.epoch, Vec::new()));
    if let Some(ep) = meta.epoch {
      entry.1 = Some(entry.1.map_or(ep, |prev| prev.max(ep)));
    }
    entry.2.push(key.clone());
  }
  let ctx = UnlockCtx {
    txn_id,
    now_ms,
    budget: CallBudget::from_timeout(store.client.timeout()),
  };
  if by_shard.len() == 1 {
    if let Some((shard, batch)) = by_shard.into_iter().next() {
      let (done_li, err) = release_shard_lock_batch(store, ctx, shard, batch).await;
      if let Some(keys) = done_li {
        confirmed.extend(keys);
      }
      return (confirmed, err);
    }
    return (confirmed, None);
  }
  // Dispatch shard unlocks concurrently so one stalled shard cannot head-of-line block healthy shards.
  let res_li = join_all(
    by_shard
      .into_iter()
      .map(|(shard, batch)| release_shard_lock_batch(store, ctx, shard, batch)),
  )
  .await;
  let mut first_err: Option<KvErr> = None;
  for (done_li, err) in res_li {
    if let Some(keys) = done_li {
      confirmed.extend(keys);
    }
    if first_err.is_none() {
      first_err = err;
    }
  }
  (confirmed, first_err)
}
