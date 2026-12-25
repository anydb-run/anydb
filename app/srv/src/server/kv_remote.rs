//! Remote KV RPC client, 2PC coordinator transaction, and bounded per-core CDC ring (`P02`).

use core::time::Duration;
use std::{
  cell::{Cell, RefCell},
  collections::{BTreeMap, BTreeSet, VecDeque},
  mem,
  ops::Bound,
  rc::Rc,
};

use anydb_kv_rpc::{
  ClusterTxnCoord, KV_WIRE_VERSION, KvLocalStore, KvRpcClient, KvRpcErr, KvTxnLockReq,
  KvTxnUnlockPessReq, LOCK_MODE_EXCLUSIVE, LOCK_MODE_SHARED, LOCK_WAIT_BLOCK, LOCK_WAIT_NO_WAIT,
  TxnCommitCtx, map_rpc_to_kv_err, merge_write_cond, scan_map_into_batch,
};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::{DeadlineMs, Epoch, NodeId, ShardId};
use hio::{PlatDriver, try_spawn_local_in};
use hio_exec::sleep;
use hio_rpc::CallBudget;
use hio_sync::Notify;
use hlc_clock::{DEFAULT_MAX_DRIFT_MS, HlcClock, HlcTs, SysWallClock};

use super::sched::BACKGROUND_GROUP;

const MAX_KEY_LEN: usize = 4096;
const DEFAULT_PESS_LEASE_TTL_MS: u64 = 30_000;
const MAX_PENDING_UNLOCK_ENTRY: usize = 4096;
const MAX_BG_UNLOCK_ATTEMPT: u32 = 128;
const BG_UNLOCK_RETRY_MS: u64 = 10;

pub(super) fn map_rpc_err_with_fences(err: KvRpcErr, fence_li: &[ShardFence]) -> KvErr {
  let actual = match &err {
    KvRpcErr::StaleEpoch { shard, .. } => fence_li
      .iter()
      .find(|f| f.shard == *shard)
      .map_or(Epoch::new(0), |f| f.epoch),
    _ => Epoch::new(0),
  };
  map_rpc_to_kv_err(err, actual)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct HeldLockMeta {
  pub(super) shard: ShardId,
  pub(super) owner: NodeId,
  pub(super) epoch: Option<Epoch>,
}

struct PendingUnlockItem {
  txn_id: u64,
  key: Vec<u8>,
  meta: HeldLockMeta,
  attempt: u32,
}

#[derive(Default)]
struct PendingUnlockQueue {
  item_li: VecDeque<PendingUnlockItem>,
  draining: bool,
}

/// Shared remote KV client and 2PC coordinator for query-only / stateless cores.
pub struct RemoteKvStore<S: KvLocalStore + 'static = super::kv_adapter::NodeLocalKv> {
  pub(super) client: Rc<KvRpcClient<PlatDriver, S>>,
  pub(super) coord: Rc<ClusterTxnCoord<PlatDriver, S, SysWallClock>>,
  pub(super) clock: Rc<HlcClock<SysWallClock>>,
  pub(super) now_ms: Rc<Cell<u64>>,
  pending_unlock_q: Rc<RefCell<PendingUnlockQueue>>,
}

impl<S: KvLocalStore + 'static> Clone for RemoteKvStore<S> {
  fn clone(&self) -> Self {
    Self {
      client: Rc::clone(&self.client),
      coord: Rc::clone(&self.coord),
      clock: Rc::clone(&self.clock),
      now_ms: Rc::clone(&self.now_ms),
      pending_unlock_q: Rc::clone(&self.pending_unlock_q),
    }
  }
}

impl<S: KvLocalStore + 'static> RemoteKvStore<S> {
  /// Constructs a remote KV store backed by `client` and its `ClusterRouter`.
  pub fn new(client: Rc<KvRpcClient<PlatDriver, S>>) -> KvResult<Self> {
    let clock = Rc::new(
      HlcClock::new(SysWallClock, DEFAULT_MAX_DRIFT_MS)
        .map_err(|err| KvErr::Internal(err.to_string().into()))?,
    );
    let init_now = hio_exec::try_now_ms().unwrap_or(0);
    let now_ms = Rc::new(Cell::new(init_now));
    let coord = Rc::new(ClusterTxnCoord::new(
      Rc::clone(&client),
      Rc::clone(&clock),
      Rc::clone(&now_ms),
    ));
    Ok(Self {
      client,
      coord,
      clock,
      now_ms,
      pending_unlock_q: Rc::new(RefCell::new(PendingUnlockQueue::default())),
    })
  }

  /// Returns the count of pending background lock releases on this core (`IF152`).
  #[must_use]
  pub fn pending_unlock_cnt(&self) -> usize {
    self.pending_unlock_q.borrow().item_li.len()
  }

  pub(super) fn refresh_now(&self) -> KvResult<u64> {
    let now = hio_exec::try_now_ms()
      .map_err(|_| KvErr::Internal(Box::from("hio runtime monotonic clock unavailable")))?;
    self.now_ms.set(now);
    Ok(now)
  }

  pub(super) fn enqueue_pending_unlock_li(
    &self,
    txn_id: u64,
    entry_li: Vec<(Vec<u8>, HeldLockMeta)>,
  ) {
    if entry_li.is_empty() {
      return;
    }
    let spawn = {
      let mut q = self.pending_unlock_q.borrow_mut();
      for (key, meta) in entry_li {
        if q.item_li.len() >= MAX_PENDING_UNLOCK_ENTRY {
          q.item_li.pop_front();
        }
        q.item_li.push_back(PendingUnlockItem {
          txn_id,
          key,
          meta,
          attempt: 0,
        });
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
    let store = self.clone();
    if try_spawn_local_in(BACKGROUND_GROUP, async move {
      drain_pending_unlock_q(store).await;
    })
    .is_err()
    {
      self.pending_unlock_q.borrow_mut().draining = false;
    }
  }
}

/// Active transaction on [`RemoteKvStore`].
pub struct RemoteKvTxn<S: KvLocalStore + 'static = super::kv_adapter::NodeLocalKv> {
  pub(super) store: RemoteKvStore<S>,
  pub(super) commit_wake: Option<Rc<Notify>>,
  pub(super) txn_id: u64,
  pub(super) start_ts: HlcTs,
  pub(super) txn_source: u8,
  pub(super) write_map: BTreeMap<Vec<u8>, WriteItem>,
  pub(super) held_lock_map: BTreeMap<Vec<u8>, HeldLockMeta>,
  pub(super) lock_ts_map: BTreeMap<Vec<u8>, HlcTs>,
}

impl<S: KvLocalStore + 'static> Drop for RemoteKvTxn<S> {
  fn drop(&mut self) {
    if self.held_lock_map.is_empty() {
      return;
    }
    let rem: Vec<(Vec<u8>, HeldLockMeta)> =
      mem::take(&mut self.held_lock_map).into_iter().collect();
    self.lock_ts_map.clear();
    self.store.enqueue_pending_unlock_li(self.txn_id, rem);
  }
}

impl<S: KvLocalStore + 'static> RemoteKvTxn<S> {
  fn validate_key(key: &[u8]) -> KvResult<()> {
    if key.is_empty() {
      return Err(KvErr::InvalidRange);
    }
    if key.len() > MAX_KEY_LEN {
      return Err(KvErr::KeyTooLarge);
    }
    Ok(())
  }

  fn stage(&mut self, key: Vec<u8>, op: WriteOp, cond: WriteCond) -> KvResult<()> {
    Self::validate_key(&key)?;
    let merged_cond = match self.write_map.get(&key) {
      Some(prev) => merge_write_cond(prev.cond, cond)?,
      None => cond,
    };
    self.write_map.insert(
      key.clone(),
      WriteItem {
        key,
        op,
        cond: merged_cond,
      },
    );
    Ok(())
  }

  async fn release_or_enqueue_all(&mut self) -> Option<KvErr> {
    if self.held_lock_map.is_empty() {
      self.lock_ts_map.clear();
      return None;
    }
    let target_li: Vec<(Vec<u8>, HeldLockMeta)> = self
      .held_lock_map
      .iter()
      .map(|(k, m)| (k.clone(), *m))
      .collect();
    let (confirmed, first_err) = release_held_lock_li(&self.store, self.txn_id, &target_li).await;
    for k in &confirmed {
      self.held_lock_map.remove(k);
    }
    if !self.held_lock_map.is_empty() {
      let rem: Vec<(Vec<u8>, HeldLockMeta)> =
        mem::take(&mut self.held_lock_map).into_iter().collect();
      self.store.enqueue_pending_unlock_li(self.txn_id, rem);
    }
    self.lock_ts_map.clear();
    first_err
  }
}

impl<S: KvLocalStore + 'static> KvTxn for RemoteKvTxn<S> {
  fn start_ts(&self) -> HlcTs {
    self.start_ts
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    check_remote_deadline(&self.store, deadline)?;
    if let Some(item) = self.write_map.get(key) {
      return Ok(match &item.op {
        WriteOp::Put(val) => Some(val.clone()),
        WriteOp::Delete => None,
      });
    }
    self
      .store
      .coord
      .get_versioned_at(key, self.start_ts, deadline)
      .await
      .map(|opt| opt.map(|v| v.val))
      .map_err(|err| map_rpc_to_kv_err(err, Epoch::new(0)))
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    check_remote_deadline(&self.store, deadline)?;
    if key_li.is_empty() {
      return Ok(Vec::new());
    }
    let mut out = Vec::with_capacity(key_li.len());
    for key in key_li {
      out.push(self.get(key, deadline).await?);
    }
    Ok(out)
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    check_remote_deadline(&self.store, deadline)?;
    if !range.end.is_empty() && range.start > range.end {
      return Err(KvErr::InvalidRange);
    }
    if range.limit == 0 || (!range.end.is_empty() && range.start == range.end) {
      return Ok(Vec::new());
    }
    let (merged, _) =
      scan_merged_map(&self.store, &self.write_map, range, self.start_ts, deadline).await?;
    let mut out = Vec::new();
    if range.reverse {
      for (key, val_opt) in merged.into_iter().rev() {
        if let Some(val) = val_opt {
          out.push(KvPair { key, val });
          if out.len() >= range.limit {
            break;
          }
        }
      }
    } else {
      for (key, val_opt) in merged {
        if let Some(val) = val_opt {
          out.push(KvPair { key, val });
          if out.len() >= range.limit {
            break;
          }
        }
      }
    }
    Ok(out)
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    out.clear();
    check_remote_deadline(&self.store, deadline)?;
    if !range.end.is_empty() && range.start > range.end {
      return Err(KvErr::InvalidRange);
    }
    if range.limit == 0 || (!range.end.is_empty() && range.start == range.end) {
      return Ok(ScanStatus::Exhausted);
    }
    let (merged, server_has_more) =
      scan_merged_map(&self.store, &self.write_map, range, self.start_ts, deadline).await?;
    scan_map_into_batch(merged, range.reverse, range.limit, server_has_more, out)
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.stage(key, WriteOp::Put(val), WriteCond::None)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.stage(key, WriteOp::Put(val), cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.stage(key, WriteOp::Delete, WriteCond::None)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.stage(key, WriteOp::Delete, cond)
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.txn_source = (txn_source & 0xFF) as u8;
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    for key in key_li {
      Self::validate_key(key)?;
    }
    check_remote_deadline(&self.store, deadline)?;
    if key_li.is_empty() {
      return Ok(());
    }
    let now_ms = self.store.now_ms.get();
    let budget = self
      .store
      .client
      .call_budget(deadline)
      .map_err(|e| map_rpc_to_kv_err(e, Epoch::new(0)))?;

    let mut sorted_key_li: Vec<Vec<u8>> = key_li.iter().map(|k| (*k).to_vec()).collect();
    sorted_key_li.sort();
    sorted_key_li.dedup();
    let primary_key = self.write_map.keys().next().map_or_else(
      || sorted_key_li[0].clone(),
      |k| k.min(&sorted_key_li[0]).clone(),
    );

    let mode_wire = match mode {
      LockMode::Exclusive => LOCK_MODE_EXCLUSIVE,
      LockMode::Shared => LOCK_MODE_SHARED,
    };
    let wait_wire = match wait {
      LockWaitPolicy::Block => LOCK_WAIT_BLOCK,
      LockWaitPolicy::NoWait => LOCK_WAIT_NO_WAIT,
    };

    // Group contiguous keys by shard in canonical sorted order to prevent cross-shard deadlocks.
    type ShardKeyBatch = (Vec<u8>, Vec<Vec<u8>>);
    let mut batch_li: Vec<ShardKeyBatch> = Vec::new();
    let mut cur_shard: Option<ShardId> = None;
    for key in &sorted_key_li {
      let target = self
        .store
        .client
        .route_key(key, now_ms)
        .map_err(|err| KvErr::Internal(err.to_string().into()))?;
      if cur_shard == Some(target.shard)
        && let Some(last) = batch_li.last_mut()
      {
        last.1.push(key.clone());
      } else {
        cur_shard = Some(target.shard);
        batch_li.push((key.clone(), vec![key.clone()]));
      }
    }

    let mut newly_locked_li: Vec<(Vec<u8>, HeldLockMeta)> = Vec::new();
    for (route_key, batch_key_li) in batch_li {
      let pre_target = self
        .store
        .client
        .route_key(&route_key, now_ms)
        .map_err(|err| KvErr::Internal(err.to_string().into()))?;
      let req = KvTxnLockReq {
        wire_ver: KV_WIRE_VERSION,
        shard_id: 0,
        epoch: None,
        txn_id: self.txn_id,
        key_li: batch_key_li.clone(),
        primary_key: primary_key.clone(),
        mode: mode_wire,
        wait: wait_wire,
        lease_ttl_ms: DEFAULT_PESS_LEASE_TTL_MS,
      };
      match self
        .store
        .client
        .txn_lock_with_budget(&route_key, req, now_ms, budget)
        .await
      {
        Ok(resp) => {
          let post_target = self
            .store
            .client
            .route_key(&route_key, now_ms)
            .unwrap_or(pre_target);
          let meta = HeldLockMeta {
            shard: post_target.shard,
            owner: post_target.owner,
            epoch: post_target.shard_epoch,
          };
          let lock_ts = HlcTs::new(resp.lock_ms, resp.lock_log);
          for k in batch_key_li {
            if !self.held_lock_map.contains_key(&k) {
              newly_locked_li.push((k.clone(), meta));
            }
            self.held_lock_map.insert(k.clone(), meta);
            self.lock_ts_map.insert(k, lock_ts);
          }
        }
        Err(err) => {
          if !newly_locked_li.is_empty() {
            let (confirmed, _) =
              release_held_lock_li(&self.store, self.txn_id, &newly_locked_li).await;
            for k in &confirmed {
              self.held_lock_map.remove(k);
              self.lock_ts_map.remove(k);
            }
          }
          return Err(map_rpc_to_kv_err(err, Epoch::new(0)));
        }
      }
    }
    Ok(())
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    if key_li.is_empty() {
      return Ok(());
    }
    let mut target_li = Vec::with_capacity(key_li.len());
    for key in key_li {
      if let Some(&meta) = self.held_lock_map.get(*key) {
        target_li.push(((*key).to_vec(), meta));
      }
    }
    if target_li.is_empty() {
      return Ok(());
    }
    let (confirmed, first_err) = release_held_lock_li(&self.store, self.txn_id, &target_li).await;
    for k in &confirmed {
      self.held_lock_map.remove(k);
      self.lock_ts_map.remove(k);
    }
    match first_err {
      Some(err) => Err(err),
      None => Ok(()),
    }
  }

  async fn commit(
    mut self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    check_remote_deadline(&self.store, deadline)?;
    let item_li: Vec<WriteItem> = mem::take(&mut self.write_map).into_values().collect();
    if let Err(err) = check_remote_fences(&self.store, fence_li, &item_li) {
      let _ = self.release_or_enqueue_all().await;
      return Err(err);
    }

    let lock_ts_map = mem::take(&mut self.lock_ts_map);
    let non_empty = !item_li.is_empty();
    let res = self
      .store
      .coord
      .commit_items(TxnCommitCtx {
        txn_id: self.txn_id,
        start_ts: self.start_ts,
        lock_ts_map,
        fence_li: fence_li.to_vec(),
        item_li,
        txn_source: self.txn_source,
        deadline,
      })
      .await
      .map_err(|err| map_rpc_err_with_fences(err, fence_li));

    let _ = self.release_or_enqueue_all().await;
    let res = res?;
    if non_empty && let Some(wake) = &self.commit_wake {
      wake.notify_one();
    }
    Ok(res)
  }

  async fn rollback(mut self) -> KvResult<()> {
    self.write_map.clear();
    if let Some(err) = self.release_or_enqueue_all().await {
      return Err(err);
    }
    Ok(())
  }
}

async fn drain_pending_unlock_q<S: KvLocalStore + 'static>(store: RemoteKvStore<S>) {
  loop {
    let batch_li: Vec<PendingUnlockItem> = {
      let mut q = store.pending_unlock_q.borrow_mut();
      if q.item_li.is_empty() {
        q.draining = false;
        return;
      }
      let first_txn = q.item_li[0].txn_id;
      let mut out = Vec::new();
      let mut rest = VecDeque::new();
      while let Some(item) = q.item_li.pop_front() {
        if item.txn_id == first_txn && out.len() < 64 {
          out.push(item);
        } else {
          rest.push_back(item);
        }
      }
      q.item_li = rest;
      out
    };
    let txn_id = batch_li[0].txn_id;
    let target_li: Vec<(Vec<u8>, HeldLockMeta)> =
      batch_li.iter().map(|i| (i.key.clone(), i.meta)).collect();
    let (confirmed, _) = release_held_lock_li(&store, txn_id, &target_li).await;
    let mut requeue = false;
    {
      let mut q = store.pending_unlock_q.borrow_mut();
      for item in batch_li {
        if !confirmed.contains(&item.key) && item.attempt + 1 < MAX_BG_UNLOCK_ATTEMPT {
          if q.item_li.len() >= MAX_PENDING_UNLOCK_ENTRY {
            q.item_li.pop_front();
          }
          q.item_li.push_back(PendingUnlockItem {
            attempt: item.attempt + 1,
            ..item
          });
          requeue = true;
        }
      }
      if q.item_li.is_empty() {
        q.draining = false;
        return;
      }
    }
    if requeue {
      if hio_exec::try_now_ms().is_err() {
        store.pending_unlock_q.borrow_mut().draining = false;
        return;
      }
      sleep(Duration::from_millis(BG_UNLOCK_RETRY_MS)).await;
    }
  }
}

type UnlockShardBatch = (Vec<u8>, Option<Epoch>, Vec<Vec<u8>>);

async fn release_held_lock_li<S: KvLocalStore + 'static>(
  store: &RemoteKvStore<S>,
  txn_id: u64,
  target_li: &[(Vec<u8>, HeldLockMeta)],
) -> (BTreeSet<Vec<u8>>, Option<KvErr>) {
  let mut confirmed = BTreeSet::new();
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
  let budget = CallBudget::from_timeout(store.client.timeout());
  let mut first_err: Option<KvErr> = None;
  for (shard, (route_key, lock_epoch, key_li)) in by_shard {
    let route_target = match store.client.route_key(&route_key, now_ms) {
      Ok(t) => t,
      Err(err) => {
        if first_err.is_none() {
          first_err = Some(KvErr::Internal(err.to_string().into()));
        }
        continue;
      }
    };
    let req = KvTxnUnlockPessReq {
      wire_ver: KV_WIRE_VERSION,
      shard_id: shard.0,
      epoch: route_target.shard_epoch.map(|e| e.0),
      txn_id,
      key_li: key_li.clone(),
    };
    match store
      .client
      .txn_unlock_pess_with_budget(&route_key, req, now_ms, budget)
      .await
    {
      Ok(()) => {
        for k in key_li {
          confirmed.insert(k);
        }
      }
      Err(err) => {
        let server_superseded = matches!(
          err,
          KvRpcErr::StaleEpoch { expected, .. } if lock_epoch.is_some_and(|le| expected > le)
        );
        let topo_superseded = store
          .client
          .route_key(&route_key, now_ms)
          .ok()
          .and_then(|t| t.shard_epoch)
          .is_some_and(|cur| lock_epoch.is_some_and(|le| cur > le));
        if server_superseded || topo_superseded {
          for k in key_li {
            confirmed.insert(k);
          }
        } else if first_err.is_none() {
          first_err = Some(map_rpc_to_kv_err(
            err,
            lock_epoch.unwrap_or_else(|| Epoch::new(0)),
          ));
        }
      }
    }
  }
  (confirmed, first_err)
}

async fn scan_merged_map<S: KvLocalStore + 'static>(
  store: &RemoteKvStore<S>,
  write_map: &BTreeMap<Vec<u8>, WriteItem>,
  range: &KeyRange,
  read_ts: HlcTs,
  deadline: Option<DeadlineMs>,
) -> KvResult<(BTreeMap<Vec<u8>, Option<Vec<u8>>>, bool)> {
  let write_bounds = if range.end.is_empty() {
    write_map.range::<[u8], _>((Bound::Included(range.start.as_slice()), Bound::Unbounded))
  } else {
    write_map.range::<[u8], _>((
      Bound::Included(range.start.as_slice()),
      Bound::Excluded(range.end.as_slice()),
    ))
  };
  let staged_in_range: Vec<(&Vec<u8>, &WriteItem)> = write_bounds.collect();
  let mut fetch_range = range.clone();
  if !staged_in_range.is_empty() {
    fetch_range.limit = range.limit.saturating_add(staged_in_range.len());
  }

  let (pairs, server_has_more) = store
    .coord
    .scan_page(&fetch_range, read_ts, deadline)
    .await
    .map_err(|err| map_rpc_to_kv_err(err, Epoch::new(0)))?;

  let mut merged: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
  for pair in pairs {
    merged.insert(pair.key, Some(pair.val));
  }
  for (k, item) in staged_in_range {
    let val = match &item.op {
      WriteOp::Put(val) => Some(val.clone()),
      WriteOp::Delete => None,
    };
    merged.insert(k.clone(), val);
  }
  Ok((merged, server_has_more))
}

/// Rejects already-expired deadlines cleanly on the remote path.
pub(super) fn check_remote_deadline<S: KvLocalStore + 'static>(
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
pub(super) fn check_remote_fences<S: KvLocalStore + 'static>(
  remote: &RemoteKvStore<S>,
  fence_li: &[ShardFence],
  item_li: &[WriteItem],
) -> KvResult<()> {
  let now_ms = remote.refresh_now()?;
  if fence_li.is_empty() {
    let expected = item_li
      .first()
      .and_then(|item| remote.client.route_key(&item.key, now_ms).ok())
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
      verify_target_fence(fence, target.owner, target.shard_epoch)?;
    }
    return Ok(());
  }
  for item in item_li {
    let target = remote
      .client
      .route_key(&item.key, now_ms)
      .map_err(|e| KvErr::Internal(e.to_string().into()))?;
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
pub(super) fn remote_shard_fence<S: KvLocalStore + 'static>(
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
  let Some(epoch) = target.shard_epoch else {
    return Err(KvErr::StaleEpoch {
      expected: Epoch::new(0),
      actual: Epoch::new(0),
    });
  };
  Ok(ShardFence::new(target.shard, target.owner, epoch))
}
