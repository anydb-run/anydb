//! `KvTxn` implementation for [`RemoteKvTxn`].

use std::{cell::Cell, collections::BTreeMap, mem, rc::Rc};

use anydb_kv_rpc::{
  KV_WIRE_VERSION, KvLocalStore, KvTxnLockReq, LOCK_MODE_EXCLUSIVE, LOCK_MODE_SHARED,
  LOCK_WAIT_BLOCK, LOCK_WAIT_NO_WAIT, TxnCommitCtx, map_rpc_to_kv_err, merge_write_cond,
};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvBatchPushErr, KvErr, KvPair, KvResult, KvTxn, LockMode,
  LockWaitPolicy, ScanStatus, ScanStop, ShardFence, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_type::{DeadlineMs, Epoch, ShardId};
use hio_sync::Notify;
use hlc_clock::HlcTs;
use ihash::{HashMap, HashMapExt};

use super::{
  MAX_KEY_LEN, MAX_SHARD_CONCURRENCY, RemoteKvStore, check_remote_deadline, check_remote_fences,
  map_rpc_err_with_fences, run_bounded,
  scan::{fetch_scan_with_writes, for_each_merged_entry},
  unlock_bg::{
    DEFAULT_PESS_LEASE_TTL_MS, HeldLockMeta, enqueue_pending_unlock_li, release_held_lock_li,
  },
};

type IndexedKey = (usize, Vec<u8>);
type ShardKeyGroupMap = BTreeMap<ShardId, Vec<IndexedKey>>;
type LockShardBatch = (Vec<u8>, HeldLockMeta, Vec<Vec<u8>>);

/// Active transaction on [`RemoteKvStore`].
pub struct RemoteKvTxn<S: KvLocalStore + 'static = super::super::kv_adapter::NodeLocalKv> {
  store: RemoteKvStore<S>,
  commit_wake: Option<Rc<Notify>>,
  txn_id: u64,
  start_ts: HlcTs,
  txn_source: u8,
  write_map: BTreeMap<Vec<u8>, WriteItem>,
  held_lock_map: BTreeMap<Vec<u8>, HeldLockMeta>,
  lock_ts_map: BTreeMap<Vec<u8>, HlcTs>,
}

impl<S: KvLocalStore + 'static> Drop for RemoteKvTxn<S> {
  fn drop(&mut self) {
    if self.held_lock_map.is_empty() {
      return;
    }
    let rem: Vec<(Vec<u8>, HeldLockMeta)> =
      mem::take(&mut self.held_lock_map).into_iter().collect();
    self.lock_ts_map.clear();
    enqueue_pending_unlock_li(&self.store, &self.store.pending_unlock_q, self.txn_id, rem);
  }
}

impl<S: KvLocalStore + 'static> RemoteKvTxn<S> {
  pub(super) fn new(
    store: RemoteKvStore<S>,
    commit_wake: Option<Rc<Notify>>,
    txn_id: u64,
    start_ts: HlcTs,
  ) -> Self {
    Self {
      store,
      commit_wake,
      txn_id,
      start_ts,
      txn_source: 0,
      write_map: BTreeMap::new(),
      held_lock_map: BTreeMap::new(),
      lock_ts_map: BTreeMap::new(),
    }
  }

  /// Returns the number of pessimistic locks currently retained locally (`IF152`).
  #[must_use]
  pub fn held_lock_cnt(&self) -> usize {
    self.held_lock_map.len()
  }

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
      enqueue_pending_unlock_li(&self.store, &self.store.pending_unlock_q, self.txn_id, rem);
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
    if key_li.len() == 1 {
      return Ok(vec![self.get(key_li[0], deadline).await?]);
    }

    let now_ms = self.store.now_ms.get();
    enum SlotSrc {
      Local(Option<Vec<u8>>),
      Remote(usize),
    }

    let mut slot_src = Vec::with_capacity(key_li.len());
    let mut unique_map: HashMap<&[u8], usize> = HashMap::new();
    let mut by_shard: ShardKeyGroupMap = BTreeMap::new();
    let mut unique_cnt = 0_usize;

    for &key in key_li {
      if let Some(item) = self.write_map.get(key) {
        let local_val = match &item.op {
          WriteOp::Put(val) => Some(val.clone()),
          WriteOp::Delete => None,
        };
        slot_src.push(SlotSrc::Local(local_val));
        continue;
      }
      if let Some(&uid) = unique_map.get(key) {
        slot_src.push(SlotSrc::Remote(uid));
        continue;
      }
      let uid = unique_cnt;
      unique_cnt += 1;
      unique_map.insert(key, uid);
      slot_src.push(SlotSrc::Remote(uid));
      let shard = self
        .store
        .client
        .route_key(key, now_ms)
        .map_or(ShardId(0), |t| t.shard);
      by_shard.entry(shard).or_default().push((uid, key.to_vec()));
    }

    let mut remote_vals: Vec<Option<Vec<u8>>> = vec![None; unique_cnt];
    if unique_cnt > 0 {
      let mut tasks = Vec::with_capacity(unique_cnt);
      for (_shard, group) in by_shard {
        tasks.extend(group);
      }
      let coord = Rc::clone(&self.store.coord);
      let start_ts = self.start_ts;
      let aborted = Rc::new(Cell::new(false));
      let res_li = run_bounded(tasks, MAX_SHARD_CONCURRENCY, move |(uid, key)| {
        let coord = Rc::clone(&coord);
        let aborted = Rc::clone(&aborted);
        async move {
          if aborted.get() {
            return Err(KvErr::LockTimeout);
          }
          match coord.get_versioned_at(&key, start_ts, deadline).await {
            Ok(opt) => Ok((uid, opt.map(|v| v.val))),
            Err(err) => {
              aborted.set(true);
              Err(map_rpc_to_kv_err(err, Epoch::new(0)))
            }
          }
        }
      })
      .await;
      for res in res_li {
        let (uid, val) = res?;
        remote_vals[uid] = val;
      }
    }

    let mut out = Vec::with_capacity(key_li.len());
    for src in slot_src {
      match src {
        SlotSrc::Local(val) => out.push(val),
        SlotSrc::Remote(uid) => out.push(remote_vals[uid].clone()),
      }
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
    let (pairs, staged, _) =
      fetch_scan_with_writes(&self.store, &self.write_map, range, self.start_ts, deadline).await?;
    let mut out = Vec::with_capacity(range.limit.min(pairs.len().saturating_add(staged.len())));
    for_each_merged_entry(&pairs, &staged, range.reverse, |k, v| {
      if out.len() >= range.limit {
        return false;
      }
      out.push(KvPair {
        key: k.to_vec(),
        val: v.to_vec(),
      });
      true
    });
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
    let (pairs, staged, server_has_more) =
      fetch_scan_with_writes(&self.store, &self.write_map, range, self.start_ts, deadline).await?;
    let mut pushed = 0_usize;
    let mut early_status: Option<KvResult<ScanStatus>> = None;
    for_each_merged_entry(&pairs, &staged, range.reverse, |k, v| {
      if pushed >= range.limit {
        early_status = Some(Ok(ScanStatus::More(ScanStop::Limit)));
        return false;
      }
      match out.try_push_pair(k, v) {
        Ok(()) => {
          pushed += 1;
          true
        }
        Err(KvBatchPushErr::BatchFull) => {
          early_status = Some(Ok(ScanStatus::More(ScanStop::BatchFull)));
          false
        }
        Err(KvBatchPushErr::RowTooLarge) => {
          early_status = Some(if pushed == 0 {
            Err(KvErr::RowTooLarge)
          } else {
            Ok(ScanStatus::More(ScanStop::BatchFull))
          });
          false
        }
      }
    });
    if let Some(status) = early_status {
      return status;
    }
    if server_has_more && pushed >= range.limit {
      Ok(ScanStatus::More(ScanStop::Limit))
    } else {
      Ok(ScanStatus::Exhausted)
    }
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

    // Single routing pass groups sorted keys by shard and records each shard's route metadata.
    let mut batch_li: Vec<LockShardBatch> = Vec::new();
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
        last.2.push(key.clone());
      } else {
        cur_shard = Some(target.shard);
        let meta = HeldLockMeta {
          shard: target.shard,
          owner: target.owner,
          epoch: target.shard_epoch,
        };
        batch_li.push((key.clone(), meta, vec![key.clone()]));
      }
    }

    let mut newly_locked_li: Vec<(Vec<u8>, HeldLockMeta)> = Vec::new();
    for (route_key, meta, batch_key_li) in batch_li {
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
          // Only exclusive locks anchor a post-lock write-conflict baseline; shared locks must
          // preserve the transaction's snapshot `start_ts` (RL3_01).
          let lock_ts =
            (mode == LockMode::Exclusive).then(|| HlcTs::new(resp.lock_ms, resp.lock_log));
          for k in batch_key_li {
            if !self.held_lock_map.contains_key(&k) {
              newly_locked_li.push((k.clone(), meta));
            }
            if let Some(ts) = lock_ts {
              self.held_lock_map.insert(k.clone(), meta);
              self.lock_ts_map.insert(k, ts);
            } else {
              self.held_lock_map.insert(k, meta);
            }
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
