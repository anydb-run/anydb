//! `KvTxn` implementation supporting pessimistic locking, single-shard fast path, and 2PC.

use std::{
  cell::RefCell,
  collections::BTreeMap,
  future::poll_fn,
  mem,
  task::{Poll, Waker},
  time::Instant,
};

use anydb_kv_format::WalOp;
use anydb_kv_spi::{
  CommitMode, CommitRes, KeyRange, KvErr, KvPair, KvResult, KvTxn, LockMode, LockWaitPolicy,
  WriteCond, WriteOp,
};
use anydb_obj_api::ObjStore;
use hlc_clock::{HlcTs, SysWallClock, WallClock};
use ihash::{HashSet, HashSetExt};

use super::{LockTable, LsmKvStore, TxnLock, check_deadline, map_lsm_err};
use crate::mvcc::{encode_mvcc_key, encode_mvcc_val};

type ShardBatchMap = BTreeMap<usize, Vec<(Vec<u8>, BufferedWrite)>>;

#[derive(Debug, Clone)]
struct BufferedWrite {
  op: WriteOp,
  cond: WriteCond,
}

/// Active `!Send` MVCC transaction supporting single-shard fast path and 2PC.
pub struct LsmKvTxn<O, C: WallClock = SysWallClock> {
  store: LsmKvStore<O, C>,
  txn_id: u64,
  start_ts: HlcTs,
  buf: BTreeMap<Vec<u8>, BufferedWrite>,
  held_lock_set: HashSet<Vec<u8>>,
}

impl<O, C: WallClock> Drop for LsmKvTxn<O, C> {
  fn drop(&mut self) {
    if !self.held_lock_set.is_empty() {
      release_txn_lock_set(
        &self.store.shared.lock_map,
        &self.store.shared.lock_waiter_li,
        self.txn_id,
        &self.held_lock_set,
      );
      self.held_lock_set.clear();
    }
  }
}

impl<O, C: WallClock> LsmKvTxn<O, C> {
  pub(super) fn new(store: LsmKvStore<O, C>, txn_id: u64, start_ts: HlcTs) -> Self {
    Self {
      store,
      txn_id,
      start_ts,
      buf: BTreeMap::new(),
      held_lock_set: HashSet::new(),
    }
  }

  fn try_lock_batch(&mut self, key_li: &[&[u8]], mode: LockMode) -> KvResult<()> {
    for key in key_li {
      if key.is_empty() {
        return Err(KvErr::InvalidRange);
      }
    }
    let primary = key_li
      .first()
      .map(|k| k.to_vec())
      .or_else(|| self.buf.keys().next().cloned())
      .unwrap_or_default();
    let mut guard = self.store.shared.lock_map.borrow_mut();
    for key in key_li {
      if let Some(holder_li) = guard.get(*key) {
        let conflict = holder_li.iter().any(|l| {
          l.txn_id != self.txn_id && !(mode == LockMode::Shared && l.mode == LockMode::Shared)
        });
        if conflict {
          return Err(KvErr::KeyLocked);
        }
      }
    }
    for key in key_li {
      let holder_li = guard.entry((*key).to_vec()).or_default();
      if let Some(existing) = holder_li.iter_mut().find(|l| l.txn_id == self.txn_id) {
        if mode == LockMode::Exclusive {
          existing.mode = LockMode::Exclusive;
        }
      } else {
        holder_li.push(TxnLock {
          txn_id: self.txn_id,
          mode,
          primary: primary.clone(),
        });
        self.held_lock_set.insert((*key).to_vec());
      }
    }
    Ok(())
  }

  fn release_all_held(&mut self) {
    if !self.held_lock_set.is_empty() {
      release_txn_lock_set(
        &self.store.shared.lock_map,
        &self.store.shared.lock_waiter_li,
        self.txn_id,
        &self.held_lock_set,
      );
      self.held_lock_set.clear();
    }
  }
}

impl<O: ObjStore, C: WallClock> KvTxn for LsmKvTxn<O, C> {
  fn start_ts(&self) -> HlcTs {
    self.start_ts
  }

  async fn get(&self, key: &[u8], deadline: Option<Instant>) -> KvResult<Option<Vec<u8>>> {
    check_deadline(deadline)?;
    if let Some(staged) = self.buf.get(key) {
      return Ok(match &staged.op {
        WriteOp::Put(val) => Some(val.clone()),
        WriteOp::Delete => None,
      });
    }
    self.store.get_at(key, self.start_ts).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<Instant>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    check_deadline(deadline)?;
    let mut out = Vec::with_capacity(key_li.len());
    for key in key_li {
      out.push(self.get(key, deadline).await?);
    }
    Ok(out)
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<Instant>) -> KvResult<Vec<KvPair>> {
    check_deadline(deadline)?;
    if !range.end.is_empty() && range.start > range.end {
      return Err(KvErr::InvalidRange);
    }
    if range.limit == 0 {
      return Ok(Vec::new());
    }
    // Fetch unbounded slice when merging local write buffer so limit stays accurate.
    let mut base_range = range.clone();
    base_range.limit = usize::MAX;
    let base_rows = self.store.scan_at(&base_range, self.start_ts).await?;
    let mut merged: BTreeMap<Vec<u8>, Option<Vec<u8>>> = BTreeMap::new();
    for pair in base_rows {
      merged.insert(pair.key, Some(pair.val));
    }
    for (k, w) in &self.buf {
      if k.as_slice() < range.start.as_slice() {
        continue;
      }
      if !range.end.is_empty() && k.as_slice() >= range.end.as_slice() {
        continue;
      }
      match &w.op {
        WriteOp::Put(val) => {
          merged.insert(k.clone(), Some(val.clone()));
        }
        WriteOp::Delete => {
          merged.insert(k.clone(), None);
        }
      }
    }
    let mut out = Vec::new();
    if range.reverse {
      for (k, v) in merged.into_iter().rev() {
        if let Some(val) = v {
          out.push(KvPair { key: k, val });
          if out.len() >= range.limit {
            break;
          }
        }
      }
    } else {
      for (k, v) in merged {
        if let Some(val) = v {
          out.push(KvPair { key: k, val });
          if out.len() >= range.limit {
            break;
          }
        }
      }
    }
    Ok(out)
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.put_cond(key, val, WriteCond::None)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    if key.is_empty() {
      return Err(KvErr::InvalidRange);
    }
    self.buf.insert(
      key,
      BufferedWrite {
        op: WriteOp::Put(val),
        cond,
      },
    );
    Ok(())
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.delete_cond(key, WriteCond::None)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    if key.is_empty() {
      return Err(KvErr::InvalidRange);
    }
    self.buf.insert(
      key,
      BufferedWrite {
        op: WriteOp::Delete,
        cond,
      },
    );
    Ok(())
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<Instant>,
  ) -> KvResult<()> {
    check_deadline(deadline)?;
    match self.try_lock_batch(key_li, mode) {
      Ok(()) => return Ok(()),
      Err(KvErr::KeyLocked) if wait == LockWaitPolicy::NoWait => return Err(KvErr::KeyLocked),
      Err(KvErr::KeyLocked) => {}
      Err(err) => return Err(err),
    }
    poll_fn(|cx| {
      if check_deadline(deadline).is_err() {
        return Poll::Ready(Err(KvErr::LockTimeout));
      }
      match self.try_lock_batch(key_li, mode) {
        Ok(()) => Poll::Ready(Ok(())),
        Err(KvErr::KeyLocked) => {
          self
            .store
            .shared
            .lock_waiter_li
            .borrow_mut()
            .push(cx.waker().clone());
          Poll::Pending
        }
        Err(err) => Poll::Ready(Err(err)),
      }
    })
    .await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    {
      let mut guard = self.store.shared.lock_map.borrow_mut();
      for key in key_li {
        if let Some(holder_li) = guard.get_mut(*key) {
          holder_li.retain(|l| l.txn_id != self.txn_id);
          if holder_li.is_empty() {
            guard.remove(*key);
          }
        }
        self.held_lock_set.remove(*key);
      }
    }
    wake_lock_waiters(&self.store.shared.lock_waiter_li);
    Ok(())
  }

  async fn commit(mut self, deadline: Option<Instant>) -> KvResult<CommitRes> {
    check_deadline(deadline)?;
    let buf = mem::take(&mut self.buf);
    if buf.is_empty() {
      self.release_all_held();
      return Ok(CommitRes {
        commit_ts: self.start_ts,
        mode: CommitMode::SingleShard,
      });
    }

    // Partition mutations by target virtual shard.
    let mut shard_batch_map = ShardBatchMap::new();
    for (k, w) in buf {
      let shard_idx = self.store.shard_for(&k)?;
      shard_batch_map.entry(shard_idx).or_default().push((k, w));
    }
    let is_single = shard_batch_map.len() == 1;
    let primary_key = shard_batch_map
      .values()
      .next()
      .and_then(|li| li.first())
      .map(|(k, _)| k.clone())
      .unwrap_or_default();

    // Phase 1: prewrite validation + lock acquisition across all participating shards.
    for items in shard_batch_map.values() {
      for (k, w) in items {
        let locked_by_other = self
          .store
          .shared
          .lock_map
          .borrow()
          .get(k)
          .is_some_and(|li| li.iter().any(|l| l.txn_id != self.txn_id));
        if locked_by_other {
          self.release_all_held();
          return Err(KvErr::KeyLocked);
        }
        let latest = match self.store.latest_version(k).await {
          Ok(v) => v,
          Err(err) => {
            self.release_all_held();
            return Err(err);
          }
        };
        if let Some((latest_ts, _)) = &latest
          && *latest_ts > self.start_ts
        {
          self.release_all_held();
          return Err(KvErr::Conflict);
        }
        let latest_val = latest.as_ref().and_then(|(_, v)| v.as_deref());
        if let Err(err) = self.store.check_cond(w.cond, latest_val) {
          self.release_all_held();
          return Err(err);
        }
        if !is_single {
          let mut guard = self.store.shared.lock_map.borrow_mut();
          let holder_li = guard.entry(k.clone()).or_default();
          if let Some(existing) = holder_li.iter_mut().find(|l| l.txn_id == self.txn_id) {
            existing.mode = LockMode::Exclusive;
            existing.primary = primary_key.clone();
          } else {
            holder_li.push(TxnLock {
              txn_id: self.txn_id,
              mode: LockMode::Exclusive,
              primary: primary_key.clone(),
            });
            self.held_lock_set.insert(k.clone());
          }
        }
      }
    }

    // Phase 2: commit with newly minted monotonic HLC timestamp.
    let commit_ts = match self.store.shared.clock.now() {
      Ok(ts) => ts,
      Err(err) => {
        self.release_all_held();
        return Err(KvErr::Internal(err.to_string().into()));
      }
    };
    for (shard_idx, items) in shard_batch_map {
      let op_li: Vec<WalOp> = items
        .into_iter()
        .map(|(k, w)| WalOp::put(encode_mvcc_key(&k, commit_ts), encode_mvcc_val(&w.op)))
        .collect();
      if let Err(err) = self.store.shared.shard_li[shard_idx]
        .write_batch(op_li, None)
        .await
      {
        self.release_all_held();
        return Err(map_lsm_err(err));
      }
    }
    self.release_all_held();

    Ok(CommitRes {
      commit_ts,
      mode: if is_single {
        CommitMode::SingleShard
      } else {
        CommitMode::CrossShard2pc
      },
    })
  }

  async fn rollback(mut self) -> KvResult<()> {
    self.release_all_held();
    Ok(())
  }
}

fn release_txn_lock_set(
  lock_map: &RefCell<LockTable>,
  waiter_li: &RefCell<Vec<Waker>>,
  txn_id: u64,
  key_set: &HashSet<Vec<u8>>,
) {
  {
    let mut guard = lock_map.borrow_mut();
    for k in key_set {
      if let Some(holder_li) = guard.get_mut(k.as_slice()) {
        holder_li.retain(|l| l.txn_id != txn_id);
        if holder_li.is_empty() {
          guard.remove(k.as_slice());
        }
      }
    }
  }
  wake_lock_waiters(waiter_li);
}

fn wake_lock_waiters(waiter_li: &RefCell<Vec<Waker>>) {
  let list = mem::take(&mut *waiter_li.borrow_mut());
  for waker in list {
    waker.wake();
  }
}
