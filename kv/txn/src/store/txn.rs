//! `KvTxn` implementation supporting pessimistic locking, single-shard fast path, and 2PC.

use std::{collections::BTreeMap, mem, time::Instant};

use anydb_kv_format::WalOp;
use anydb_spi_kv::{
  CommitMode, CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvTxn, LockMode,
  LockWaitPolicy, WriteCond, WriteOp,
};
use anydb_spi_obj::ObjStore;
use hlc_clock::{HlcTs, SysWallClock, WallClock};

use super::{LsmKvStore, check_deadline, emit_into_batch, emit_pair_li, lock_mgr::LockReq, map_lsm_err};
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
}

impl<O, C: WallClock> Drop for LsmKvTxn<O, C> {
  fn drop(&mut self) {
    self.store.shared.lock_mgr.release_txn_all(self.txn_id);
  }
}

impl<O, C: WallClock> LsmKvTxn<O, C> {
  pub(super) fn new(store: LsmKvStore<O, C>, txn_id: u64, start_ts: HlcTs) -> Self {
    Self {
      store,
      txn_id,
      start_ts,
      buf: BTreeMap::new(),
    }
  }
}

impl<O: ObjStore, C: WallClock> LsmKvTxn<O, C> {
  async fn merged_scan_map(
    &self,
    range: &KeyRange,
    deadline: Option<Instant>,
  ) -> KvResult<BTreeMap<Vec<u8>, Option<Vec<u8>>>> {
    check_deadline(deadline)?;
    if !range.end.is_empty() && range.start > range.end {
      return Err(KvErr::InvalidRange);
    }
    if range.limit == 0 {
      return Ok(BTreeMap::new());
    }
    // Fetch unbounded slice when merging local write buffer so limit stays accurate.
    let mut base_range = range.clone();
    base_range.limit = usize::MAX;
    let mut merged = self
      .store
      .scan_latest_map(&base_range, self.start_ts)
      .await?;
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
    Ok(merged)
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
    let merged = self.merged_scan_map(range, deadline).await?;
    Ok(emit_pair_li(merged, range.reverse, range.limit))
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<Instant>,
  ) -> KvResult<bool> {
    let merged = self.merged_scan_map(range, deadline).await?;
    Ok(emit_into_batch(merged, range.reverse, range.limit, out))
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
    let primary = key_li
      .iter()
      .min()
      .map(|k| (*k).to_vec())
      .or_else(|| self.buf.keys().next().cloned())
      .unwrap_or_default();
    let req = LockReq {
      txn_id: self.txn_id,
      mode,
      primary,
      wait,
      deadline,
    };
    self
      .store
      .shared
      .lock_mgr
      .lock_batch_sorted(&req, key_li)
      .await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.store.shared.lock_mgr.unlock_keys(self.txn_id, key_li);
    Ok(())
  }

  async fn commit(mut self, deadline: Option<Instant>) -> KvResult<CommitRes> {
    check_deadline(deadline)?;
    let buf = mem::take(&mut self.buf);
    if buf.is_empty() {
      self.store.shared.lock_mgr.release_txn_all(self.txn_id);
      return Ok(CommitRes {
        commit_ts: self.start_ts,
        mode: CommitMode::SingleShard,
      });
    }

    // Reserve exclusive write locks synchronously in sorted key order BEFORE any async read.
    let sorted_keys: Vec<Vec<u8>> = buf.keys().cloned().collect();
    let primary_key = sorted_keys[0].clone();
    if let Err(err) = self.store.shared.lock_mgr.try_reserve_exclusive_sorted(
      self.txn_id,
      &sorted_keys,
      &primary_key,
    ) {
      self.store.shared.lock_mgr.release_txn_all(self.txn_id);
      return Err(err);
    }

    // Phase 1: validate versions and conditions while holding exclusive write locks.
    // Drop on `self` guarantees lock release on error or future cancellation.
    for (k, w) in &buf {
      let latest = self.store.latest_version(k).await?;
      if let Some((latest_ts, _)) = &latest
        && *latest_ts > self.start_ts
      {
        return Err(KvErr::Conflict);
      }
      let latest_val = latest.as_ref().and_then(|(_, v)| v.as_deref());
      self.store.check_cond(w.cond, latest_val)?;
    }

    // Partition validated mutations by target virtual shard.
    let mut shard_batch_map = ShardBatchMap::new();
    for (k, w) in buf {
      let shard_idx = self.store.shard_for(&k)?;
      shard_batch_map.entry(shard_idx).or_default().push((k, w));
    }
    let is_single = shard_batch_map.len() == 1;

    // Phase 2: commit with newly minted monotonic HLC timestamp.
    let commit_ts = self
      .store
      .shared
      .clock
      .now()
      .map_err(|err| KvErr::Internal(err.to_string().into()))?;
    for (shard_idx, items) in shard_batch_map {
      let op_li: Vec<WalOp> = items
        .into_iter()
        .map(|(k, w)| WalOp::put(encode_mvcc_key(&k, commit_ts), encode_mvcc_val(&w.op)))
        .collect();
      self.store.shared.shard_li[shard_idx]
        .write_batch(op_li, None)
        .await
        .map_err(map_lsm_err)?;
    }
    self.store.shared.lock_mgr.release_txn_all(self.txn_id);

    Ok(CommitRes {
      commit_ts,
      mode: if is_single {
        CommitMode::SingleShard
      } else {
        CommitMode::CrossShard2pc
      },
    })
  }

  async fn rollback(self) -> KvResult<()> {
    self.store.shared.lock_mgr.release_txn_all(self.txn_id);
    Ok(())
  }
}
