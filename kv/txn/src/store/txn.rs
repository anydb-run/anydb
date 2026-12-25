//! `KvTxn` implementation supporting pessimistic locking, single-shard fast path, and 2PC.

use core::iter::{empty, once};
use std::{collections::BTreeMap, mem};

use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, WriteCond, WriteOp,
};
use anydb_spi_obj::ObjStore;
use anydb_spi_type::{DeadlineMs, ShardId};
use hio_trait::FsExtDriver;
use hlc_clock::{HlcTs, WallClock};

use super::{
  LsmKvStore, NamespaceUsageDelta, check_deadline, cold_stack, intent::join_concurrent,
  lock_mgr::LockReq,
};
use crate::{
  participant::{
    IntentReadAction, PrepareItem, PrepareReq, SingleCommitSpec, TxnStatus, check_intent_for_read,
    participant_prepare_with_gate,
  },
  participant_resolve::{
    participant_abort_with_gate, participant_commit_with_gate, participant_status,
  },
};

type ShardBatchMap = BTreeMap<usize, Vec<(Vec<u8>, BufferedWrite)>>;

#[derive(Debug, Clone)]
pub(super) struct BufferedWrite {
  pub(super) op: WriteOp,
  pub(super) cond: WriteCond,
}

/// Active `!Send` MVCC transaction supporting single-shard fast path and 2PC.
pub struct LsmKvTxn<O, C: WallClock, D: FsExtDriver> {
  store: LsmKvStore<O, C, D>,
  txn_id: u64,
  start_ts: HlcTs,
  txn_source: u8,
  buf: BTreeMap<Vec<u8>, BufferedWrite>,
  lock_ts_map: BTreeMap<Vec<u8>, HlcTs>,
}

impl<O, C: WallClock, D: FsExtDriver> Drop for LsmKvTxn<O, C, D> {
  fn drop(&mut self) {
    self
      .store
      .shared
      .lock_mgr
      .release_txn_shard(ShardId(0), self.txn_id);
    self.lock_ts_map.clear();
  }
}

impl<O, C: WallClock, D: FsExtDriver> LsmKvTxn<O, C, D> {
  pub(super) fn new(store: LsmKvStore<O, C, D>, txn_id: u64, start_ts: HlcTs) -> Self {
    Self {
      store,
      txn_id,
      start_ts,
      txn_source: 0,
      buf: BTreeMap::new(),
      lock_ts_map: BTreeMap::new(),
    }
  }
}

/// Merges two write preconditions for the same key within one transaction.
pub fn merge_write_cond(prev: WriteCond, next: WriteCond) -> KvResult<WriteCond> {
  match (prev, next) {
    (WriteCond::None, cond) | (cond, WriteCond::None) => Ok(cond),
    (a, b) if a == b => Ok(a),
    _ => Err(KvErr::Conflict),
  }
}

impl<O: ObjStore, C: WallClock, D: FsExtDriver> LsmKvTxn<O, C, D> {
  fn stage(&mut self, key: Vec<u8>, op: WriteOp, cond: WriteCond) -> KvResult<()> {
    self.store.validate_key(&key)?;
    let merged_cond = match self.buf.get(&key) {
      Some(prev) => merge_write_cond(prev.cond, cond)?,
      None => cond,
    };
    self.buf.insert(
      key,
      BufferedWrite {
        op,
        cond: merged_cond,
      },
    );
    Ok(())
  }

  async fn commit_inner(
    mut self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    check_deadline(deadline)?;
    self.store.verify_fence_li(empty::<usize>(), fence_li)?;
    let buf = mem::take(&mut self.buf);
    if buf.is_empty() {
      self
        .store
        .shared
        .lock_mgr
        .release_txn_shard(ShardId(0), self.txn_id);
      self.lock_ts_map.clear();
      return Ok(CommitRes {
        commit_ts: self.start_ts,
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
      self
        .store
        .shared
        .lock_mgr
        .release_txn_shard(ShardId(0), self.txn_id);
      self.lock_ts_map.clear();
      return Err(err);
    }

    // Partition buffered mutations by target virtual shard.
    let mut shard_batch_map = ShardBatchMap::new();
    for (k, w) in buf {
      let shard_idx = self.store.shard_for(&k)?;
      shard_batch_map.entry(shard_idx).or_default().push((k, w));
    }
    self
      .store
      .verify_fence_li(shard_batch_map.keys().copied(), fence_li)?;

    // Fast path for single-shard local transactions: serialized via `PrepareReq::single_commit` key gate.
    if shard_batch_map.len() == 1 {
      let Some((shard_idx, items)) = shard_batch_map.into_iter().next() else {
        return Err(KvErr::Internal(Box::from("empty single-shard batch")));
      };
      let shard = &self.store.shared.shard_li[shard_idx];
      let mut prep_items = Vec::with_capacity(items.len());
      for (k, w) in items {
        if let IntentReadAction::Resolve(intent) =
          check_intent_for_read(shard, &k, HlcTs::new(u64::MAX, u32::MAX)).await?
        {
          self.store.resolve_intent(shard_idx, &k, &intent).await?;
        }
        let conflict_ts = self.lock_ts_map.get(&k).copied().unwrap_or(self.start_ts);
        prep_items.push(PrepareItem {
          key: k,
          op: w.op,
          cond: w.cond,
          txn_source: self.txn_source,
          conflict_ts,
        });
      }
      let commit_ts = self
        .store
        .shared
        .clock
        .now()
        .map_err(|err| KvErr::Internal(err.to_string().into()))?;
      let meter_opt = self.store.commit_meter();
      let mut commit_delta = NamespaceUsageDelta::default();
      let res = PrepareReq::single_commit_with_observer(
        shard,
        &self.store.shared.clock,
        Some(&self.store.shared.key_gates),
        SingleCommitSpec {
          start_ts: self.start_ts,
          commit_ts,
          item_li: prep_items,
        },
        |_| self.store.verify_fence_li(once(shard_idx), fence_li),
        |key, op, prev| {
          if meter_opt.is_some() {
            commit_delta.record_op(key, op, prev);
          }
        },
      )
      .await?;
      if let Some(meter) = meter_opt {
        meter.record_commit(self.txn_id, commit_delta);
      }
      self
        .store
        .shared
        .lock_mgr
        .release_txn_shard(ShardId(0), self.txn_id);
      self.lock_ts_map.clear();
      return Ok(res);
    }

    // Multi-shard durable 2PC path: concurrent prepare -> primary commit -> secondary commits.
    let cur = self.store.shared.cross_shard_coord_cnt.get();
    self
      .store
      .shared
      .cross_shard_coord_cnt
      .set(cur.saturating_add(1));

    let primary_shard = self.store.shard_for(&primary_key)?;
    let txn_source = self.txn_source;

    let mut shard_id_li = Vec::with_capacity(shard_batch_map.len());
    let mut prep_fut_li = Vec::with_capacity(shard_batch_map.len());

    for (shard_idx, items) in shard_batch_map {
      shard_id_li.push(shard_idx);
      let mut req_items = Vec::with_capacity(items.len());
      for (k, w) in items {
        let conflict_ts = self.lock_ts_map.get(&k).copied().unwrap_or(self.start_ts);
        req_items.push(PrepareItem {
          key: k,
          op: w.op,
          cond: w.cond,
          txn_source,
          conflict_ts,
        });
      }
      let req = PrepareReq {
        txn_id: self.txn_id,
        start_ts: self.start_ts,
        primary_key: primary_key.clone(),
        is_primary: shard_idx == primary_shard,
        lock_ttl_ms: self.store.shared.lock_ttl_ms,
        item_li: req_items,
      };
      let store = &self.store;
      let track_meter = store.commit_meter().is_some();
      prep_fut_li.push(async move {
        // Resolve any lingering expired/decided intent on keys concurrently before preparing.
        let key_refs: Vec<&[u8]> = req.item_li.iter().map(|item| item.key.as_slice()).collect();
        let latest_li = store.latest_version_batch(&key_refs).await?;
        let mut shard_delta = NamespaceUsageDelta::default();
        if track_meter {
          for (item, latest) in req.item_li.iter().zip(latest_li) {
            let prev = latest.as_ref().and_then(|(_, v)| v.as_deref());
            shard_delta.record_op(&item.key, &item.op, prev);
          }
        }
        let res = participant_prepare_with_gate(
          &store.shared.shard_li[shard_idx],
          &store.shared.clock,
          req,
          &store.shared.key_gates,
        )
        .await;
        res.map(|_| (shard_idx, shard_delta))
      });
    }

    let prep_res_li = join_concurrent(prep_fut_li).await;
    let mut prepared_li = Vec::with_capacity(prep_res_li.len());
    let mut total_delta = NamespaceUsageDelta::default();
    let mut prep_err: Option<KvErr> = None;
    for res in prep_res_li {
      match res {
        Ok((shard_idx, shard_delta)) => {
          prepared_li.push(shard_idx);
          total_delta.add_assign(shard_delta);
        }
        Err(err) => {
          if prep_err.is_none() {
            prep_err = Some(err);
          }
        }
      }
    }

    if let Some(err) = prep_err {
      self
        .abort_primary_then_secondaries(primary_shard, &prepared_li, &primary_key)
        .await;
      return Err(err);
    }

    if let Err(err) = self.store.verify_fence_li(once(primary_shard), fence_li) {
      self
        .abort_primary_then_secondaries(primary_shard, &prepared_li, &primary_key)
        .await;
      return Err(err);
    }

    // Phase 2: Primary shard commit is the single atomic commit point.
    let commit_ts = self
      .store
      .shared
      .clock
      .now()
      .map_err(|err| KvErr::Internal(err.to_string().into()))?;
    let mut final_commit_ts = commit_ts;
    if let Err(err) = participant_commit_with_gate(
      &self.store.shared.shard_li[primary_shard],
      &self.store.shared.clock,
      self.txn_id,
      self.start_ts,
      commit_ts,
      &self.store.shared.key_gates,
    )
    .await
    {
      if matches!(
        err,
        KvErr::Internal(_) | KvErr::LockTimeout | KvErr::Conflict
      ) {
        match participant_status(
          &self.store.shared.shard_li[primary_shard],
          self.txn_id,
          self.start_ts,
        )
        .await
        {
          Ok(TxnStatus::Committed { commit_ts: actual }) => {
            final_commit_ts = actual;
          }
          Ok(TxnStatus::Aborted) => {
            self
              .abort_secondaries(primary_shard, &prepared_li, &primary_key)
              .await;
            return Err(err);
          }
          Ok(TxnStatus::Pending { .. } | TxnStatus::Unknown) => {
            match participant_abort_with_gate(
              &self.store.shared.shard_li[primary_shard],
              self.txn_id,
              self.start_ts,
              &primary_key,
              &self.store.shared.key_gates,
            )
            .await
            {
              Ok(()) => {
                self
                  .abort_secondaries(primary_shard, &prepared_li, &primary_key)
                  .await;
                return Err(err);
              }
              Err(KvErr::Conflict) => {
                if let Ok(TxnStatus::Committed { commit_ts: actual }) = participant_status(
                  &self.store.shared.shard_li[primary_shard],
                  self.txn_id,
                  self.start_ts,
                )
                .await
                {
                  final_commit_ts = actual;
                } else {
                  self
                    .store
                    .shared
                    .lock_mgr
                    .release_txn_shard(ShardId(0), self.txn_id);
                  self.lock_ts_map.clear();
                  return Err(err);
                }
              }
              Err(_) => {
                // Primary outcome remains uncertain; avoid tearing secondaries.
                self
                  .store
                  .shared
                  .lock_mgr
                  .release_txn_shard(ShardId(0), self.txn_id);
                self.lock_ts_map.clear();
                return Err(err);
              }
            }
          }
          Err(_) => {
            // Primary outcome remains uncertain; avoid tearing secondaries.
            self
              .store
              .shared
              .lock_mgr
              .release_txn_shard(ShardId(0), self.txn_id);
            self.lock_ts_map.clear();
            return Err(err);
          }
        }
      } else {
        self
          .abort_primary_then_secondaries(primary_shard, &prepared_li, &primary_key)
          .await;
        return Err(err);
      }
    }

    if let Some(meter) = self.store.commit_meter() {
      meter.record_commit(self.txn_id, total_delta);
    }

    // Phase 3: Commit all secondary shards concurrently.
    let mut sec_fut_li = Vec::with_capacity(shard_id_li.len().saturating_sub(1));
    for shard_idx in shard_id_li {
      if shard_idx == primary_shard {
        continue;
      }
      let store = &self.store;
      let txn_id = self.txn_id;
      let start_ts = self.start_ts;
      sec_fut_li.push(async move {
        participant_commit_with_gate(
          &store.shared.shard_li[shard_idx],
          &store.shared.clock,
          txn_id,
          start_ts,
          final_commit_ts,
          &store.shared.key_gates,
        )
        .await
      });
    }
    let _sec_res_li = join_concurrent(sec_fut_li).await;

    self
      .store
      .shared
      .lock_mgr
      .release_txn_shard(ShardId(0), self.txn_id);
    self.lock_ts_map.clear();

    Ok(CommitRes {
      commit_ts: final_commit_ts,
    })
  }

  async fn abort_primary_then_secondaries(
    &mut self,
    primary_shard: usize,
    prepared_li: &[usize],
    primary_key: &[u8],
  ) {
    match participant_abort_with_gate(
      &self.store.shared.shard_li[primary_shard],
      self.txn_id,
      self.start_ts,
      primary_key,
      &self.store.shared.key_gates,
    )
    .await
    {
      Ok(()) => {
        self
          .abort_secondaries(primary_shard, prepared_li, primary_key)
          .await;
      }
      Err(KvErr::Conflict) => {
        self
          .store
          .shared
          .lock_mgr
          .release_txn_shard(ShardId(0), self.txn_id);
        self.lock_ts_map.clear();
      }
      Err(_) if !prepared_li.contains(&primary_shard) => {
        // Phase 1 never entered Phase 2 and primary prepare did not succeed; clean secondaries.
        self
          .abort_secondaries(primary_shard, prepared_li, primary_key)
          .await;
      }
      Err(_) => {
        self
          .store
          .shared
          .lock_mgr
          .release_txn_shard(ShardId(0), self.txn_id);
        self.lock_ts_map.clear();
      }
    }
  }

  async fn abort_secondaries(
    &mut self,
    primary_shard: usize,
    prepared_li: &[usize],
    primary_key: &[u8],
  ) {
    let abort_fut_li: Vec<_> = prepared_li
      .iter()
      .copied()
      .filter(|&shard_idx| shard_idx != primary_shard)
      .map(|shard_idx| {
        participant_abort_with_gate(
          &self.store.shared.shard_li[shard_idx],
          self.txn_id,
          self.start_ts,
          primary_key,
          &self.store.shared.key_gates,
        )
      })
      .collect();
    if !abort_fut_li.is_empty() {
      let _ = join_concurrent(abort_fut_li).await;
    }
    self
      .store
      .shared
      .lock_mgr
      .release_txn_shard(ShardId(0), self.txn_id);
    self.lock_ts_map.clear();
  }
}

impl<O: ObjStore, C: WallClock, D: FsExtDriver> KvTxn for LsmKvTxn<O, C, D> {
  fn start_ts(&self) -> HlcTs {
    self.start_ts
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.txn_source = (txn_source & 0xFF) as u8;
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    check_deadline(deadline)?;
    if let Some(staged) = self.buf.get(key) {
      return Ok(match &staged.op {
        WriteOp::Put(val) => Some(val.clone()),
        WriteOp::Delete => None,
      });
    }
    cold_stack(self.store.get_at(key, self.start_ts)).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    check_deadline(deadline)?;
    let mut out = vec![None; key_li.len()];
    let mut miss_li: Vec<(usize, &[u8])> = Vec::new();
    for (idx, key) in key_li.iter().enumerate() {
      if let Some(staged) = self.buf.get(*key) {
        out[idx] = match &staged.op {
          WriteOp::Put(val) => Some(val.clone()),
          WriteOp::Delete => None,
        };
      } else {
        miss_li.push((idx, *key));
      }
    }
    for chunk in miss_li.chunks(super::BATCH_CONCURRENCY) {
      let fut_li: Vec<_> = chunk
        .iter()
        .map(|(_, key)| self.store.get_at(key, self.start_ts))
        .collect();
      for ((idx, _), res) in chunk.iter().zip(join_concurrent(fut_li).await) {
        out[*idx] = res?;
      }
    }
    Ok(out)
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    check_deadline(deadline)?;
    cold_stack(
      self
        .store
        .scan_pairs_with_overlay(range, self.start_ts, Some(&self.buf)),
    )
    .await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    out.clear();
    check_deadline(deadline)?;
    cold_stack(
      self
        .store
        .scan_batch_with_overlay(range, self.start_ts, Some(&self.buf), out),
    )
    .await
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

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    for key in key_li {
      self.store.validate_key(key)?;
    }
    if key_li.is_empty() {
      return Ok(());
    }
    let Some(primary) = key_li
      .iter()
      .min()
      .map(|k| (*k).to_vec())
      .or_else(|| self.buf.keys().next().cloned())
    else {
      return Ok(());
    };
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
      .await?;
    if mode == LockMode::Exclusive {
      let lock_ts = self.store.shared.clock.last();
      for key in key_li {
        self.lock_ts_map.insert((*key).to_vec(), lock_ts);
      }
    }
    Ok(())
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self
      .store
      .shared
      .lock_mgr
      .unlock_keys(ShardId(0), self.txn_id, key_li);
    for key in key_li {
      self.lock_ts_map.remove(*key);
    }
    Ok(())
  }

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    cold_stack(self.commit_inner(fence_li, deadline)).await
  }

  async fn rollback(mut self) -> KvResult<()> {
    self
      .store
      .shared
      .lock_mgr
      .release_txn_shard(ShardId(0), self.txn_id);
    self.lock_ts_map.clear();
    Ok(())
  }
}
