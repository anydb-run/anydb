//! `KvTxn` implementation supporting pessimistic locking, single-shard fast path, and 2PC.

use core::iter::{empty, once};
use std::{collections::BTreeMap, mem};

use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ShardFence, WriteCond, WriteOp,
};
use anydb_spi_obj::{ObjStore, ObjStreamStore};
use anydb_spi_type::{DeadlineMs, ShardId};
use hio_exec::{cold_stack, join_all};
use hio_trait::FsExtDriver;
use hlc_clock::{HlcTs, WallClock};

use super::{LsmKvStore, NamespaceUsageDelta, ReadPin, check_deadline, lock_mgr::LockReq};
use crate::{
  participant::{
    IntentReadAction, PrepareItem, PrepareReq, TxnStatus, check_intent_for_read,
    participant_prepare_tracked_with_gate,
  },
  participant_resolve::{
    participant_abort_with_gate, participant_commit_with_gate, participant_status,
  },
  single_commit::SingleCommitSpec,
};

type ShardBatchMap = BTreeMap<usize, Vec<(Vec<u8>, BufferedWrite)>>;

fn is_definitive_non_write(err: &KvErr) -> bool {
  matches!(
    err,
    KvErr::KeyLocked
      | KvErr::Conflict
      | KvErr::AlreadyExists
      | KvErr::KeyNotFound
      | KvErr::VersionMismatch
      | KvErr::InvalidRange
      | KvErr::KeyTooLarge
      | KvErr::StaleEpoch { .. }
      | KvErr::NotOwner { .. }
  )
}

#[derive(Debug, Clone)]
pub(super) struct BufferedWrite {
  pub(super) op: WriteOp,
  pub(super) cond: WriteCond,
}

/// Active `!Send` MVCC transaction supporting single-shard fast path and 2PC.
pub struct LsmKvTxn<O: ObjStore, C: WallClock, D: FsExtDriver> {
  store: LsmKvStore<O, C, D>,
  txn_id: u64,
  snapshot: ReadPin,
  txn_source: u8,
  buf: BTreeMap<Vec<u8>, BufferedWrite>,
  lock_ts_map: BTreeMap<Vec<u8>, HlcTs>,
}

impl<O: ObjStore, C: WallClock, D: FsExtDriver> Drop for LsmKvTxn<O, C, D> {
  fn drop(&mut self) {
    self.store.release_txn_locks(self.txn_id);
    self.lock_ts_map.clear();
  }
}

impl<O: ObjStore, C: WallClock, D: FsExtDriver> LsmKvTxn<O, C, D> {
  pub(super) fn new(store: LsmKvStore<O, C, D>, txn_id: u64, snapshot: ReadPin) -> Self {
    Self {
      store,
      txn_id,
      snapshot,
      txn_source: 0,
      buf: BTreeMap::new(),
      lock_ts_map: BTreeMap::new(),
    }
  }
}

impl<O: ObjStore + ObjStreamStore, C: WallClock, D: FsExtDriver> LsmKvTxn<O, C, D> {
  fn stage(&mut self, key: Vec<u8>, op: WriteOp, cond: WriteCond) -> KvResult<()> {
    self.store.validate_key(&key)?;
    let merged_cond = match self.buf.get(&key) {
      Some(prev) => prev.cond.merge(cond)?,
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
      self.store.release_txn_locks(self.txn_id);
      self.lock_ts_map.clear();
      return Ok(CommitRes {
        commit_ts: self.snapshot.ts,
      });
    }

    // Reserve exclusive write locks synchronously in sorted `(shard, key)` order BEFORE any async read.
    let mut sharded_keys: Vec<(ShardId, Vec<u8>)> = Vec::with_capacity(buf.len());
    for key in buf.keys() {
      let shard = match self.store.lock_shard_for(key) {
        Ok(s) => s,
        Err(err) => {
          self.store.release_txn_locks(self.txn_id);
          self.lock_ts_map.clear();
          return Err(err);
        }
      };
      sharded_keys.push((shard, key.clone()));
    }
    let primary_key = sharded_keys[0].1.clone();
    if let Err(err) = self.store.shared.lock_mgr.try_reserve_exclusive_sharded(
      self.txn_id,
      &sharded_keys,
      &primary_key,
    ) {
      self.store.release_txn_locks(self.txn_id);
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
        let conflict_ts = self
          .lock_ts_map
          .get(&k)
          .copied()
          .unwrap_or(self.snapshot.ts);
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
        &self.store.shared.key_gates,
        SingleCommitSpec {
          start_ts: self.snapshot.ts,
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
      self.store.release_txn_locks(self.txn_id);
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
    let participant_shard_li: Vec<u64> = shard_batch_map
      .keys()
      .map(|&shard_idx| self.store.shared.shard_li[shard_idx].shard_id())
      .collect();
    let tracked_shard_li = participant_shard_li.as_slice();

    let mut shard_id_li = Vec::with_capacity(shard_batch_map.len());
    let mut prep_fut_li = Vec::with_capacity(shard_batch_map.len());

    for (shard_idx, items) in shard_batch_map {
      shard_id_li.push(shard_idx);
      let mut req_items = Vec::with_capacity(items.len());
      for (k, w) in items {
        let conflict_ts = self
          .lock_ts_map
          .get(&k)
          .copied()
          .unwrap_or(self.snapshot.ts);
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
        start_ts: self.snapshot.ts,
        primary_key: primary_key.clone(),
        is_primary: shard_idx == primary_shard,
        lock_ttl_ms: self.store.shared.lock_ttl_ms,
        item_li: req_items,
      };
      let store = &self.store;
      let track_meter = store.commit_meter().is_some();
      prep_fut_li.push(async move {
        let res = async {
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
          participant_prepare_tracked_with_gate(
            &store.shared.shard_li[shard_idx],
            &store.shared.clock,
            req,
            tracked_shard_li,
            &store.shared.key_gates,
          )
          .await
          .map(|_| shard_delta)
        }
        .await;
        (shard_idx, res)
      });
    }

    let prep_res_li = join_all(prep_fut_li).await;
    let mut prepared_li = Vec::with_capacity(prep_res_li.len());
    let mut non_write_li = Vec::new();
    let mut total_delta = NamespaceUsageDelta::default();
    let mut prep_err: Option<KvErr> = None;
    for (shard_idx, res) in prep_res_li {
      match res {
        Ok(shard_delta) => {
          prepared_li.push(shard_idx);
          total_delta.add_assign(shard_delta);
        }
        Err(err) => {
          if is_definitive_non_write(&err) {
            non_write_li.push(shard_idx);
          }
          if prep_err.is_none() {
            prep_err = Some(err);
          }
        }
      }
    }

    if let Some(err) = prep_err {
      self
        .abort_primary_then_secondaries(
          primary_shard,
          &shard_id_li,
          &prepared_li,
          &non_write_li,
          &primary_key,
        )
        .await;
      return Err(err);
    }

    if let Err(err) = self.store.verify_fence_li(once(primary_shard), fence_li) {
      self
        .abort_primary_then_secondaries(
          primary_shard,
          &shard_id_li,
          &prepared_li,
          &non_write_li,
          &primary_key,
        )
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
      self.snapshot.ts,
      commit_ts,
      &self.store.shared.key_gates,
    )
    .await
    {
      match participant_status(
        &self.store.shared.shard_li[primary_shard],
        self.txn_id,
        self.snapshot.ts,
      )
      .await
      {
        Ok(TxnStatus::Committed { commit_ts: actual }) => {
          final_commit_ts = actual;
        }
        Ok(TxnStatus::Aborted) => {
          self
            .abort_secondaries(
              primary_shard,
              &shard_id_li,
              &prepared_li,
              &non_write_li,
              &primary_key,
            )
            .await;
          return Err(err);
        }
        Ok(TxnStatus::Pending { .. } | TxnStatus::Unknown) => {
          match participant_abort_with_gate(
            &self.store.shared.shard_li[primary_shard],
            self.txn_id,
            self.snapshot.ts,
            &primary_key,
            &self.store.shared.key_gates,
          )
          .await
          {
            Ok(()) => {
              self
                .abort_secondaries(
                  primary_shard,
                  &shard_id_li,
                  &prepared_li,
                  &non_write_li,
                  &primary_key,
                )
                .await;
              return Err(err);
            }
            Err(KvErr::Conflict) => {
              let Ok(TxnStatus::Committed { commit_ts: actual }) = participant_status(
                &self.store.shared.shard_li[primary_shard],
                self.txn_id,
                self.snapshot.ts,
              )
              .await
              else {
                return Err(KvErr::Undetermined);
              };
              final_commit_ts = actual;
            }
            Err(_) => return Err(KvErr::Undetermined),
          }
        }
        Err(_) => return Err(KvErr::Undetermined),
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
      let sid = store.shared.shard_li[shard_idx].shard_id();
      let txn_id = self.txn_id;
      let start_ts = self.snapshot.ts;
      sec_fut_li.push(async move {
        let res = participant_commit_with_gate(
          &store.shared.shard_li[shard_idx],
          &store.shared.clock,
          txn_id,
          start_ts,
          final_commit_ts,
          &store.shared.key_gates,
        )
        .await;
        (shard_idx, sid, res)
      });
    }
    let sec_res_li = join_all(sec_fut_li).await;
    let mut confirmed_shard_li = Vec::with_capacity(sec_res_li.len());
    for (shard_idx, sid, res) in sec_res_li {
      match res {
        Ok(_) => confirmed_shard_li.push(sid),
        Err(KvErr::Conflict) => {
          if let Ok(TxnStatus::Committed { commit_ts }) = participant_status(
            &self.store.shared.shard_li[shard_idx],
            self.txn_id,
            self.snapshot.ts,
          )
          .await
            && commit_ts == final_commit_ts
          {
            confirmed_shard_li.push(sid);
          }
        }
        Err(_) => {}
      }
    }
    self.store.shared.pending_confirm_q.borrow_mut().push_back((
      primary_shard,
      self.txn_id,
      self.snapshot.ts,
      confirmed_shard_li,
    ));

    self.store.release_txn_locks(self.txn_id);
    self.lock_ts_map.clear();

    Ok(CommitRes {
      commit_ts: final_commit_ts,
    })
  }

  async fn abort_primary_then_secondaries(
    &mut self,
    primary_shard: usize,
    shard_id_li: &[usize],
    prepared_li: &[usize],
    non_write_li: &[usize],
    primary_key: &[u8],
  ) {
    match participant_abort_with_gate(
      &self.store.shared.shard_li[primary_shard],
      self.txn_id,
      self.snapshot.ts,
      primary_key,
      &self.store.shared.key_gates,
    )
    .await
    {
      Ok(()) => {
        self
          .abort_secondaries(
            primary_shard,
            shard_id_li,
            prepared_li,
            non_write_li,
            primary_key,
          )
          .await;
      }
      Err(KvErr::Conflict) => {
        let proceed = !prepared_li.contains(&primary_shard)
          && matches!(
            participant_status(
              &self.store.shared.shard_li[primary_shard],
              self.txn_id,
              self.snapshot.ts,
            )
            .await,
            Ok(TxnStatus::Aborted | TxnStatus::Unknown)
          );
        if proceed {
          self
            .abort_secondaries(
              primary_shard,
              shard_id_li,
              prepared_li,
              non_write_li,
              primary_key,
            )
            .await;
          return;
        }
        self.store.release_txn_locks(self.txn_id);
        self.lock_ts_map.clear();
      }
      Err(_) if !prepared_li.contains(&primary_shard) => {
        // Phase 1 never entered Phase 2 and primary prepare did not succeed; clean secondaries.
        self
          .abort_secondaries(
            primary_shard,
            shard_id_li,
            prepared_li,
            non_write_li,
            primary_key,
          )
          .await;
      }
      Err(_) => {
        self.store.release_txn_locks(self.txn_id);
        self.lock_ts_map.clear();
      }
    }
  }

  async fn abort_secondaries(
    &mut self,
    primary_shard: usize,
    shard_id_li: &[usize],
    prepared_li: &[usize],
    non_write_li: &[usize],
    primary_key: &[u8],
  ) {
    let mut confirmed_shard_li: Vec<u64> = shard_id_li
      .iter()
      .copied()
      .filter(|&shard_idx| {
        shard_idx != primary_shard
          && !prepared_li.contains(&shard_idx)
          && non_write_li.contains(&shard_idx)
      })
      .map(|shard_idx| self.store.shared.shard_li[shard_idx].shard_id())
      .collect();
    let abort_fut_li: Vec<_> = shard_id_li
      .iter()
      .copied()
      .filter(|&shard_idx| {
        shard_idx != primary_shard
          && (prepared_li.contains(&shard_idx) || !non_write_li.contains(&shard_idx))
      })
      .map(|shard_idx| {
        let store = &self.store;
        let sid = store.shared.shard_li[shard_idx].shard_id();
        let txn_id = self.txn_id;
        let start_ts = self.snapshot.ts;
        async move {
          let res = participant_abort_with_gate(
            &store.shared.shard_li[shard_idx],
            txn_id,
            start_ts,
            primary_key,
            &store.shared.key_gates,
          )
          .await;
          let confirmed = match res {
            Ok(()) => true,
            Err(KvErr::Conflict) => matches!(
              participant_status(&store.shared.shard_li[shard_idx], txn_id, start_ts).await,
              Ok(TxnStatus::Aborted)
            ),
            Err(_) => false,
          };
          (sid, confirmed)
        }
      })
      .collect();
    for (sid, confirmed) in join_all(abort_fut_li).await {
      if confirmed {
        confirmed_shard_li.push(sid);
      }
    }
    self.store.shared.pending_confirm_q.borrow_mut().push_back((
      primary_shard,
      self.txn_id,
      self.snapshot.ts,
      confirmed_shard_li,
    ));
    self.store.release_txn_locks(self.txn_id);
    self.lock_ts_map.clear();
  }
}

impl<O: ObjStore + ObjStreamStore, C: WallClock, D: FsExtDriver> KvTxn for LsmKvTxn<O, C, D> {
  fn start_ts(&self) -> HlcTs {
    self.snapshot.ts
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
    cold_stack(self.store.get_at(key, self.snapshot.ts)).await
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
        .map(|(_, key)| self.store.get_at(key, self.snapshot.ts))
        .collect();
      for ((idx, _), res) in chunk.iter().zip(join_all(fut_li).await) {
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
        .scan_pairs_with_overlay(range, self.snapshot.ts, Some(&self.buf)),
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
        .scan_batch_with_overlay(range, self.snapshot.ts, Some(&self.buf), out),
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
    let mut shard_keys: Vec<(ShardId, &[u8])> = Vec::with_capacity(key_li.len());
    for &key in key_li {
      self.store.validate_key(key)?;
      let shard = self.store.lock_shard_for(key)?;
      shard_keys.push((shard, key));
    }
    if shard_keys.is_empty() {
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
      .lock_batch_sharded(&req, &shard_keys)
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
    for &key in key_li {
      let shard = self.store.lock_shard_for(key)?;
      self
        .store
        .shared
        .lock_mgr
        .unlock_keys(shard, self.txn_id, &[key]);
      self.lock_ts_map.remove(key);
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
    self.store.release_txn_locks(self.txn_id);
    self.lock_ts_map.clear();
    Ok(())
  }
}
