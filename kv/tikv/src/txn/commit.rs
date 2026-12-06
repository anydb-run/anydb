//! Commit, rollback, pipelined flush and snapshot reads.

use std::time::Instant;

use anydb_base::{TSO_LOGICAL_BIT, TimeoutBudget};
use anydb_grpc::sched::{BACKGROUND_GROUP, OLTP_GROUP};
use anydb_kv_proto::kvrpcpb::PessimisticAction;
use hio::try_spawn_local_in;
use hipstr::LocalHipStr;
use ihash::{HashSet, HashSetExt};

use super::{
  CommitKind, CommitOutcome, CommitPlan, MutationEntry, ReadMode, TiKvTxn, TxnMode,
  UNDETERMINED_COMMIT,
};
use crate::{
  backend::{
    BufferGetReq, CheckTxnStatusReq, CommitReq, FlushReq, GetReq, KvClient, PrewriteReq,
    PrewriteResp, RollbackReq, ScanReq, boxed_fut,
  },
  error::{KvError, KvResult},
};

/// Phase-two inputs prepared before the first prewrite round trip.
struct CommitPhase {
  primary: Vec<u8>,
  key_li: Vec<Vec<u8>>,
  pending: Vec<MutationEntry>,
  secondary_li: Vec<Vec<u8>>,
  unmutated_lock_li: Vec<Vec<u8>>,
  one_pc: bool,
  async_commit: bool,
  max_commit_ts: u64,
  min_commit_ts: u64,
  for_update_ts: u64,
  total: usize,
}

/// Outcome of a read-only probe of the primary commit state.
enum PrimaryProbe {
  /// The primary commit record exists at this commit timestamp.
  Committed(u64),
  /// TiKV positively reported that the transaction did not commit.
  NotCommitted,
  /// The probe could not reach a decision.
  Unknown,
}

impl<C: KvClient + Clone + 'static> TiKvTxn<C> {
  /// Reads one key, layering the write buffer and flushed chunk over the snapshot.
  pub async fn get(&self, key: &[u8]) -> KvResult<Option<Vec<u8>>> {
    if let Some(entry) = self.state.latest_buffered(key) {
      return Ok(entry.write_value());
    }
    if self.state.flushed && self.state.flushed_key_li.contains(key) {
      let mut value_li = self
        .client
        .buffer_get(BufferGetReq {
          key_li: vec![key.to_vec()],
          start_ts: self.state.start_ts,
          budget: self.budget,
          now: Instant::now(),
          request_source: self.request_source.clone(),
        })
        .await?;
      return Ok(value_li.pop().flatten());
    }
    let req = GetReq {
      key_li: vec![key.to_vec()],
      ts: self.state.start_ts,
      mode: self.state.read_mode,
      budget: self.budget,
      now: Instant::now(),
      request_source: self.request_source.clone(),
    };
    match self.client.get(req.clone()).await {
      Err(KvError::DataNotReady) if self.state.read_mode != ReadMode::Leader => {
        let leader = GetReq {
          mode: ReadMode::Leader,
          ..req
        };
        let mut value_li = self.client.get(leader).await?;
        Ok(value_li.pop().flatten())
      }
      Ok(mut value_li) => Ok(value_li.pop().flatten()),
      Err(err) => Err(err),
    }
  }

  /// Reads a batch of keys, layering the write buffer and flushed chunk.
  pub async fn batch_get(&self, key_li: &[Vec<u8>]) -> KvResult<Vec<Option<Vec<u8>>>> {
    let mut out: Vec<Option<Vec<u8>>> = vec![None; key_li.len()];
    let mut fetch_li = Vec::with_capacity(key_li.len());
    let mut fetch_pos_li = Vec::with_capacity(key_li.len());
    let mut flushed_li = Vec::with_capacity(key_li.len());
    let mut flushed_pos_li = Vec::with_capacity(key_li.len());
    for (position, key) in key_li.iter().enumerate() {
      if let Some(entry) = self.state.latest_buffered(key) {
        out[position] = entry.write_value();
      } else if self.state.flushed && self.state.flushed_key_li.contains(key.as_slice()) {
        flushed_li.push(key.clone());
        flushed_pos_li.push(position);
      } else {
        fetch_li.push(key.clone());
        fetch_pos_li.push(position);
      }
    }
    if !fetch_li.is_empty() {
      let req = GetReq {
        key_li: fetch_li,
        ts: self.state.start_ts,
        mode: self.state.read_mode,
        budget: self.budget,
        now: Instant::now(),
        request_source: self.request_source.clone(),
      };
      let value_li = match self.client.get(req.clone()).await {
        Err(KvError::DataNotReady) if self.state.read_mode != ReadMode::Leader => {
          self
            .client
            .get(GetReq {
              mode: ReadMode::Leader,
              ..req
            })
            .await?
        }
        other => other?,
      };
      for (position, value) in fetch_pos_li.into_iter().zip(value_li) {
        if let Some(slot) = out.get_mut(position) {
          *slot = value;
        }
      }
    }
    if !flushed_li.is_empty() {
      let value_li = self
        .client
        .buffer_get(BufferGetReq {
          key_li: flushed_li,
          start_ts: self.state.start_ts,
          budget: self.budget,
          now: Instant::now(),
          request_source: self.request_source.clone(),
        })
        .await?;
      for (position, value) in flushed_pos_li.into_iter().zip(value_li) {
        if let Some(slot) = out.get_mut(position) {
          *slot = value;
        }
      }
    }
    Ok(out)
  }

  /// Scans one logical range at the transaction snapshot.
  pub async fn scan(
    &self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
  ) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.scan_dir(begin, end, limit, false).await
  }

  /// Scans one logical range in descending key order at the transaction snapshot.
  pub async fn scan_reverse(
    &self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
  ) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.scan_dir(begin, end, limit, true).await
  }

  async fn scan_dir(
    &self,
    begin: &[u8],
    end: &[u8],
    limit: u32,
    reverse: bool,
  ) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    let req = ScanReq {
      begin: begin.to_vec(),
      end: end.to_vec(),
      limit,
      ts: self.state.start_ts,
      mode: self.state.read_mode,
      busy_threshold_ms: 0,
      not_fill_cache: false,
      request_source: self
        .request_source
        .clone()
        .unwrap_or_else(|| LocalHipStr::from("external")),
      budget: self.budget,
      now: Instant::now(),
    };
    let result = if reverse {
      self.client.scan_reverse(req.clone()).await
    } else {
      self.client.scan(req.clone()).await
    };
    match result {
      Err(KvError::DataNotReady) if self.state.read_mode != ReadMode::Leader => {
        let leader = ScanReq {
          mode: ReadMode::Leader,
          ..req
        };
        if reverse {
          self.client.scan_reverse(leader).await
        } else {
          self.client.scan(leader).await
        }
      }
      other => other,
    }
  }

  /// Flushes one optimistic pipelined chunk.
  pub async fn flush_chunk(&mut self) -> KvResult<usize> {
    self.assert_keyspace(self.client.keyspace().id())?;
    if !self.state.can_flush() {
      return Err(KvError::RegionError(
        "pipelined flush requires an optimistic transaction without locks",
      ));
    }
    let cnt = self.state.buffer.len();
    if cnt == 0 {
      return Ok(0);
    }
    let primary = self
      .state
      .primary
      .clone()
      .ok_or(KvError::RegionError("flush without primary"))?;
    let generation = self.state.next_generation();
    let mutation_li = self.state.take_buffer();
    if let Err(err) = self
      .client
      .flush(FlushReq {
        mutation_li: mutation_li.clone(),
        primary,
        start_ts: self.state.start_ts,
        generation,
        min_commit_ts: 0,
        lock_ttl: self.state.lock_ttl_ms,
        budget: self.budget,
        now: Instant::now(),
        request_source: self.request_source.clone(),
      })
      .await
    {
      self.state.restore_buffer(mutation_li);
      return Err(err);
    }
    for entry in &mutation_li {
      self.state.flushed_key_li.insert(entry.key.clone());
    }
    self.state.flushed = true;
    self.start_heartbeat();
    Ok(cnt)
  }

  /// Commits through 1PC, async commit or 2PC.
  pub async fn commit(&mut self) -> KvResult<CommitOutcome> {
    let phase = self.prepare_commit().await?;
    self.commit_phase(phase).await
  }

  /// Collects the phase-two keys, commit shape and lock bookkeeping.
  async fn prepare_commit(&mut self) -> KvResult<CommitPhase> {
    self.assert_keyspace(self.client.keyspace().id())?;
    self.state.ensure_active()?;
    // A failed no-wait probe or a subtransaction rollback can leave the primary
    // pointing at a key this transaction no longer owns.
    self.state.refresh_primary();
    self.sync_primary();
    let has_lock = !self.state.lock_li.is_empty();
    let lock_ts = self.state.for_update_ts.max(self.state.start_ts);
    let primary = self
      .state
      .primary
      .clone()
      .ok_or(KvError::RegionError("commit without primary"))?;
    // Collect every unique phase-two key before taking the buffer so the
    // synchronous async-commit fallback never reads an already-emptied buffer
    // and no duplicate key reaches Prewrite or Commit.
    let mut key_li = Vec::new();
    let mut key_set: HashSet<Vec<u8>> = HashSet::new();
    for key in self.state.flushed_key_li.clone_key_li() {
      if key_set.insert(key.clone()) {
        key_li.push(key);
      }
    }
    for entry in &self.state.buffer {
      if key_set.insert(entry.key.clone()) {
        key_li.push(entry.key.clone());
      }
    }
    let mut pending = self.state.take_buffer();
    for entry in &mut pending {
      if entry.pessimistic_action.is_none() && self.state.has_lock(&entry.key) {
        entry.pessimistic_action = Some(PessimisticAction::DoPessimisticCheck);
      }
    }
    // `SELECT ... FOR UPDATE` can lock the primary before any value is written.
    // A pessimistic lock with no prewrite mutation is never committed, so it is
    // prewritten as a lock-only mutation and becomes part of the phase-two key
    // list instead of being released behind a rollback tombstone.
    if !key_set.contains(&primary) && self.state.has_lock(&primary) {
      // A primary that only holds a shared lock must be prewritten as a
      // shared-lock mutation; re-encoding it as an exclusive `Op::Lock` makes
      // TiKV 9 reject the prewrite against the still-live shared lock.
      let entry = if self.state.is_shared_lock(&primary) {
        MutationEntry::shared_lock(&primary)
      } else {
        MutationEntry::lock(&primary)
      };
      pending.push(entry.with_pessimistic_action(PessimisticAction::DoPessimisticCheck));
      key_set.insert(primary.clone());
      key_li.push(primary.clone());
    }
    if key_li.is_empty() {
      return Err(KvError::RegionError("commit without mutations"));
    }
    let flushed = self.state.flushed;
    let total = key_li.len();
    // 1PC fuses prewrite and commit into one region, so a lock key that has no
    // prewrite mutation would stay locked, and a primary outside the fused
    // region would be sent as a cross-region `primary_lock`.
    let lock_covered = lock_li_covered(&self.state.lock_li, &pending);
    let route_li = route_entry_li(&pending, &self.state.lock_li, Some(&primary));
    // A warm cache answers the region count in one pass; only a miss pays for
    // the PD warm walk. The first transaction of a fresh session therefore
    // still qualifies for 1PC instead of silently dropping to 2PC.
    let region_cnt = if pending.is_empty() {
      usize::MAX
    } else {
      match self.client.region_cnt(&route_li) {
        usize::MAX => boxed_fut(|| self.client.warm_region_cnt(&route_li)).await?,
        known => known,
      }
    };
    let plan = CommitPlan::select(flushed, region_cnt, total);
    let one_pc = plan.one_pc && lock_covered && !self.state.forbid_one_pc;
    let async_commit = plan.async_commit;
    // No lock survives a one-phase commit outside its fused mutation list. A
    // two-phase commit keeps any remaining read-only lock alive through phase
    // two and releases it during commit cleanup, because a rollback tombstone
    // would otherwise describe a transaction that already committed.
    let unmutated_lock_li: Vec<Vec<u8>> = if one_pc {
      Vec::new()
    } else {
      let written_set: HashSet<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
      self
        .state
        .lock_li
        .iter()
        .filter(|key| !written_set.contains(key.as_slice()))
        .cloned()
        .collect()
    };
    let secondary_li: Vec<Vec<u8>> = if async_commit {
      key_li
        .iter()
        .filter(|key| key.as_slice() != primary.as_slice())
        .cloned()
        .collect()
    } else {
      Vec::new()
    };
    // The async-commit upper bound must start from the transaction's current
    // lock timestamp, not from `start_ts`: a transaction that lived past the
    // offset would otherwise fall back to 2PC even though its lease is fresh.
    let max_commit_ts = lock_ts.saturating_add(self.async_commit_offset_ms << TSO_LOGICAL_BIT);
    let min_commit_ts = if async_commit {
      lock_ts.saturating_add(1)
    } else {
      0
    };
    let for_update_ts = if has_lock || self.state.mode == TxnMode::Pessimistic {
      self.state.for_update_ts
    } else {
      0
    };
    Ok(CommitPhase {
      primary,
      key_li,
      pending,
      secondary_li,
      unmutated_lock_li,
      one_pc,
      async_commit,
      max_commit_ts,
      min_commit_ts,
      for_update_ts,
      total,
    })
  }

  /// Prewrites, commits and cleans up one prepared transaction.
  async fn commit_phase(&mut self, phase: CommitPhase) -> KvResult<CommitOutcome> {
    let CommitPhase {
      primary,
      key_li,
      pending,
      secondary_li,
      unmutated_lock_li,
      one_pc,
      async_commit,
      max_commit_ts,
      min_commit_ts,
      for_update_ts,
      total,
    } = phase;
    let pending_backup = pending.clone();
    // A one-phase prewrite commits the whole mutation list, so its reply is as
    // decisive as an explicit commit round.
    if one_pc {
      self.state.commit_attempted = true;
    }
    let resp = if pending.is_empty() {
      PrewriteResp::default()
    } else {
      match boxed_fut(|| {
        self.client.prewrite(PrewriteReq {
          mutation_li: pending,
          primary: primary.clone(),
          secondary_li: secondary_li.clone(),
          start_ts: self.state.start_ts,
          lock_ttl: self.state.lock_ttl_ms,
          txn_size: u64::try_from(total).unwrap_or(u64::MAX),
          min_commit_ts,
          try_one_pc: one_pc,
          use_async_commit: async_commit,
          max_commit_ts,
          for_update_ts,
          txn_source: self.state.txn_source,
          budget: self.budget,
          now: Instant::now(),
          request_source: self.request_source.clone(),
        })
      })
      .await
      {
        Ok(resp) => resp,
        Err(err) => {
          if one_pc && commit_outcome_unknown(&err) {
            match boxed_fut(|| self.probe_primary_commit_ts(&primary, self.state.start_ts)).await {
              PrimaryProbe::Committed(commit_ts) => {
                self.state.committed = true;
                self.stop_heartbeat();
                return Ok(CommitOutcome {
                  commit_ts,
                  kind: CommitKind::OnePc,
                });
              }
              PrimaryProbe::NotCommitted => {
                // The primary is provably not committed, so `Drop` may release
                // the prewritten locks safely.
                self.state.commit_attempted = false;
                self.state.restore_buffer(pending_backup);
                return Err(err);
              }
              PrimaryProbe::Unknown => {
                self.state.commit_undetermined = true;
                self.stop_heartbeat();
                return Err(err);
              }
            }
          }
          // A deterministic prewrite failure never reached phase two.
          self.state.commit_attempted = false;
          self.state.restore_buffer(pending_backup);
          return Err(err);
        }
      }
    };
    if resp.already_committed_ts != 0 {
      boxed_fut(|| self.release_unmutated_lock_li(&unmutated_lock_li)).await;
      self.state.committed = true;
      self.stop_heartbeat();
      return Ok(CommitOutcome {
        commit_ts: resp.already_committed_ts,
        kind: if one_pc {
          CommitKind::OnePc
        } else {
          CommitKind::TwoPc
        },
      });
    }
    if one_pc && resp.one_pc_commit_ts != 0 {
      self.state.committed = true;
      self.stop_heartbeat();
      return Ok(CommitOutcome {
        commit_ts: resp.one_pc_commit_ts,
        kind: CommitKind::OnePc,
      });
    }
    // `TiKvClient::prewrite` already downgraded `min_commit_ts` to zero when
    // any region fell back to 2PC, so no self-probe of our own secondaries is
    // needed here; that extra round trip only added latency.
    let use_async = async_commit && resp.min_commit_ts != 0 && resp.min_commit_ts <= max_commit_ts;
    let mut commit_ts = resp.min_commit_ts;
    if !use_async {
      commit_ts = match boxed_fut(|| self.client.tso()).await {
        Ok(ts) => ts,
        Err(err) => {
          // No commit request was sent, so `Drop` may release the prewritten
          // locks even when the one-phase prewrite did not fuse the commit.
          self.state.commit_attempted = false;
          self.state.restore_buffer(pending_backup);
          return Err(err);
        }
      };
    }
    let kind = if use_async {
      CommitKind::AsyncCommit
    } else {
      CommitKind::TwoPc
    };
    let commit_req = CommitReq {
      key_li,
      start_ts: self.state.start_ts,
      commit_ts,
      primary: primary.clone(),
      budget: self.budget,
      now: Instant::now(),
      request_source: self.request_source.clone(),
    };
    self.state.commit_attempted = true;
    // Async commit may return before the secondaries finish; both the spawned
    // and the synchronous path probe the primary on failure so an undetermined
    // reply never strands or wrongly rolls back prewritten locks.
    let commit_result = if use_async {
      let client = self.client.clone();
      let spawn_req = commit_req.clone();
      if spawn_commit(client, spawn_req) {
        None
      } else {
        // Outside a `hio` local executor, commit synchronously with the full
        // key list collected before the buffer was taken.
        Some(boxed_fut(|| self.client.commit(commit_req)).await)
      }
    } else {
      Some(boxed_fut(|| self.client.commit(commit_req)).await)
    };
    if let Some(Err(err)) = commit_result {
      // Secondary failures after the primary committed must not trigger
      // secondary `BatchRollback` (which would violate 2PC atomicity).
      if commit_outcome_unknown(&err) {
        match boxed_fut(|| self.probe_primary_commit_ts(&primary, commit_ts)).await {
          PrimaryProbe::Committed(verified_ts) => {
            boxed_fut(|| self.release_unmutated_lock_li(&unmutated_lock_li)).await;
            self.state.committed = true;
            self.stop_heartbeat();
            return Ok(CommitOutcome {
              commit_ts: verified_ts,
              kind,
            });
          }
          PrimaryProbe::NotCommitted => {
            // The primary is provably not committed, so `Drop` may release the
            // prewritten secondaries.
            self.state.commit_attempted = false;
            self.state.restore_buffer(pending_backup);
          }
          PrimaryProbe::Unknown => {
            // The primary may have committed; rolling back a secondary now
            // would tear a committed transaction apart.
            self.state.commit_undetermined = true;
            self.stop_heartbeat();
            return Err(err);
          }
        }
      } else {
        // A deterministic commit failure proves the primary did not commit, so
        // `Drop` may release the prewritten secondaries.
        self.state.commit_attempted = false;
        self.state.restore_buffer(pending_backup);
        if matches!(err, KvError::TxnNotFound | KvError::TxnLockNotFound) {
          let client = self.client.clone();
          let key_li = self.written_key_li();
          let start_ts = self.state.start_ts;
          let for_update_ts = self.state.for_update_ts;
          spawn_rollback(client, key_li, start_ts, for_update_ts);
          self.state.rolled_back = true;
          self.state.clear_state();
        }
      }
      self.stop_heartbeat();
      return Err(err);
    }
    boxed_fut(|| self.release_unmutated_lock_li(&unmutated_lock_li)).await;
    self.state.committed = true;
    self.stop_heartbeat();
    Ok(CommitOutcome { commit_ts, kind })
  }

  /// Releases read-only pessimistic locks that have no prewrite mutation.
  ///
  /// Best effort: cleanup must not turn a finished transaction into an error,
  /// and `Drop` never releases locks once `committed`/`rolled_back` is set.
  async fn release_unmutated_lock_li(&mut self, key_li: &[Vec<u8>]) {
    if key_li.is_empty() {
      return;
    }
    let _ = boxed_fut(|| self.pessimistic_rollback(key_li)).await;
  }

  /// Probes the primary key read-only to decide whether a commit already landed.
  async fn probe_primary_commit_ts(&self, primary: &[u8], current_ts: u64) -> PrimaryProbe {
    let now = Instant::now();
    // `commit` failure can happen right when `self.budget` expires; use a clean
    // budget for the read-only probe so `build_context` does not short-circuit.
    let budget = if self.budget.expired_kind(now).is_some() {
      TimeoutBudget::empty()
    } else {
      self.budget
    };
    let status = boxed_fut(|| {
      self.client.check_txn_status(CheckTxnStatusReq {
        primary: self.client.keyspace().pack_key(primary),
        lock_ts: self.state.start_ts,
        caller_start_ts: self.state.start_ts,
        current_ts: current_ts.max(self.state.start_ts.saturating_add(1)),
        rollback_if_not_exist: false,
        resolving_pessimistic_lock: self.state.for_update_ts != 0,
        verify_is_primary: true,
        budget,
        now,
      })
    })
    .await;
    match status {
      Ok(status) if status.commit_ts != 0 => PrimaryProbe::Committed(status.commit_ts),
      Ok(_) => PrimaryProbe::NotCommitted,
      Err(_) => PrimaryProbe::Unknown,
    }
  }

  /// Rolls the transaction back and releases every lock.
  ///
  /// Read-only pessimistic locks are released through `PessimisticRollback`
  /// with the current `for_update_ts`; only written or flushed keys carry a
  /// `BatchRollback` tombstone, which keeps `RcCheckTs` reads cheap.
  pub async fn rollback(&mut self) -> KvResult<()> {
    if self.state.rolled_back {
      return Ok(());
    }
    if self.state.commit_undetermined {
      return Err(KvError::RegionError(UNDETERMINED_COMMIT));
    }
    let written_li = self.written_key_li();
    let lock_li = self.read_only_lock_li(&written_li);
    if !lock_li.is_empty() {
      self.pessimistic_rollback(&lock_li).await?;
    }
    if !written_li.is_empty() {
      self
        .client
        .rollback(RollbackReq {
          key_li: written_li,
          start_ts: self.state.start_ts,
          for_update_ts: self.state.for_update_ts,
          budget: TimeoutBudget::empty(),
          now: Instant::now(),
        })
        .await?;
    }
    self.state.clear_state();
    self.state.rolled_back = true;
    self.stop_heartbeat();
    Ok(())
  }

  /// Reads values already flushed by this transaction.
  pub async fn buffer_batch_get(&self, key_li: &[Vec<u8>]) -> KvResult<Vec<Option<Vec<u8>>>> {
    self
      .client
      .buffer_get(BufferGetReq {
        key_li: key_li.to_vec(),
        start_ts: self.state.start_ts,
        budget: self.budget,
        now: Instant::now(),
        request_source: self.request_source.clone(),
      })
      .await
  }

  /// Logical keys written or flushed by the transaction, in first-seen order.
  pub(super) fn written_key_li(&self) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    let mut key_set = HashSet::new();
    for key in self.state.flushed_key_li.clone_key_li() {
      if key_set.insert(key.clone()) {
        out.push(key);
      }
    }
    for entry in &self.state.buffer {
      if key_set.insert(entry.key.clone()) {
        out.push(entry.key.clone());
      }
    }
    out
  }

  /// Held locks that carry no written mutation.
  pub(super) fn read_only_lock_li(&self, written_li: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let written_set: HashSet<&[u8]> = written_li.iter().map(Vec::as_slice).collect();
    self
      .state
      .lock_li
      .iter()
      .filter(|key| !written_set.contains(key.as_slice()))
      .cloned()
      .collect()
  }
}

/// Whether every held pessimistic lock has a matching prewrite mutation.
fn lock_li_covered(lock_li: &[Vec<u8>], entry_li: &[MutationEntry]) -> bool {
  if lock_li.is_empty() {
    return true;
  }
  let mut key_set = HashSet::with_capacity(entry_li.len());
  for entry in entry_li {
    key_set.insert(entry.key.as_slice());
  }
  lock_li.iter().all(|key| key_set.contains(key.as_slice()))
}

/// Region-routing probe over pending mutations, held locks and the primary.
fn route_entry_li(
  pending: &[MutationEntry],
  lock_li: &[Vec<u8>],
  primary: Option<&[u8]>,
) -> Vec<MutationEntry> {
  let mut entry_li = Vec::with_capacity(pending.len() + lock_li.len() + 1);
  entry_li.extend(pending.iter().map(|entry| MutationEntry::lock(&entry.key)));
  entry_li.extend(lock_li.iter().map(|key| MutationEntry::lock(key)));
  if let Some(primary) = primary
    && !entry_li.iter().any(|entry| entry.key.as_slice() == primary)
  {
    entry_li.push(MutationEntry::lock(primary));
  }
  entry_li
}

/// Whether a transport failure leaves the commit outcome undetermined.
fn commit_outcome_unknown(err: &KvError) -> bool {
  matches!(
    err,
    KvError::Timeout(_)
      | KvError::RegionError(_)
      | KvError::Grpc(_)
      | KvError::Flow(_)
      | KvError::Base(_)
  )
}

/// Spawns the async-commit phase two, reporting whether a local executor exists.
fn spawn_commit<C: KvClient + Clone + 'static>(client: C, req: CommitReq) -> bool {
  try_spawn_local_in(OLTP_GROUP, async move {
    let _ = client.commit(req).await;
  })
  .is_ok()
}

/// Spawns a background rollback for a transaction that vanished during commit.
fn spawn_rollback<C: KvClient + Clone + 'static>(
  client: C,
  key_li: Vec<Vec<u8>>,
  start_ts: u64,
  for_update_ts: u64,
) {
  let _task = try_spawn_local_in(BACKGROUND_GROUP, async move {
    let _ = client
      .rollback(RollbackReq {
        key_li,
        start_ts,
        for_update_ts,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await;
  });
}
