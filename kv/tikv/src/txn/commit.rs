//! Commit and rollback of one buffered transaction.

use std::{rc::Rc, time::Instant};

use anydb_base::{TSO_LOGICAL_BIT, TimeoutBudget};
use anydb_kv_proto::kvrpcpb::PessimisticAction;
use ihash::{HashSet, HashSetExt};

use super::{
  CommitKind, CommitOutcome, CommitPlan, MutOp, MutationEntry, TiKvTxn, TxnMode,
  UNDETERMINED_COMMIT,
  commit_task::{commit_outcome_unknown, lock_li_covered, spawn_commit, spawn_rollback},
};
use crate::{
  backend::{
    CheckTxnStatusReq, CommitReq, KvClient, PrewriteReq, PrewriteResp, RollbackReq, boxed_fut,
  },
  error::{KvError, KvResult},
};

/// Phase-two inputs prepared before the first prewrite round trip.
struct CommitPhase {
  primary: Vec<u8>,
  key_li: Vec<Vec<u8>>,
  pending: Rc<Vec<MutationEntry>>,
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
  /// Commits through 1PC, async commit or 2PC.
  pub async fn commit(&mut self) -> KvResult<CommitOutcome> {
    let phase = self.prepare_commit().await?;
    self.commit_phase(phase).await
  }

  /// Collects the phase-two keys, commit shape and lock bookkeeping.
  async fn prepare_commit(&mut self) -> KvResult<CommitPhase> {
    self.assert_keyspace(self.client.keyspace().id())?;
    // A chunk left in flight is joined before any key is collected so the
    // commit never observes a half-flushed transaction.
    self.finish_flush().await?;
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
    // A lock-only primary is prewritten so it never becomes a rollback tombstone.
    if !key_set.contains(&primary) && self.state.has_lock(&primary) {
      // Re-encoding a shared lock as an exclusive one would be rejected by TiKV 9.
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
    // 1PC fuses one region, so a lock without a mutation would stay locked.
    let lock_covered = lock_li_covered(&self.state.lock_li, &pending);
    // A shared lock forbids both fast shapes, so the probe that only chooses
    // between them is skipped.
    let shared_lock =
      self.state.held_shared_lock() || pending.iter().any(|entry| entry.op == MutOp::SharedLock);
    // A warm cache answers the region count without a PD walk, keeping 1PC.
    let region_cnt = if pending.is_empty() || shared_lock {
      usize::MAX
    } else {
      // Probe by borrowed keys; no temporary `MutationEntry` copy is needed.
      let mut key_ref_li: Vec<&[u8]> =
        Vec::with_capacity(pending.len() + self.state.lock_li.len() + 1);
      key_ref_li.extend(pending.iter().map(|entry| entry.key.as_slice()));
      key_ref_li.extend(self.state.lock_li.iter().map(Vec::as_slice));
      if !key_ref_li.contains(&primary.as_slice()) {
        key_ref_li.push(primary.as_slice());
      }
      match self.client.region_cnt(&key_ref_li) {
        usize::MAX => boxed_fut(|| self.client.warm_region_cnt(&key_ref_li)).await?,
        known => known,
      }
    };
    // `PrewriteRequest::secondary_li` stores physical keys, so every entry
    // carries the API v2 keyspace prefix on the wire.
    let prefix_len = self.client.keyspace().prefix().len();
    let secondary_key_byte = key_li
      .iter()
      .filter(|key| key.as_slice() != primary.as_slice())
      .map(|key| key.len().saturating_add(prefix_len))
      .sum();
    let plan = CommitPlan::select(flushed, region_cnt, total, shared_lock, secondary_key_byte);
    let one_pc = plan.one_pc && lock_covered && !self.state.forbid_one_pc;
    let async_commit = plan.async_commit;
    // Non-fused read-only locks are only released by the phase-two cleanup.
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
    // The upper bound starts from the current lock timestamp, not `start_ts`.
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
      pending: Rc::new(pending),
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
    // A one-phase prewrite reply is as decisive as an explicit commit.
    if one_pc {
      self.state.commit_attempted = true;
    }
    let resp = if pending.is_empty() {
      PrewriteResp::default()
    } else {
      match boxed_fut(|| {
        self.client.prewrite(PrewriteReq {
          mutation_li: Rc::clone(&pending),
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
                self.restore_pending(pending);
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
          self.restore_pending(pending);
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
    // Prewrite already zeroed `min_commit_ts` when a region fell back to 2PC.
    let use_async = async_commit && resp.min_commit_ts != 0 && resp.min_commit_ts <= max_commit_ts;
    let mut commit_ts = resp.min_commit_ts;
    if !use_async {
      commit_ts = match boxed_fut(|| self.client.tso()).await {
        Ok(ts) => ts,
        Err(err) => {
          // No commit request was sent, so `Drop` may release the prewritten
          // locks even when the one-phase prewrite did not fuse the commit.
          self.state.commit_attempted = false;
          self.restore_pending(pending);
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
    // Async commit probes the primary on failure so locks are never stranded.
    let commit_result = if use_async {
      let client = self.client.clone();
      let req = Rc::new(commit_req);
      let spawn_req = Rc::clone(&req);
      if spawn_commit(client, spawn_req) {
        None
      } else {
        // Outside a `hio` local executor, commit synchronously with the full
        // key list collected before the buffer was taken.
        Some(boxed_fut(|| self.client.commit((*req).clone())).await)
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
            self.restore_pending(pending);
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
        self.restore_pending(pending);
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

  /// Puts a failed prewrite chunk back into the write buffer.
  fn restore_pending(&mut self, pending: Rc<Vec<MutationEntry>>) {
    let restored = match Rc::try_unwrap(pending) {
      Ok(restored) => restored,
      Err(shared) => (*shared).clone(),
    };
    self.state.restore_buffer(restored);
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
    // A chunk in flight is joined first; a failure also restores its mutations
    // so the rollback covers every key it may have written.
    let _ = self.finish_flush().await;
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
