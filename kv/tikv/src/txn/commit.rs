//! Commit and rollback of one buffered transaction.

use core::{future::Future, result::Result as StdResult};
use std::{convert::Infallible, rc::Rc, time::Instant};

use anydb_base::{TSO_LOGICAL_BIT, TimeoutBudget};
use anydb_kv_proto::kvrpcpb::{Action, PessimisticAction};

use super::{
  CommitKind, CommitOutcome, CommitPlan, MutOp, MutationEntry, TiKvTxn, TxnMode, TxnPhase,
  TxnState,
  commit_task::{commit_outcome_unknown, spawn_commit, spawn_pessimistic_rollback, spawn_rollback},
};
use crate::{
  backend::{
    CheckTxnStatusReq, CheckTxnStatusResp, CommitReq, KvClient, PrewriteReq, PrewriteResp,
    RollbackReq, boxed_fut,
  },
  error::{KvError, KvResult},
};

/// Restores the taken buffer if the commit phase is dropped before it hands
/// the pending list back to the transaction.
///
/// `prepare_commit` takes the buffer before the prewrite and TSO round trips.
/// A cancelled future would otherwise lose it, and the later `rollback` or
/// `Drop` would miss every key that never reached a prewrite.
struct PendingGuard<'a> {
  state: &'a mut TxnState,
  pending: Option<Rc<Vec<MutationEntry>>>,
}

impl<'a> PendingGuard<'a> {
  /// Guards one taken buffer.
  fn new(state: &'a mut TxnState, pending: Rc<Vec<MutationEntry>>) -> Self {
    Self {
      state,
      pending: Some(pending),
    }
  }

  /// Releases the state borrow without restoring the buffer.
  fn disarm(&mut self) {
    self.pending = None;
  }
}

impl Drop for PendingGuard<'_> {
  fn drop(&mut self) {
    if let Some(pending) = self.pending.take() {
      restore_into(&mut *self.state, pending);
    }
  }
}

/// Puts one taken buffer back into `state`.
fn restore_into(state: &mut TxnState, pending: Rc<Vec<MutationEntry>>) {
  state.restore_buffer(Rc::unwrap_or_clone(pending));
}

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

/// Whether one `CheckTxnStatus` reply proves the transaction rolled back.
///
/// Only a zero commit timestamp, an absent or zero-ttl lock and an outcome that
/// left a rollback record can prove the primary never committed. A live lock, a
/// `LockNotExistDoNothing` reply, a pessimistic-only rollback without a
/// tombstone or an unrecognized action may still be racing with an in-flight
/// prewrite or commit and must stay undetermined.
fn is_proven_rollback(status: &CheckTxnStatusResp) -> bool {
  if status.commit_ts != 0 || status.lock_ttl != 0 || status.lock.is_some() {
    return false;
  }
  matches!(
    Action::try_from(status.action),
    Ok(Action::NoAction | Action::TtlExpireRollback | Action::LockNotExistRollback)
  )
}

/// Error returned by [`TiKvTxn::commit_in_place_checked`].
#[derive(Debug)]
pub enum CommitCheckErr<E> {
  /// Underlying KV transaction failure.
  Kv(KvError),
  /// Pre-commit validation hook rejected the transaction after prewrite.
  Check(E),
}

impl<E> From<KvError> for CommitCheckErr<E> {
  #[inline]
  fn from(err: KvError) -> Self {
    Self::Kv(err)
  }
}

impl<C: KvClient + Clone + 'static> TiKvTxn<C> {
  /// Commits through 1PC, async commit or 2PC.
  pub async fn commit(mut self) -> KvResult<CommitOutcome> {
    self.commit_in_place().await
  }

  /// Commits while the transaction stays owned by its wrapper.
  ///
  /// The phase guard rejects a second commit, so an in-place caller keeps the
  /// single-use guarantee without moving the value out of its owner.
  pub async fn commit_in_place(&mut self) -> KvResult<CommitOutcome> {
    match self
      .commit_in_place_checked::<Infallible, _, _>(false, || async { Ok(()) })
      .await
    {
      Ok(outcome) => Ok(outcome),
      Err(CommitCheckErr::Kv(err)) => Err(err),
      Err(CommitCheckErr::Check(never)) => match never {},
    }
  }

  /// Commits in place, running `check` after prewrite locks land and before
  /// phase-two `Commit`.
  ///
  /// When `force_two_pc` is true, both 1PC and async commit are disabled so
  /// prewrite acquires locks before `check` validates predicate ranges; a
  /// rejected check rolls back the prewritten locks cleanly.
  pub async fn commit_in_place_checked<E, F, Fut>(
    &mut self,
    force_two_pc: bool,
    check: F,
  ) -> StdResult<CommitOutcome, CommitCheckErr<E>>
  where
    F: FnOnce() -> Fut,
    Fut: Future<Output = StdResult<(), E>>,
  {
    let phase = self.prepare_commit(force_two_pc).await?;
    self.commit_phase(phase, force_two_pc, check).await
  }

  /// Resolve only transactions that are still eligible for one-phase commit.
  async fn commit_region_cnt(&self, key_ref_li: &[&[u8]]) -> KvResult<usize> {
    match self.client.region_cnt(key_ref_li) {
      Some(cnt) => Ok(cnt),
      None => boxed_fut(|| self.client.warm_region_cnt(key_ref_li)).await,
    }
  }

  /// Collects the phase-two keys, commit shape and lock bookkeeping.
  async fn prepare_commit(&mut self, force_two_pc: bool) -> KvResult<CommitPhase> {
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
    let mut key_li = self.written_key_li();
    let lock_primary = self.state.has_lock(&primary)
      && !self.state.is_flushed_key(&primary)
      && self.state.latest_buffered(&primary).is_none();
    if lock_primary {
      key_li.push(primary.clone());
    }
    if key_li.is_empty() {
      return Err(KvError::RegionError("commit without mutations"));
    }
    let flushed = self.state.is_flushed();
    let prefix_len = self.client.keyspace().prefix().len();
    let mut mutation_byte = if lock_primary {
      primary.len() + prefix_len
    } else {
      0
    };
    let mut shared_lock = self.state.held_shared_lock();
    for entry in &self.state.buffer {
      shared_lock |= entry.op == MutOp::SharedLock;
      mutation_byte += entry.key.len() + entry.value.len() + prefix_len;
    }
    let mut unmutated_lock_li = self.read_only_lock_li(lock_primary.then_some(primary.as_slice()));
    // Keep the indexed buffer intact until the last fallible PD call finishes.
    // Cancellation during either probe leaves the transaction retryable.
    let mut write_region_cnt = None;
    let mut fold_lock = false;
    if !force_two_pc
      && !flushed
      && !shared_lock
      && !self.state.forbid_one_pc
      && CommitPlan::one_pc_fits(key_li.len(), mutation_byte)
    {
      if key_li.len() == 1 && unmutated_lock_li.is_empty() {
        // A single written key without extra read-only locks always spans one region.
        write_region_cnt = Some(1);
      } else {
        let mut key_ref_li: Vec<_> = key_li.iter().map(Vec::as_slice).collect();
        write_region_cnt = Some(self.commit_region_cnt(&key_ref_li).await?);
        if write_region_cnt == Some(1) && !unmutated_lock_li.is_empty() {
          let extra: usize = unmutated_lock_li
            .iter()
            .map(|key| key.len() + prefix_len)
            .sum();
          if CommitPlan::one_pc_fits(
            key_ref_li.len() + unmutated_lock_li.len(),
            mutation_byte + extra,
          ) {
            key_ref_li.extend(unmutated_lock_li.iter().map(Vec::as_slice));
            fold_lock = self.commit_region_cnt(&key_ref_li).await? == 1;
            if fold_lock {
              mutation_byte += extra;
            }
          }
        }
      }
    }
    let mut pending = self.state.take_buffer();
    for entry in &mut pending {
      if entry.pessimistic_action.is_none() && self.state.has_lock(&entry.key) {
        entry.pessimistic_action = Some(PessimisticAction::DoPessimisticCheck);
      }
    }
    if lock_primary {
      let entry = if self.state.is_shared_lock(&primary) {
        MutationEntry::shared_lock(&primary)
      } else {
        MutationEntry::lock(&primary)
      };
      pending.push(entry.with_pessimistic_action(PessimisticAction::DoPessimisticCheck));
    }
    if fold_lock {
      for key in unmutated_lock_li.drain(..) {
        pending.push(
          MutationEntry::lock(&key).with_pessimistic_action(PessimisticAction::DoPessimisticCheck),
        );
        key_li.push(key);
      }
    }
    let total = key_li.len();
    // `PrewriteRequest::secondary_li` stores physical keys, so every entry
    // carries the API v2 keyspace prefix on the wire.
    let secondary_key_byte = key_li
      .iter()
      .filter(|key| key.as_slice() != primary.as_slice())
      .map(|key| key.len().saturating_add(prefix_len))
      .sum();
    let plan = CommitPlan::select_bounded(
      flushed,
      write_region_cnt,
      total,
      mutation_byte,
      shared_lock,
      secondary_key_byte,
    );
    let one_pc = !force_two_pc && plan.one_pc;
    // Async commit is only meaningful when there is at least one secondary
    // key. A single-key transaction has an empty secondary list, so TiKV
    // would leave an async-commit primary lock that no secondary probe can
    // ever recover; keep it on the regular 2PC path when 1PC is forbidden.
    let async_commit =
      !force_two_pc && plan.async_commit && !self.state.forbid_async_commit && total > 1;
    let secondary_li: Vec<Vec<u8>> = if async_commit {
      key_li
        .iter()
        .filter(|key| key.as_slice() != primary.as_slice())
        .cloned()
        .collect()
    } else {
      Vec::new()
    };
    // The ceiling tracks the wall clock instead of a fixed offset from
    // `start_ts`, so a transaction running longer than the offset still fits.
    let approx_now = self.approx.now_ts(Instant::now());
    let max_commit_ts = approx_now
      .max(lock_ts)
      .saturating_add(self.async_commit_offset_ms << TSO_LOGICAL_BIT);
    let min_commit_ts = if one_pc { 0 } else { lock_ts.saturating_add(1) };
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
  async fn commit_phase<E, F, Fut>(
    &mut self,
    phase: CommitPhase,
    run_check: bool,
    check: F,
  ) -> StdResult<CommitOutcome, CommitCheckErr<E>>
  where
    F: FnOnce() -> Fut,
    Fut: Future<Output = StdResult<(), E>>,
  {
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
    // A completed async prewrite can be recovered as committed even when
    // its reply is lost. Neither fast path permits rollback while in flight.
    if one_pc || async_commit {
      self.state.begin_commit_attempt();
    }
    let resp = if pending.is_empty() {
      PrewriteResp::default()
    } else {
      let start_ts = self.state.start_ts;
      let lock_ttl = self.state.lock_ttl();
      let txn_source = self.state.txn_source;
      let budget = self.budget;
      let client = &self.client;
      let request_source = &self.request_source;
      let mut guard = PendingGuard::new(&mut self.state, Rc::clone(&pending));
      let prewrite = boxed_fut(|| {
        client.prewrite(PrewriteReq {
          mutation_li: Rc::clone(&pending),
          primary: primary.clone(),
          secondary_li: secondary_li.clone(),
          start_ts,
          lock_ttl,
          txn_size: u64::try_from(total).unwrap_or(u64::MAX),
          min_commit_ts,
          try_one_pc: one_pc,
          use_async_commit: async_commit,
          max_commit_ts,
          for_update_ts,
          txn_source,
          budget,
          now: Instant::now(),
          request_source: request_source.clone(),
        })
      })
      .await;
      // The round trip finished; an explicit arm below handles every outcome.
      guard.disarm();
      drop(guard);
      match prewrite {
        Ok(resp) => resp,
        Err(err) => {
          if async_commit && commit_outcome_unknown(&err) {
            // Only the lock resolver can verify the full secondary set.
            self.state.mark_undetermined();
            self.stop_heartbeat();
            return Err(err.into());
          }
          if one_pc && commit_outcome_unknown(&err) {
            match boxed_fut(|| self.probe_primary_commit_ts(&primary, self.state.start_ts)).await {
              PrimaryProbe::Committed(commit_ts) => {
                self.state.mark_committed(commit_ts);
                self.stop_heartbeat();
                self
                  .release_unmutated_in_background(unmutated_lock_li)
                  .await;
                return Ok(CommitOutcome {
                  commit_ts,
                  kind: CommitKind::OnePc,
                });
              }
              PrimaryProbe::NotCommitted => {
                // The primary is provably not committed, so `Drop` may release
                // the prewritten locks safely.
                self.state.cancel_commit_attempt();
                self.restore_pending(pending);
                return Err(err.into());
              }
              PrimaryProbe::Unknown => {
                self.state.mark_undetermined();
                self.stop_heartbeat();
                return Err(err.into());
              }
            }
          }
          if matches!(err, KvError::Undetermined) {
            // A prewrite whose outcome is undetermined may still acquire locks
            // or have committed through 1PC; never return the transaction to
            // the active phase and let `Drop` roll it back.
            self.state.mark_undetermined();
            self.stop_heartbeat();
            return Err(err.into());
          }
          // A deterministic prewrite failure never reached phase two.
          self.state.cancel_commit_attempt();
          self.restore_pending(pending);
          return Err(err.into());
        }
      }
    };
    if resp.already_committed_ts != 0 {
      self.state.mark_committed(resp.already_committed_ts);
      self.stop_heartbeat();
      if one_pc {
        self
          .release_unmutated_in_background(unmutated_lock_li)
          .await;
      } else {
        boxed_fut(|| self.release_unmutated_lock_li(&unmutated_lock_li)).await;
      }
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
      self.state.mark_committed(resp.one_pc_commit_ts);
      self.stop_heartbeat();
      self
        .release_unmutated_in_background(unmutated_lock_li)
        .await;
      return Ok(CommitOutcome {
        commit_ts: resp.one_pc_commit_ts,
        kind: CommitKind::OnePc,
      });
    }
    // TiKV declined 1PC. Until Commit is sent, cancellation during TSO
    // acquisition must leave prewritten keys eligible for rollback.
    self.state.cancel_commit_attempt();
    // Prewrite already zeroed `min_commit_ts` when a region fell back to 2PC.
    let use_async = async_commit && resp.min_commit_ts != 0 && resp.min_commit_ts <= max_commit_ts;
    if !use_async && run_check {
      let mut check_guard = PendingGuard::new(&mut self.state, Rc::clone(&pending));
      let check_res = check().await;
      check_guard.disarm();
      drop(check_guard);
      if let Err(err) = check_res {
        self.restore_pending(pending);
        let _ = self.rollback_in_place().await;
        return Err(CommitCheckErr::Check(err));
      }
    }
    let mut commit_ts = resp.min_commit_ts;
    if !use_async {
      let client = &self.client;
      let mut guard = PendingGuard::new(&mut self.state, Rc::clone(&pending));
      let tso = boxed_fut(|| client.tso()).await;
      guard.disarm();
      drop(guard);
      commit_ts = match tso {
        Ok(ts) => {
          self.approx.observe(ts, Instant::now());
          ts
        }
        Err(err) => {
          self.restore_pending(pending);
          return Err(err.into());
        }
      };
    }
    let kind = if use_async {
      CommitKind::AsyncCommit
    } else {
      CommitKind::TwoPc
    };
    let mut commit_req = CommitReq {
      key_li,
      start_ts: self.state.start_ts,
      commit_ts,
      primary: primary.clone(),
      budget: self.budget,
      now: Instant::now(),
      request_source: self.request_source.clone(),
    };
    self.state.begin_commit_attempt();
    // Async commit probes the primary on failure so locks are never stranded.
    let commit_result = if use_async {
      spawn_commit(self.client.clone(), commit_req).await;
      None
    } else {
      let mut result = boxed_fut(|| self.client.commit(commit_req.clone())).await;
      if matches!(result, Err(KvError::CommitTsExpired)) {
        result = match boxed_fut(|| self.client.tso()).await {
          Ok(ts) => {
            self.approx.observe(ts, Instant::now());
            commit_ts = ts.max(min_commit_ts);
            commit_req.commit_ts = commit_ts;
            boxed_fut(|| self.client.commit(commit_req)).await
          }
          Err(err) => Err(err),
        };
      }
      Some(result)
    };
    let commit_resp = match commit_result {
      None => None,
      Some(Ok(resp)) => Some(resp),
      Some(Err(err)) => {
        // The commit path sends the primary region before every secondary, so a
        // secondary failure can surface after the primary is already durable.
        // Probe the primary before classifying any failure: a lost reply and a
        // secondary failure must never turn a committed decision into a
        // rollback or a client-visible replay.
        match boxed_fut(|| self.probe_primary_commit_ts(&primary, commit_ts)).await {
          PrimaryProbe::Committed(verified_ts) => {
            self.state.mark_committed(verified_ts);
            self.stop_heartbeat();
            // A prewrite that reached phase two already consumed the fused
            // one-phase path, so the read-only locks are released inline.
            boxed_fut(|| self.release_unmutated_lock_li(&unmutated_lock_li)).await;
            return Ok(CommitOutcome {
              commit_ts: verified_ts,
              kind,
            });
          }
          PrimaryProbe::NotCommitted => {
            // The primary is provably not committed, so `Drop` may release the
            // prewritten secondaries. Only a non-transport failure also proves
            // the failed request never reached phase two.
            self.state.cancel_commit_attempt();
            self.restore_pending(pending);
            if !commit_outcome_unknown(&err)
              && matches!(err, KvError::TxnNotFound | KvError::TxnLockNotFound)
            {
              let client = self.client.clone();
              let key_li = self.written_key_li();
              let start_ts = self.state.start_ts;
              let for_update_ts = self.state.for_update_ts;
              spawn_rollback(client, key_li, start_ts, for_update_ts).await;
              self.state.mark_rolled_back();
              self.state.clear_state();
            }
          }
          PrimaryProbe::Unknown => {
            // The primary may have committed; rolling back a secondary now would
            // tear a committed transaction apart.
            self.state.mark_undetermined();
            self.stop_heartbeat();
            return Err(err.into());
          }
        }
        self.stop_heartbeat();
        return Err(err.into());
      }
    };
    // The fused one-phase path returned before the phase-two commit, so this
    // branch only serves async and two-phase commits that must clean up inline.
    // A two-phase reply must carry the timestamp TiKV actually applied; a
    // success-shaped reply without it cannot prove the commit.
    let applied_commit_ts = match commit_resp {
      Some(resp) if resp.commit_ts != 0 => resp.commit_ts,
      Some(_) => {
        self.state.mark_undetermined();
        self.stop_heartbeat();
        return Err(KvError::RegionError("commit response without timestamp").into());
      }
      None => commit_ts,
    };
    self.state.mark_committed(applied_commit_ts);
    self.stop_heartbeat();
    boxed_fut(|| self.release_unmutated_lock_li(&unmutated_lock_li)).await;
    Ok(CommitOutcome {
      commit_ts: applied_commit_ts,
      kind,
    })
  }

  /// Puts a failed prewrite chunk back into the write buffer.
  fn restore_pending(&mut self, pending: Rc<Vec<MutationEntry>>) {
    restore_into(&mut self.state, pending);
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

  /// Releases read-only locks on the background group after a 1PC commit.
  ///
  /// A fused commit already answered the caller; waiting for a cross-region
  /// cleanup would add a second round trip to the fast path.
  async fn release_unmutated_in_background(&self, key_li: Vec<Vec<u8>>) {
    if key_li.is_empty() {
      return;
    }
    spawn_pessimistic_rollback(
      self.client.clone(),
      key_li,
      self.state.start_ts,
      self.state.for_update_ts,
    )
    .await;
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
        force_sync_commit: false,
        budget,
        now,
      })
    })
    .await;
    match status {
      Ok(status) if status.commit_ts != 0 => PrimaryProbe::Committed(status.commit_ts),
      Ok(status) if is_proven_rollback(&status) => PrimaryProbe::NotCommitted,
      Ok(_) => PrimaryProbe::Unknown,
      Err(_) => PrimaryProbe::Unknown,
    }
  }

  /// Rolls the transaction back and releases every lock.
  ///
  /// Read-only pessimistic locks are released through `PessimisticRollback`
  /// with the current `for_update_ts`; only written or flushed keys carry a
  /// `BatchRollback` tombstone, which keeps `RcCheckTs` reads cheap.
  pub async fn rollback(mut self) -> KvResult<()> {
    self.rollback_in_place().await
  }

  /// Rolls back while the transaction stays owned by its wrapper.
  pub async fn rollback_in_place(&mut self) -> KvResult<()> {
    if matches!(self.state.phase, TxnPhase::RolledBack) {
      return Ok(());
    }
    self.state.ensure_active()?;
    // A chunk in flight is joined first; a failure also restores its mutations
    // so the rollback covers every key it may have written.
    let _ = self.finish_flush().await;
    let written_li = self.written_key_li();
    let lock_li = self.read_only_lock_li(None);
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
    self.state.mark_rolled_back();
    self.stop_heartbeat();
    Ok(())
  }

  /// Logical keys written or flushed by the transaction, in first-seen order.
  pub(super) fn written_key_li(&self) -> Vec<Vec<u8>> {
    // Both sources are indexed and unique. Only cross-source duplicates remain.
    let mut out = self.state.flushed_key_li().to_vec();
    out.extend(
      self
        .state
        .buffer
        .iter()
        .filter(|entry| !self.state.is_flushed_key(&entry.key))
        .map(|entry| entry.key.clone()),
    );
    out
  }

  /// Held locks that carry no written mutation.
  pub(super) fn read_only_lock_li(&self, lock_primary: Option<&[u8]>) -> Vec<Vec<u8>> {
    self
      .state
      .lock_li
      .iter()
      .filter(|entry| {
        Some(entry.key.as_slice()) != lock_primary
          && self.state.latest_buffered(&entry.key).is_none()
          && !self.state.is_flushed_key(&entry.key)
      })
      .map(|entry| entry.key.clone())
      .collect()
  }
}
