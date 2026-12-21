//! Pessimistic lock acquisition, waiting and lock-only rollback.

use std::{mem::take, time::Instant};

use anydb_base::{
  AbortableBackoff, Error, ExpBackoff, TSO_LOGICAL_BIT, TimeoutBudget, TimeoutKind,
};
use anydb_grpc::sched::BACKGROUND_GROUP;
use hio::{sync::AbortSource, try_spawn_local_in};
use ihash::{HashMap, HashMapExt};

use super::{MAX_WAIT_PER_ATTEMPT_MS, TiKvTxn};
use crate::{
  backend::{ForceLockResult, KvClient, PessimisticReq, PessimisticResp, RollbackReq},
  error::{KvError, KvResult},
};

/// Maximum wait rounds of one pessimistic lock request.
///
/// Every round is at most [`MAX_WAIT_PER_ATTEMPT_MS`], but a request without a
/// deadline would otherwise retry a hot lock forever.
const MAX_LOCK_ROUND: u32 = 64;

/// Releases the keys of one in-flight lock request if it is cancelled.
///
/// The transaction records a key as locked only after the whole request
/// returns. Without this guard a future dropped mid-request would leak every
/// lock the backend already acquired. Only keys this transaction did not hold
/// before are listed, so cancelling never releases an earlier statement's lock.
struct LockCancelGuard<C: KvClient> {
  client: C,
  key_li: Vec<Vec<u8>>,
  start_ts: u64,
  for_update_ts: u64,
  armed: bool,
}

impl<C: KvClient> LockCancelGuard<C> {
  /// Arms cleanup for one request.
  fn new(client: C, key_li: Vec<Vec<u8>>, start_ts: u64, for_update_ts: u64) -> Self {
    Self {
      client,
      key_li,
      start_ts,
      for_update_ts,
      armed: true,
    }
  }

  /// Transfers lock ownership to the transaction state.
  fn disarm(&mut self) {
    self.armed = false;
  }
}

impl<C: KvClient> Drop for LockCancelGuard<C> {
  fn drop(&mut self) {
    if !self.armed {
      return;
    }
    let client = self.client.clone();
    let key_li = take(&mut self.key_li);
    if key_li.is_empty() {
      return;
    }
    let start_ts = self.start_ts;
    let for_update_ts = self.for_update_ts;
    let _task = try_spawn_local_in(BACKGROUND_GROUP, async move {
      let _ = client
        .pessimistic_rollback(RollbackReq {
          key_li,
          start_ts,
          for_update_ts,
          budget: TimeoutBudget::empty(),
          now: Instant::now(),
        })
        .await;
    });
  }
}

impl<C: KvClient + Clone + 'static> TiKvTxn<C> {
  /// Acquires pessimistic locks with the bounded `wait_timeout` retry loop.
  pub async fn lock(&mut self, key_li: &[Vec<u8>], nowait: bool) -> KvResult<()> {
    let _ = self.lock_inner(key_li, nowait, false, false).await?;
    Ok(())
  }

  /// Requests shared pessimistic locks from a backend that supports them.
  ///
  /// Shared locks coexist with other shared locks and exclude exclusive ones,
  /// which implements `FOR KEY SHARE` foreign-key protection.
  pub async fn lock_shared(&mut self, key_li: &[Vec<u8>], nowait: bool) -> KvResult<()> {
    let _ = self.lock_inner(key_li, nowait, false, true).await?;
    Ok(())
  }

  /// Acquires pessimistic locks and returns the existing storage value for every key.
  ///
  /// `is_shared` selects a shared lock, which coexists with other shared
  /// holders and excludes exclusive writers.
  pub async fn lock_and_fetch_li(
    &mut self,
    key_li: &[Vec<u8>],
    nowait: bool,
    is_shared: bool,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.lock_inner(key_li, nowait, true, is_shared).await
  }

  async fn lock_inner(
    &mut self,
    key_li: &[Vec<u8>],
    nowait: bool,
    return_all: bool,
    is_shared: bool,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.assert_keyspace(self.client.keyspace().id())?;
    if key_li.is_empty() {
      return Ok(Vec::new());
    }
    let primary = self
      .state
      .primary
      .clone()
      .ok_or(KvError::RegionError("pessimistic lock without primary"))?;
    let first_lock = self.state.lock_li.is_empty();
    // A reentrant key still reaches the backend so a server-side lock loss is
    // detected, but every key this transaction already holds, including a
    // shared lock being upgraded to exclusive, is excluded from cancellation
    // cleanup: `PessimisticRollback` would otherwise delete the outer shared
    // lock completely because TiKV cannot downgrade it back to shared.
    let new_mask: Vec<bool> = key_li.iter().map(|key| !self.state.has_lock(key)).collect();
    let request_key_li: Vec<Vec<u8>> = key_li
      .iter()
      .zip(&new_mask)
      .filter(|(_, keep)| **keep)
      .map(|(key, _)| key.clone())
      .collect();
    // Keys the backend must not register for rollback if this request fails.
    let held_key_li: Vec<Vec<u8>> = key_li
      .iter()
      .zip(&new_mask)
      .filter(|(_, keep)| !**keep)
      .map(|(key, _)| key.clone())
      .collect();
    let mut conflict_retry = 0_u32;
    let mut round = 0_u32;
    // A conflicting lock wakes through a jittered exponential backoff that is
    // clamped to the statement budget instead of a fixed one-millisecond sleep.
    let abort = AbortSource::new();
    let abort_token = abort.token();
    let mut backoff = AbortableBackoff::new(ExpBackoff::cas(), self.budget, &abort_token);
    loop {
      round = round.saturating_add(1);
      if round > MAX_LOCK_ROUND {
        return Err(KvError::Timeout(TimeoutKind::Lock));
      }
      let now = Instant::now();
      if let Some(kind) = self.budget.expired_kind(now) {
        return Err(KvError::Timeout(kind));
      }
      let remaining = self.budget.remaining_ms(now);
      let cap = remaining.map_or(MAX_WAIT_PER_ATTEMPT_MS, |ms| {
        ms.min(MAX_WAIT_PER_ATTEMPT_MS)
      });
      let wait_timeout = if nowait || remaining == Some(0) {
        -1
      } else {
        i64::try_from(cap).unwrap_or(1_000)
      };
      // TiKV permits force-lock wake-up only for one exclusive key.
      let force_single = !is_shared && key_li.len() == 1;
      let req = PessimisticReq {
        key_li: key_li.to_vec(),
        held_key_li: held_key_li.clone(),
        primary: primary.clone(),
        start_ts: self.state.start_ts,
        lock_ttl: self.state.lock_ttl(),
        for_update_ts: self.state.for_update_ts,
        wait_timeout,
        force_single,
        // A single-key probe returns its value so the caller can reuse it;
        // a batch only needs values when it asked for all of them.
        return_value: return_all || force_single,
        first_lock,
        is_shared,
        budget: self.budget,
        now,
        request_source: self.request_source.clone(),
      };
      let mut cancel_guard = LockCancelGuard::new(
        self.client.clone(),
        request_key_li.clone(),
        self.state.start_ts,
        self.state.for_update_ts,
      );
      let now_phys = (self.approx.now_ts(now) >> TSO_LOGICAL_BIT)
        .max(self.state.for_update_ts >> TSO_LOGICAL_BIT);
      let lock_result = self.client.pessimistic_lock_at(req, now_phys).await;
      if cancel_guard_disarmable(&lock_result) {
        cancel_guard.disarm();
      }
      match lock_result {
        Ok(resp) => {
          if !resp.force_li.is_empty() {
            for force in &resp.force_li {
              self.state.for_update_ts = self.state.for_update_ts.max(force.conflict_ts);
            }
            self.remember_lock(key_li, is_shared);
            self.start_heartbeat();
            return Ok(if return_all {
              force_value_for_li(key_li, &resp.force_li, &resp.value_li)
            } else {
              Vec::new()
            });
          }
          if resp.conflict_li.is_empty() {
            self.remember_lock(key_li, is_shared);
            self.start_heartbeat();
            return Ok(if return_all {
              resp.value_li
            } else {
              Vec::new()
            });
          }
          if nowait {
            // `NOWAIT` / `SKIP LOCKED` probe one key and never release locks
            // that other statements of this transaction already hold.
            return Err(KvError::KeyLocked(Box::new(resp.conflict_li[0].clone())));
          }
          if let Some(kind) = self.budget.expired_kind(Instant::now()) {
            return Err(KvError::Timeout(kind));
          }
        }
        Err(KvError::KeyLocked(locked)) => {
          if nowait {
            // A failed no-wait probe leaves existing locks untouched.
            return Err(KvError::KeyLocked(locked));
          }
          if let Some(kind) = self.budget.expired_kind(Instant::now()) {
            return Err(KvError::Timeout(kind));
          }
        }
        Err(KvError::Conflict) if conflict_retry < 64 => {
          if let Some(kind) = self.budget.expired_kind(Instant::now()) {
            return Err(KvError::Timeout(kind));
          }
          conflict_retry += 1;
          match self.client.tso().await {
            Ok(ts) => {
              self.approx.observe(ts, Instant::now());
              // Keep `for_update_ts` monotonic even if a stale timestamp arrives.
              self.state.for_update_ts = self.state.for_update_ts.max(ts);
            }
            Err(err) => {
              return Err(err);
            }
          }
        }
        // A structured conflict already carries the newer commit timestamp:
        // advance `for_update_ts` and retry without a TSO or a blind backoff.
        // A timestamp that is not ahead of `for_update_ts` cannot make
        // progress, so it stops instead of being replayed.
        Err(KvError::WriteConflict { conflict_ts })
          if conflict_retry < 64 && conflict_ts > self.state.for_update_ts =>
        {
          if let Some(kind) = self.budget.expired_kind(Instant::now()) {
            return Err(KvError::Timeout(kind));
          }
          conflict_retry += 1;
          self.approx.observe(conflict_ts, Instant::now());
          self.state.for_update_ts = self.state.for_update_ts.max(conflict_ts);
          continue;
        }
        Err(err @ (KvError::Deadlock | KvError::Timeout(_))) => {
          return Err(err);
        }
        Err(err) => {
          return Err(err);
        }
      }
      backoff.wait().await.map_err(|err| match err {
        Error::Timeout(kind) => KvError::Timeout(kind),
        other => KvError::Base(other),
      })?;
    }
  }

  /// Releases a subset of held pessimistic locks.
  ///
  /// `ROLLBACK TO SAVEPOINT` uses this to drop only the locks acquired inside
  /// the subtransaction while keeping outer locks alive.
  pub async fn pessimistic_rollback(&mut self, key_li: &[Vec<u8>]) -> KvResult<()> {
    self.assert_keyspace(self.client.keyspace().id())?;
    if key_li.is_empty() {
      return Ok(());
    }
    self
      .client
      .pessimistic_rollback(RollbackReq {
        key_li: key_li.to_vec(),
        start_ts: self.state.start_ts,
        for_update_ts: self.state.for_update_ts,
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await?;
    self.state.forget_lock_li(key_li);
    self.sync_primary();
    Ok(())
  }

  /// Records successfully acquired locks.
  fn remember_lock(&mut self, key_li: &[Vec<u8>], shared: bool) {
    self.state.remember_lock_li(key_li, shared);
  }
}

/// Maps force-locked values back into `key_li` request order.
///
/// One hash index replaces the linear per-key scan, so the mapping costs
/// `O(N + M)` instead of `O(N * M)`.
fn force_value_for_li(
  key_li: &[Vec<u8>],
  force_li: &[ForceLockResult],
  fallback_li: &[Option<Vec<u8>>],
) -> Vec<Option<Vec<u8>>> {
  let mut index_map: HashMap<&[u8], &ForceLockResult> = HashMap::new();
  for entry in force_li {
    index_map.insert(entry.key.as_slice(), entry);
  }
  key_li
    .iter()
    .enumerate()
    .map(|(idx, key)| match index_map.get(key.as_slice()) {
      Some(entry) => entry.value.clone(),
      None => fallback_li.get(idx).cloned().flatten(),
    })
    .collect()
}

/// Whether the lock outcome proves no lock was left unrecorded.
fn cancel_guard_disarmable(result: &KvResult<PessimisticResp>) -> bool {
  matches!(
    result,
    Ok(_)
      | Err(
        KvError::KeyLocked(_)
          | KvError::WriteConflict { .. }
          | KvError::Deadlock
          | KvError::AlreadyExist
      )
  )
}
