//! Single-core lock resolver for crashed or expired Percolator transactions.
//!
//! A blocking lock is resolved through the same rounds TiDB uses:
//! `CheckTxnStatus` on the primary, `CheckSecondaryLocks` for async-commit
//! secondaries, and finally `ResolveLock` (or `ResolveLockLite` when the
//! transaction touches few keys). An active lock is retried under the caller's
//! [`TimeoutBudget`] instead of spinning without a bound.

use std::{
  cell::RefCell,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{TimeoutBudget, TimeoutKind};
use anydb_kv_proto::kvrpcpb::Action;
use hio::time::sleep;
use ihash::{HashMap, HashMapExt};

use crate::{
  backend::{CheckSecondaryReq, CheckTxnStatusReq, CheckTxnStatusResp, KvClient, ResolveLockReq},
  error::{KvError, KvResult, LockedKey},
};

/// Largest transaction size still resolved through `ResolveLockLite`.
pub const RESOLVE_LOCK_LITE_MAX_TXN_SIZE: u64 = 16;

/// Largest single backoff sleep while waiting for an active lock.
pub const MAX_LOCK_BACKOFF: Duration = Duration::from_millis(100);

/// Result of resolving one blocking lock.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResolveOutcome {
  /// The owning transaction was rolled back and its locks are gone.
  RolledBack,
  /// The owning transaction committed at this timestamp.
  Committed(u64),
}

/// Parameters controlling lock resolution across primary and secondaries.
struct ResolvePlan<'a> {
  use_async_commit: bool,
  secondary_li: &'a [Vec<u8>],
  commit_ts: u64,
  budget: TimeoutBudget,
  now: Instant,
}

/// Cache of already resolved transactions, keyed by start timestamp.
#[derive(Debug, Default)]
pub struct ResolvedLockCache {
  outcome_map: HashMap<u64, ResolveOutcome>,
}

impl ResolvedLockCache {
  /// Creates an empty cache.
  pub fn new() -> Self {
    Self {
      outcome_map: HashMap::new(),
    }
  }

  /// Cached outcome of one transaction.
  #[inline]
  pub fn get(&self, start_ts: u64) -> Option<ResolveOutcome> {
    self.outcome_map.get(&start_ts).copied()
  }

  /// Remembers one outcome.
  #[inline]
  pub fn insert(&mut self, start_ts: u64, outcome: ResolveOutcome) {
    self.outcome_map.insert(start_ts, outcome);
  }

  /// Number of cached transactions.
  #[inline]
  pub fn len(&self) -> usize {
    self.outcome_map.len()
  }

  /// Whether no transaction was resolved yet.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.outcome_map.is_empty()
  }

  /// Transactions whose locks may be bypassed at `read_ts`.
  ///
  /// TiKV matches these against `lock.ts` (`start_ts`). A committed
  /// transaction is omitted while `commit_ts <= read_ts`, because its value is
  /// part of the snapshot and must still be read through `access_locks`; a
  /// commit after the read timestamp is invisible and may be skipped.
  pub fn bypass_start_li(&self, read_ts: u64) -> Vec<u64> {
    self
      .outcome_map
      .iter()
      .filter_map(|(start_ts, outcome)| match outcome {
        ResolveOutcome::RolledBack => Some(*start_ts),
        ResolveOutcome::Committed(commit_ts) => {
          if read_ts == 0 || *commit_ts > read_ts {
            Some(*start_ts)
          } else {
            None
          }
        }
      })
      .collect()
  }

  /// Transactions whose committed value must be read at `read_ts`.
  ///
  /// TiKV matches these against `lock.ts` (`start_ts`) and asserts
  /// `lock.min_commit_ts <= read_ts`, so only a commit visible at the read
  /// timestamp belongs here.
  pub fn access_start_li(&self, read_ts: u64) -> Vec<u64> {
    if read_ts == 0 {
      return Vec::new();
    }
    self
      .outcome_map
      .iter()
      .filter_map(|(start_ts, outcome)| match outcome {
        ResolveOutcome::Committed(commit_ts) if *commit_ts <= read_ts => Some(*start_ts),
        _ => None,
      })
      .collect()
  }
}

/// Resolves locks against one [`KvClient`] backend.
pub struct LockResolver<B> {
  backend: B,
  cache: Rc<RefCell<ResolvedLockCache>>,
}

impl<B: KvClient> LockResolver<B> {
  /// Wraps one backend with a fresh cache.
  pub fn new(backend: B) -> Self {
    Self::with_cache(backend, Rc::new(RefCell::new(ResolvedLockCache::new())))
  }

  /// Wraps one backend sharing an existing cache.
  pub fn with_cache(backend: B, cache: Rc<RefCell<ResolvedLockCache>>) -> Self {
    Self { backend, cache }
  }

  /// Shared resolution cache.
  #[inline]
  pub fn cache(&self) -> &Rc<RefCell<ResolvedLockCache>> {
    &self.cache
  }

  /// Resolves `lock`, backing off while the owner is still active.
  ///
  /// Returns [`KvError::Timeout`] with [`TimeoutKind::Lock`] once the budget is
  /// exhausted, so a statement never waits past its deadline for another
  /// transaction.
  pub async fn resolve(
    &self,
    lock: &LockedKey,
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<ResolveOutcome> {
    resolve_with_cache(&self.backend, &self.cache, lock, budget, now).await
  }
}

/// Resolves one blocking lock against a borrowed [`ResolvedLockCache`].
pub(crate) async fn resolve_with_cache<B: KvClient>(
  backend: &B,
  cache: &RefCell<ResolvedLockCache>,
  lock: &LockedKey,
  budget: TimeoutBudget,
  now: Instant,
) -> KvResult<ResolveOutcome> {
  if let Some(outcome) = cache.borrow().get(lock.lock_ts) {
    return Ok(outcome);
  }
  let caller_start_ts = match backend.tso().await {
    Ok(ts) => ts.max(lock.lock_ts.saturating_add(1)),
    Err(_) => lock.lock_ts.saturating_add(1),
  };
  let mut use_async_commit = lock.use_async_commit;
  let mut secondary_li = lock.secondary_li.clone();
  let mut min_commit_ts = lock.min_commit_ts;
  loop {
    let at = Instant::now();
    if let Some(kind) = budget.expired_kind(at) {
      return Err(KvError::Timeout(kind));
    }
    let resp = backend
      .check_txn_status(CheckTxnStatusReq {
        primary: lock.primary.clone(),
        lock_ts: lock.lock_ts,
        caller_start_ts,
        current_ts: caller_start_ts,
        rollback_if_not_exist: true,
        resolving_pessimistic_lock: lock.for_update_ts != 0,
        verify_is_primary: true,
        budget,
        now,
      })
      .await?;
    if resp.lock_ttl == 0
      && let Some(primary_lock) = &resp.lock
    {
      // Secondaries do not store sibling keys; hydrate async-commit metadata
      // from the primary lock returned by `CheckTxnStatus`.
      use_async_commit |= primary_lock.use_async_commit;
      if secondary_li.is_empty() && !primary_lock.secondary_li.is_empty() {
        secondary_li = primary_lock.secondary_li.clone();
      }
      min_commit_ts = min_commit_ts.max(primary_lock.min_commit_ts);
    }
    if resp.commit_ts != 0 {
      resolve_key_li_with(
        backend,
        lock,
        ResolvePlan {
          use_async_commit,
          secondary_li: &secondary_li,
          commit_ts: resp.commit_ts,
          budget,
          now,
        },
      )
      .await?;
      let outcome = ResolveOutcome::Committed(resp.commit_ts);
      cache.borrow_mut().insert(lock.lock_ts, outcome);
      return Ok(outcome);
    }
    // Async-commit recovery runs only after the primary lock expired
    // (`lock_ttl == 0`). Probing secondaries while the owner is alive writes
    // rollback records and aborts healthy transactions.
    if use_async_commit && !secondary_li.is_empty() && resp.lock_ttl == 0 {
      let probe = backend
        .check_secondary_lock(CheckSecondaryReq {
          key_li: secondary_li.clone(),
          start_ts: lock.lock_ts,
          budget,
          now,
        })
        .await?;
      if probe.commit_ts != 0 {
        resolve_key_li_with(
          backend,
          lock,
          ResolvePlan {
            use_async_commit: true,
            secondary_li: &secondary_li,
            commit_ts: probe.commit_ts,
            budget,
            now,
          },
        )
        .await?;
        let outcome = ResolveOutcome::Committed(probe.commit_ts);
        cache.borrow_mut().insert(lock.lock_ts, outcome);
        return Ok(outcome);
      }
      // Commit only when every secondary lock still exists; otherwise the
      // transaction never reached async-commit quorum and must be rolled
      // back.
      if probe.lock_li.len() == secondary_li.len() {
        let mut commit_ts = min_commit_ts;
        for secondary in &probe.lock_li {
          commit_ts = commit_ts.max(secondary.min_commit_ts);
        }
        commit_ts = commit_ts.max(lock.lock_ts.saturating_add(1));
        resolve_key_li_with(
          backend,
          lock,
          ResolvePlan {
            use_async_commit: true,
            secondary_li: &secondary_li,
            commit_ts,
            budget,
            now,
          },
        )
        .await?;
        let outcome = ResolveOutcome::Committed(commit_ts);
        cache.borrow_mut().insert(lock.lock_ts, outcome);
        return Ok(outcome);
      }
      resolve_key_li_with(
        backend,
        lock,
        ResolvePlan {
          use_async_commit: true,
          secondary_li: &secondary_li,
          commit_ts: 0,
          budget,
          now,
        },
      )
      .await?;
      let outcome = ResolveOutcome::RolledBack;
      cache.borrow_mut().insert(lock.lock_ts, outcome);
      return Ok(outcome);
    }
    if is_rollback_action(resp.action) {
      resolve_key_li_with(
        backend,
        lock,
        ResolvePlan {
          use_async_commit,
          secondary_li: &secondary_li,
          commit_ts: 0,
          budget,
          now,
        },
      )
      .await?;
      let outcome = ResolveOutcome::RolledBack;
      cache.borrow_mut().insert(lock.lock_ts, outcome);
      return Ok(outcome);
    }
    // The owner is still active. Sleep for a bounded slice of its remaining
    // lease so the next probe sees a newer status, then retry under budget.
    let wait = active_wait(&resp, budget, at);
    let Some(wait) = wait else {
      return Err(KvError::Timeout(budget_timeout_kind(budget)));
    };
    sleep(wait).await;
  }
}

/// Resolves every lock of one transaction.
async fn resolve_key_li_with<B: KvClient>(
  backend: &B,
  lock: &LockedKey,
  plan: ResolvePlan<'_>,
) -> KvResult<()> {
  let key_li = if plan.use_async_commit {
    if !plan.secondary_li.is_empty()
      && plan.secondary_li.len() < RESOLVE_LOCK_LITE_MAX_TXN_SIZE as usize
    {
      let mut all = Vec::with_capacity(1 + plan.secondary_li.len());
      all.push(lock.primary.clone());
      all.extend(plan.secondary_li.iter().cloned());
      all
    } else {
      Vec::new()
    }
  } else if lock.txn_size <= RESOLVE_LOCK_LITE_MAX_TXN_SIZE {
    if lock.key == lock.primary {
      vec![lock.key.clone()]
    } else {
      vec![lock.primary.clone(), lock.key.clone()]
    }
  } else {
    Vec::new()
  };
  backend
    .resolve_lock(ResolveLockReq {
      primary: lock.primary.clone(),
      key_li,
      start_ts: lock.lock_ts,
      commit_ts: plan.commit_ts,
      budget: plan.budget,
      now: plan.now,
    })
    .await
}

/// Whether a `CheckTxnStatus` action means the transaction is gone.
#[inline]
pub fn is_rollback_action(action: i32) -> bool {
  matches!(
    Action::try_from(action),
    Ok(
      Action::TtlExpireRollback
        | Action::LockNotExistRollback
        | Action::TtlExpirePessimisticRollback
        | Action::LockNotExistDoNothing
    )
  )
}

/// Bounded wait before the next probe, or `None` when the budget is spent.
fn active_wait(resp: &CheckTxnStatusResp, budget: TimeoutBudget, now: Instant) -> Option<Duration> {
  let slice = if resp.lock_ttl == 0 {
    MAX_LOCK_BACKOFF
  } else {
    Duration::from_millis(resp.lock_ttl).min(MAX_LOCK_BACKOFF)
  };
  match budget.remaining_dur(now) {
    Some(remain) if !remain.is_zero() => Some(slice.min(remain)),
    Some(_) => None,
    None => Some(slice),
  }
}

/// Deadline kind reported when a lock wait exhausts its budget.
fn budget_timeout_kind(budget: TimeoutBudget) -> TimeoutKind {
  budget
    .effective_deadline()
    .and_then(|deadline| budget.expired_kind(deadline))
    .unwrap_or(TimeoutKind::Lock)
}
