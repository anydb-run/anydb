//! Single-core lock resolver for crashed or expired Percolator transactions.
//!
//! A blocking lock is resolved through the same rounds TiDB uses:
//! `CheckTxnStatus` on the primary, `CheckSecondaryLocks` for async-commit
//! secondaries, and finally `ResolveKey` (or a transaction-wide resolve when the
//! transaction is large). An active lock is retried under the caller's
//! [`TimeoutBudget`] instead of spinning without a bound.

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{
  BoundedLru, FlowError, TSO_LOGICAL_BIT, TimeoutBudget, TimeoutKind, precheck, with_budget,
};
use anydb_kv_proto::kvrpcpb::Action;
use hio::{Either, sync::AbortToken, time::sleep};

use crate::{
  backend::{
    CheckSecondaryReq, CheckTxnStatusReq, CheckTxnStatusResp, KvClient, ResolveLockReq,
    RollbackReq, boxed_fut,
  },
  error::{KvError, KvResult, LockedKey},
};

/// Largest transaction size still resolved through a per-key `ResolveLock`.
pub const RESOLVE_LOCK_LITE_MAX_TXN_SIZE: u64 = 16;

/// Largest single backoff sleep while waiting for an active lock.
pub const MAX_LOCK_BACKOFF: Duration = Duration::from_millis(100);

/// Fixed capacity of one core-wide resolved-lock cache.
pub const RESOLVED_LOCK_CACHE_CAP: usize = 1024;

/// Largest number of status probes for one active lock before giving up.
pub const MAX_LOCK_RESOLVE_ROUND: u32 = 16;

/// Fixed capacity of one core-wide transaction status cache.
pub const TXN_STATUS_CACHE_CAP: usize = 4_096;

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

/// Fixed-capacity LRU cache of already resolved transactions.
///
/// Entries are either a confirmed terminal outcome (from a primary status
/// query) or a read-only bypass hint for an async-commit lock invisible to a
/// snapshot. A hint never decides the transaction status.
pub struct ResolvedLockCache {
  inner: BoundedLru<u64, CacheEntry>,
  /// Snapshot timestamp of the request-local read owning this cache.
  read_ts: Cell<u64>,
}

/// One entry of [`ResolvedLockCache`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CacheEntry {
  /// Terminal status confirmed through the primary lock.
  Resolved(ResolveOutcome),
  /// Async-commit lock invisible at timestamps below this commit timestamp.
  BypassHint(u64),
}

impl Default for ResolvedLockCache {
  fn default() -> Self {
    Self::new()
  }
}

impl ResolvedLockCache {
  /// Creates an empty cache with the default capacity.
  pub fn new() -> Self {
    Self::with_capacity(RESOLVED_LOCK_CACHE_CAP)
  }

  /// Creates an empty cache holding at most `capacity` transactions.
  pub fn with_capacity(capacity: usize) -> Self {
    Self {
      inner: BoundedLru::with_capacity_clamped(capacity),
      read_ts: Cell::new(0),
    }
  }

  /// Records the snapshot timestamp of the request using this cache.
  #[inline]
  pub(crate) fn set_read_ts(&self, read_ts: u64) {
    self.read_ts.set(read_ts);
  }

  /// Snapshot timestamp of the request using this cache; zero for writes.
  #[inline]
  pub(crate) fn read_ts(&self) -> u64 {
    self.read_ts.get()
  }

  /// Cached outcome of one transaction.
  #[inline]
  pub fn get(&self, start_ts: u64) -> Option<ResolveOutcome> {
    match self.inner.get(&start_ts)? {
      CacheEntry::Resolved(outcome) => Some(outcome),
      CacheEntry::BypassHint(_) => None,
    }
  }

  /// Remembers one outcome, evicting the least recently used transaction.
  #[inline]
  pub fn insert(&mut self, start_ts: u64, outcome: ResolveOutcome) {
    self.inner.insert(start_ts, CacheEntry::Resolved(outcome));
  }

  /// Records a read-only bypass hint for one async-commit transaction.
  ///
  /// The hint only feeds `Context.resolved_lock_li`; it is not a terminal
  /// commit result and must never drive `ResolveLock`.
  #[inline]
  fn insert_bypass_hint(&mut self, start_ts: u64, min_commit_ts: u64) {
    self
      .inner
      .insert(start_ts, CacheEntry::BypassHint(min_commit_ts));
  }

  /// Number of cached transactions.
  #[inline]
  pub fn len(&self) -> usize {
    self.inner.len()
  }

  /// Whether no transaction was resolved yet.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.inner.is_empty()
  }

  /// Transactions whose locks may be bypassed at `read_ts`.
  ///
  /// A write request (`read_ts == 0`) never carries resolved-lock hints: TiKV
  /// must still see every lock and a stale hint must not leak into a write.
  pub fn bypass_start_li(&self, read_ts: u64) -> Vec<u64> {
    if read_ts == 0 {
      return Vec::new();
    }
    let mut out = Vec::new();
    self.inner.for_each(|start_ts, outcome| {
      let bypass = match outcome {
        CacheEntry::Resolved(ResolveOutcome::RolledBack) => true,
        CacheEntry::Resolved(ResolveOutcome::Committed(commit_ts)) => *commit_ts > read_ts,
        CacheEntry::BypassHint(min_commit_ts) => *min_commit_ts > read_ts,
      };
      if bypass {
        out.push(*start_ts);
      }
    });
    out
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
    let mut out = Vec::new();
    self.inner.for_each(|start_ts, outcome| {
      if let CacheEntry::Resolved(ResolveOutcome::Committed(commit_ts)) = outcome
        && *commit_ts <= read_ts
      {
        out.push(*start_ts);
      }
    });
    out
  }
}

/// Cross-request cache of resolved transaction statuses, one per core.
///
/// A request-local [`ResolvedLockCache`] only carries the bypass hints of one
/// RPC and forgets every status when the RPC returns. This cache survives the
/// request and turns a dead or committed transaction into a `ResolveLock`
/// without a second `CheckTxnStatus` round trip.
pub struct TxnStatusCache {
  inner: ResolvedLockCache,
}

impl Default for TxnStatusCache {
  fn default() -> Self {
    Self::new()
  }
}

impl TxnStatusCache {
  /// Creates an empty cache with the default capacity.
  pub fn new() -> Self {
    Self {
      inner: ResolvedLockCache::with_capacity(TXN_STATUS_CACHE_CAP),
    }
  }

  /// Cached outcome of one transaction.
  #[inline]
  pub fn get(&self, start_ts: u64) -> Option<ResolveOutcome> {
    self.inner.get(start_ts)
  }

  /// Remembers one resolved transaction status.
  #[inline]
  pub fn insert(&mut self, start_ts: u64, outcome: ResolveOutcome) {
    self.inner.insert(start_ts, outcome);
  }

  /// Number of cached transactions.
  #[inline]
  pub fn len(&self) -> usize {
    self.inner.len()
  }

  /// Whether no transaction was resolved yet.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.inner.is_empty()
  }
}

/// Resolves locks against one [`KvClient`] backend.
pub struct LockResolver<B> {
  backend: B,
  cache: Rc<RefCell<ResolvedLockCache>>,
  status: Rc<RefCell<TxnStatusCache>>,
}

impl<B: KvClient> LockResolver<B> {
  /// Wraps one backend with a fresh cache.
  pub fn new(backend: B) -> Self {
    Self::with_caches(
      backend,
      Rc::new(RefCell::new(ResolvedLockCache::new())),
      Rc::new(RefCell::new(TxnStatusCache::new())),
    )
  }

  /// Wraps one backend sharing an existing cache.
  pub fn with_cache(backend: B, cache: Rc<RefCell<ResolvedLockCache>>) -> Self {
    Self {
      backend,
      cache,
      status: Rc::new(RefCell::new(TxnStatusCache::new())),
    }
  }

  /// Wraps one backend sharing both the request cache and the status cache.
  pub fn with_caches(
    backend: B,
    cache: Rc<RefCell<ResolvedLockCache>>,
    status: Rc<RefCell<TxnStatusCache>>,
  ) -> Self {
    Self {
      backend,
      cache,
      status,
    }
  }

  /// Shared resolution cache.
  #[inline]
  pub fn cache(&self) -> &Rc<RefCell<ResolvedLockCache>> {
    &self.cache
  }

  /// Shared cross-request status cache.
  #[inline]
  pub fn status_cache(&self) -> &Rc<RefCell<TxnStatusCache>> {
    &self.status
  }

  /// Resolves `lock`, backing off while the owner is still active.
  ///
  /// Returns [`KvError::Timeout`] with [`TimeoutKind::Lock`] once the budget is
  /// exhausted, so a statement never waits past its deadline for another
  /// transaction. An optional abort token cancels both the RPC and the sleep.
  pub async fn resolve(
    &self,
    lock: &LockedKey,
    budget: TimeoutBudget,
    now: Instant,
    abort: Option<&AbortToken>,
  ) -> KvResult<ResolveOutcome> {
    self.resolve_at(lock, 0, budget, now, abort).await
  }

  /// Resolves `lock` for a read at `caller_read_ts`.
  ///
  /// An async-commit lock that becomes visible only after the read timestamp
  /// is bypassed without any RPC: its write is invisible at that snapshot.
  pub async fn resolve_at(
    &self,
    lock: &LockedKey,
    caller_read_ts: u64,
    budget: TimeoutBudget,
    now: Instant,
    abort: Option<&AbortToken>,
  ) -> KvResult<ResolveOutcome> {
    let ctx = ResolveCtx {
      cache: &self.cache,
      status: &self.status,
      caller_read_ts,
      budget,
      now,
      abort,
    };
    resolve_with_cache(&self.backend, &ctx, lock).await
  }
}

/// Borrowed inputs of one lock resolution.
pub(crate) struct ResolveCtx<'a> {
  pub(crate) cache: &'a RefCell<ResolvedLockCache>,
  pub(crate) status: &'a RefCell<TxnStatusCache>,
  pub(crate) caller_read_ts: u64,
  pub(crate) budget: TimeoutBudget,
  pub(crate) now: Instant,
  pub(crate) abort: Option<&'a AbortToken>,
}

/// Resolves one blocking lock against the two caches of one client.
pub(crate) async fn resolve_with_cache<B: KvClient>(
  backend: &B,
  ctx: &ResolveCtx<'_>,
  lock: &LockedKey,
) -> KvResult<ResolveOutcome> {
  let &ResolveCtx {
    cache,
    status,
    caller_read_ts,
    budget,
    now,
    abort,
  } = ctx;
  // A shared-lock container carries no owner of its own: every nested holder is
  // a distinct transaction that must be resolved individually. Treating the
  // container as one lock would leave all real holders alive.
  if !lock.shared_lock_li.is_empty() {
    let mut outcome = ResolveOutcome::RolledBack;
    for holder in &lock.shared_lock_li {
      outcome = Box::pin(resolve_with_cache(backend, ctx, holder)).await?;
    }
    return Ok(outcome);
  }
  // An async-commit lock with `min_commit_ts > read_ts` is invisible to this
  // read: no `CheckTxnStatus` round trip is needed. Record only a bypass hint
  // for `Context.resolved_lock_li`, never a fabricated terminal commit result.
  if caller_read_ts != 0 && lock.use_async_commit && lock.min_commit_ts > caller_read_ts {
    cache
      .borrow_mut()
      .insert_bypass_hint(lock.lock_ts, lock.min_commit_ts);
    return Ok(ResolveOutcome::Committed(lock.min_commit_ts));
  }
  let cached = status
    .borrow()
    .get(lock.lock_ts)
    .or_else(|| cache.borrow().get(lock.lock_ts));
  if let Some(outcome) = cached {
    // Publish the cross-request hit as a request-local hint so the retried RPC
    // bypasses the same transaction without a second lookup.
    cache.borrow_mut().insert(lock.lock_ts, outcome);
    // A cached outcome must still clear the lock we actually hit: TiKV write
    // RPCs never bypass a lock from `Context.resolved_lock_li`, so a secondary
    // lock in another region would otherwise be retried forever.
    let commit_ts = match outcome {
      ResolveOutcome::RolledBack => 0,
      ResolveOutcome::Committed(commit_ts) => commit_ts,
    };
    resolve_key_li_with(
      backend,
      lock,
      ResolvePlan {
        use_async_commit: lock.use_async_commit,
        secondary_li: &lock.secondary_li,
        commit_ts,
        budget,
        now,
      },
      abort,
    )
    .await?;
    return Ok(outcome);
  }
  let mut last_ts = caller_read_ts;
  let mut use_async_commit = lock.use_async_commit;
  let mut secondary_li = lock.secondary_li.clone();
  let mut min_commit_ts = lock.min_commit_ts;
  // A secondary that fell back to 2PC downgrades the whole transaction, so
  // the primary is re-checked as a synchronous transaction from then on.
  let mut force_sync_commit = false;
  let mut round = 0_u32;
  loop {
    let at = Instant::now();
    precheck(budget, at, abort).map_err(flow_error)?;
    round = round.saturating_add(1);
    // A configured deadline is the real bound of an active-lock wait; the
    // probe cap only protects a budget without any deadline from spinning
    // forever on an owner that never finishes.
    if round > MAX_LOCK_RESOLVE_ROUND && budget.effective_deadline().is_none() {
      return Err(KvError::Timeout(
        budget.expired_kind_or_default(at, TimeoutKind::Lock),
      ));
    }
    // Always ask PD for a fresh physical timestamp: lock expiry is compared
    // against the current physical clock, never a reader's frozen snapshot
    // timestamp. A TSO outage must not fail the whole read: falling back to
    // the last known timestamp is conservative, because it can never make a
    // healthy lock look expired.
    if let Ok(ts) = with_budget(backend.tso(), budget, at, abort)
      .await
      .map_err(flow_error)?
    {
      last_ts = last_ts.max(ts);
    }
    let current_ts = last_ts.max(lock.lock_ts.saturating_add(1));
    let caller_start_ts = if caller_read_ts != 0 {
      caller_read_ts
    } else {
      current_ts
    };
    let resp = boxed_fut(|| {
      with_budget(
        backend.check_txn_status(CheckTxnStatusReq {
          primary: lock.primary.clone(),
          lock_ts: lock.lock_ts,
          caller_start_ts,
          current_ts,
          rollback_if_not_exist: true,
          resolving_pessimistic_lock: lock.is_pessimistic_lock(),
          verify_is_primary: true,
          force_sync_commit,
          budget,
          now: at,
        }),
        budget,
        at,
        abort,
      )
    })
    .await
    .map_err(flow_error)??;
    if let Some(primary_lock) = &resp.lock {
      // Secondaries do not store sibling keys; hydrate async-commit metadata
      // from the primary lock returned by `CheckTxnStatus`. TiKV 9 keeps a
      // non-zero TTL even for an expired async-commit lock, so hydration must
      // not be gated on `lock_ttl == 0`.
      if !force_sync_commit {
        use_async_commit |= primary_lock.use_async_commit;
        if secondary_li.is_empty() && !primary_lock.secondary_li.is_empty() {
          secondary_li = primary_lock.secondary_li.clone();
        }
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
          now: at,
        },
        abort,
      )
      .await?;
      let outcome = ResolveOutcome::Committed(resp.commit_ts);
      cache.borrow_mut().insert(lock.lock_ts, outcome);
      status.borrow_mut().insert(lock.lock_ts, outcome);
      return Ok(outcome);
    }
    // TiKV advances the primary lock's `min_commit_ts` past the caller's
    // snapshot and reports `MinCommitTsPushed` when the lock cannot block this
    // read. Bypass it immediately with a hint instead of waiting for expiry.
    if caller_read_ts != 0
      && matches!(Action::try_from(resp.action), Ok(Action::MinCommitTsPushed))
      && min_commit_ts > caller_read_ts
    {
      cache
        .borrow_mut()
        .insert_bypass_hint(lock.lock_ts, min_commit_ts);
      return Ok(ResolveOutcome::Committed(min_commit_ts));
    }
    let lock_expired = lock_expired_of(&resp, current_ts);
    // A pessimistic rollback action only clears this blocking key: the
    // transaction itself has no tombstone and may still commit, so its status
    // must not be cached.
    if matches!(
      Action::try_from(resp.action),
      Ok(Action::TtlExpirePessimisticRollback | Action::LockNotExistDoNothing)
    ) {
      boxed_fut(|| {
        with_budget(
          backend.pessimistic_rollback(RollbackReq {
            key_li: vec![lock.key.clone()],
            start_ts: lock.lock_ts,
            for_update_ts: lock.for_update_ts,
            budget,
            now: at,
          }),
          budget,
          at,
          abort,
        )
      })
      .await
      .map_err(flow_error)??;
      return Ok(ResolveOutcome::RolledBack);
    }
    // A terminal rollback must be handled before async-commit recovery:
    // secondaries of an already rolled-back transaction may still hold locks
    // and must never be probed or committed.
    // An expired async-commit primary reports `TtlExpireRollback` while its
    // secondaries still determine whether the transaction reached quorum.
    let probe_expired_async = use_async_commit
      && lock_expired
      && !secondary_li.is_empty()
      && matches!(Action::try_from(resp.action), Ok(Action::TtlExpireRollback));
    if (is_rollback_action(resp.action) || is_gone_response(&resp)) && !probe_expired_async {
      resolve_key_li_with(
        backend,
        lock,
        ResolvePlan {
          use_async_commit,
          secondary_li: &secondary_li,
          commit_ts: 0,
          budget,
          now: at,
        },
        abort,
      )
      .await?;
      let outcome = ResolveOutcome::RolledBack;
      cache.borrow_mut().insert(lock.lock_ts, outcome);
      status.borrow_mut().insert(lock.lock_ts, outcome);
      return Ok(outcome);
    }
    // Async-commit recovery runs only after the primary lock expired. Probing
    // secondaries while the owner is alive writes rollback records and aborts
    // healthy transactions.
    if !force_sync_commit && use_async_commit && lock_expired && secondary_li.is_empty() {
      // A primary-only async-commit lock has no secondaries to probe. Resolve
      // the primary with a protected rollback tombstone instead of waiting for
      // an empty secondary probe that no lock can ever satisfy.
      resolve_key_li_with(
        backend,
        lock,
        ResolvePlan {
          use_async_commit: false,
          secondary_li: &secondary_li,
          commit_ts: 0,
          budget,
          now: at,
        },
        abort,
      )
      .await?;
      let outcome = ResolveOutcome::RolledBack;
      cache.borrow_mut().insert(lock.lock_ts, outcome);
      status.borrow_mut().insert(lock.lock_ts, outcome);
      return Ok(outcome);
    }
    if !force_sync_commit && use_async_commit && lock_expired {
      let probe = boxed_fut(|| {
        with_budget(
          backend.check_secondary_lock(CheckSecondaryReq {
            key_li: secondary_li.clone(),
            start_ts: lock.lock_ts,
            budget,
            now: at,
          }),
          budget,
          at,
          abort,
        )
      })
      .await
      .map_err(flow_error)??;
      if probe.commit_ts != 0 {
        resolve_key_li_with(
          backend,
          lock,
          ResolvePlan {
            use_async_commit: true,
            secondary_li: &secondary_li,
            commit_ts: probe.commit_ts,
            budget,
            now: at,
          },
          abort,
        )
        .await?;
        let outcome = ResolveOutcome::Committed(probe.commit_ts);
        cache.borrow_mut().insert(lock.lock_ts, outcome);
        status.borrow_mut().insert(lock.lock_ts, outcome);
        return Ok(outcome);
      }
      // A secondary lock marked as synchronous proves the transaction fell
      // back to 2PC. TiKV still returns that lock, so committing it at the
      // async-commit timestamp would tear a snapshot; re-check the primary
      // with `force_sync_commit` and let the normal 2PC path decide.
      if probe
        .lock_li
        .iter()
        .any(|secondary| !secondary.use_async_commit)
      {
        force_sync_commit = true;
        use_async_commit = false;
        secondary_li.clear();
        continue;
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
            now: at,
          },
          abort,
        )
        .await?;
        let outcome = ResolveOutcome::Committed(commit_ts);
        cache.borrow_mut().insert(lock.lock_ts, outcome);
        status.borrow_mut().insert(lock.lock_ts, outcome);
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
          now: at,
        },
        abort,
      )
      .await?;
      let outcome = ResolveOutcome::RolledBack;
      cache.borrow_mut().insert(lock.lock_ts, outcome);
      status.borrow_mut().insert(lock.lock_ts, outcome);
      return Ok(outcome);
    }
    // The owner is still active. Sleep for a bounded slice of its remaining
    // lease so the next probe sees a newer status, then retry under budget.
    let wait = active_wait(&resp, budget, at);
    let Some(wait) = wait else {
      return Err(KvError::Timeout(
        budget.expired_kind_or_default(at, TimeoutKind::Lock),
      ));
    };
    match abort {
      Some(token) => match hio::select(sleep(wait), token.aborted()).await {
        Either::Left(()) => {}
        Either::Right(()) => return Err(KvError::Flow(FlowError::Canceled)),
      },
      None => sleep(wait).await,
    };
  }
}

/// Resolves every lock of one transaction.
async fn resolve_key_li_with<B: KvClient>(
  backend: &B,
  lock: &LockedKey,
  plan: ResolvePlan<'_>,
  abort: Option<&AbortToken>,
) -> KvResult<()> {
  let key_li = if plan.use_async_commit {
    if plan.secondary_li.is_empty()
      || plan.secondary_li.len() < RESOLVE_LOCK_LITE_MAX_TXN_SIZE as usize
    {
      let mut all = Vec::with_capacity(2 + plan.secondary_li.len());
      all.push(lock.primary.clone());
      all.extend(plan.secondary_li.iter().cloned());
      // Secondaries carry no sibling list, so the blocking key itself must
      // always be resolved too.
      if lock.key != lock.primary && !all.contains(&lock.key) {
        all.push(lock.key.clone());
      }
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
  boxed_fut(|| {
    with_budget(
      backend.resolve_lock(ResolveLockReq {
        primary: lock.primary.clone(),
        blocking_key: lock.key.clone(),
        key_li,
        start_ts: lock.lock_ts,
        commit_ts: plan.commit_ts,
        budget: plan.budget,
        now: plan.now,
      }),
      plan.budget,
      plan.now,
      abort,
    )
  })
  .await
  .map_err(flow_error)?
}

/// Maps the shared flow error onto the lock resolver's vocabulary.
///
/// A deadline keeps its exact [`KvError::Timeout`] kind instead of being
/// wrapped as a generic flow failure; cancellation stays a flow error.
fn flow_error(err: FlowError) -> KvError {
  match err {
    FlowError::Timeout(kind) => KvError::Timeout(kind),
    other => KvError::Flow(other),
  }
}

/// Whether one `CheckTxnStatus` response proves the transaction is gone.
///
/// TiKV 9 answers a rolled-back primary with `Action::NoAction`, `commit_ts == 0`
/// and no lock view; treating it as active would spin until the timeout.
#[inline]
fn is_gone_response(resp: &CheckTxnStatusResp) -> bool {
  resp.commit_ts == 0
    && resp.lock_ttl == 0
    && resp.lock.is_none()
    && matches!(Action::try_from(resp.action), Ok(Action::NoAction))
}

/// Whether the primary lock of one async-commit transaction already expired.
///
/// TiKV 9 does not zero `lock_ttl` on an expired async-commit lock, so expiry
/// is `lock start physical + remaining ttl < current physical`.
fn lock_expired_of(resp: &CheckTxnStatusResp, current_ts: u64) -> bool {
  let current_phys = current_ts >> TSO_LOGICAL_BIT;
  match &resp.lock {
    Some(primary_lock) => {
      let lock_phys = primary_lock.lock_ts >> TSO_LOGICAL_BIT;
      lock_phys.saturating_add(resp.lock_ttl) < current_phys
    }
    None => resp.lock_ttl == 0,
  }
}

/// Whether a `CheckTxnStatus` action means the transaction is gone.
#[inline]
pub fn is_rollback_action(action: i32) -> bool {
  matches!(
    Action::try_from(action),
    Ok(Action::TtlExpireRollback | Action::LockNotExistRollback)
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
