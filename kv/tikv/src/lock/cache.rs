//! Bounded LRU caches for resolved locks and transaction statuses.

use std::cell::Cell;

use anydb_base::BoundedLru;

use super::ResolveOutcome;

/// Fixed capacity of one core-wide resolved-lock cache.
pub const RESOLVED_LOCK_CACHE_CAP: usize = 1024;

/// Fixed capacity of one core-wide transaction status cache.
pub const TXN_STATUS_CACHE_CAP: usize = 4_096;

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
  pub(super) fn insert_bypass_hint(&mut self, start_ts: u64, min_commit_ts: u64) {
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
