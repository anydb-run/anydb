//! TiKV read-strategy selection.
//!
//! TiKV's `endpoint.rs:660` clears `is_cache_enabled` on a `StoreBatchTask`, so
//! coprocessor cache and store batching are mutually exclusive. The strategy
//! type encodes that invariant instead of leaving it to every caller.

/// Where a read is allowed to run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ReplicaRead {
  /// Read only the leader.
  #[default]
  Leader,
  /// Read only followers.
  Follower,
  /// Read the leader or any follower.
  LeaderAndFollower,
  /// Read a learner replica.
  Learner,
}

/// A read-only timestamp hint for stale reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StaleRead {
  /// Read at the current `start_ts`.
  #[default]
  None,
  /// Read at the smallest safe timestamp of the region.
  MaxTs,
  /// Read at an explicit timestamp.
  At(u64),
}

/// How the coordinator dispatches one scan DAG to TiKV.
///
/// The coprocessor cache and `StoreBatchTask` batching are mutually exclusive
/// on the TiKV side, so the dispatch mode is one value instead of two flags
/// that could disagree.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CoprDispatch {
  /// Single unary coprocessor request per region.
  Plain,
  /// Single-region unary coprocessor with the cache enabled.
  CopCache,
  /// Batched `StoreBatchTask` dispatch.
  #[default]
  StoreBatch,
}

/// How the coordinator dispatches one scan DAG to TiKV.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReadStrategy {
  /// Dispatch mode of the scan DAG.
  pub dispatch: CoprDispatch,
  /// Replica routing.
  pub replica_read: ReplicaRead,
  /// Stale-read hint.
  pub stale_read: StaleRead,
  /// Whether the statement is read only.
  pub read_only: bool,
  /// Follower-read hedge threshold forwarded as `Context.busy_threshold_ms`.
  pub busy_threshold_ms: u64,
  /// Whether `READ COMMITTED` may use `RcCheckTs` skip-wait reads.
  pub rc_check_ts: bool,
}

impl Default for ReadStrategy {
  fn default() -> Self {
    Self {
      dispatch: CoprDispatch::StoreBatch,
      replica_read: ReplicaRead::Leader,
      stale_read: StaleRead::None,
      read_only: true,
      busy_threshold_ms: 0,
      rc_check_ts: false,
    }
  }
}

impl ReadStrategy {
  /// Single-region unary coprocessor with the cache enabled.
  pub const fn cop_cache() -> Self {
    Self {
      dispatch: CoprDispatch::CopCache,
      replica_read: ReplicaRead::Leader,
      stale_read: StaleRead::None,
      read_only: true,
      busy_threshold_ms: 0,
      rc_check_ts: false,
    }
  }

  /// Batched store tasks with no cache.
  pub const fn store_batch() -> Self {
    Self {
      dispatch: CoprDispatch::StoreBatch,
      replica_read: ReplicaRead::Leader,
      stale_read: StaleRead::None,
      read_only: true,
      busy_threshold_ms: 0,
      rc_check_ts: false,
    }
  }

  /// Enables the coprocessor cache and disables batching.
  pub const fn with_cop_cache(mut self) -> Self {
    self.dispatch = CoprDispatch::CopCache;
    self
  }

  /// Requests store batching; ignored when the cache is enabled.
  pub const fn with_store_batch(mut self, enabled: bool) -> Self {
    if !matches!(self.dispatch, CoprDispatch::CopCache) {
      self.dispatch = if enabled {
        CoprDispatch::StoreBatch
      } else {
        CoprDispatch::Plain
      };
    }
    self
  }

  /// Whether the scan DAG uses the coprocessor cache.
  #[inline]
  pub const fn is_cop_cache(&self) -> bool {
    matches!(self.dispatch, CoprDispatch::CopCache)
  }

  /// Whether the scan DAG is dispatched as batched store tasks.
  #[inline]
  pub const fn is_store_batch(&self) -> bool {
    matches!(self.dispatch, CoprDispatch::StoreBatch)
  }

  /// Sets the replica routing hint.
  pub const fn with_replica_read(mut self, replica_read: ReplicaRead) -> Self {
    self.replica_read = replica_read;
    self
  }

  /// Sets the stale-read hint.
  pub const fn with_stale_read(mut self, stale_read: StaleRead) -> Self {
    self.stale_read = stale_read;
    self
  }

  /// Marks the read as read only or part of a write or locking statement.
  ///
  /// A writing or locking statement must observe the linearizable leader
  /// timestamp, so every relaxing hint is cleared here.
  pub const fn with_read_only(mut self, read_only: bool) -> Self {
    self.read_only = read_only;
    if !read_only {
      if matches!(self.dispatch, CoprDispatch::CopCache) {
        self.dispatch = CoprDispatch::Plain;
      }
      self.replica_read = ReplicaRead::Leader;
      self.stale_read = StaleRead::None;
      self.rc_check_ts = false;
    }
    self
  }

  /// Sets the follower-read hedge threshold.
  pub const fn with_busy_threshold_ms(mut self, busy_threshold_ms: u64) -> Self {
    self.busy_threshold_ms = busy_threshold_ms;
    self
  }

  /// Enables or disables `RcCheckTs` skip-wait reads.
  pub const fn with_rc_check_ts(mut self, rc_check_ts: bool) -> Self {
    self.rc_check_ts = rc_check_ts;
    self
  }

  /// Whether the strategy satisfies every dispatch invariant.
  pub const fn is_consistent(&self) -> bool {
    self.read_only
      || (!self.is_cop_cache()
        && matches!(self.replica_read, ReplicaRead::Leader)
        && matches!(self.stale_read, StaleRead::None)
        && !self.rc_check_ts)
  }
}
