//! Value types shared across KV, transaction, CDC, and usage traits.

use hlc_clock::HlcTs;

/// Bounded half-open key range `[start, end)` for forward or reverse scans.
///
/// An empty `end` slice denotes an unbounded upper limit.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyRange {
  /// Inclusive lower bound (or start of scan window).
  pub start: Vec<u8>,
  /// Exclusive upper bound; empty means unbounded.
  pub end: Vec<u8>,
  /// When `true`, returns pairs in descending key order.
  pub reverse: bool,
  /// Maximum number of pairs to return.
  pub limit: usize,
}

impl KeyRange {
  /// Creates a forward bounded scan range.
  pub fn forward(start: impl Into<Vec<u8>>, end: impl Into<Vec<u8>>, limit: usize) -> Self {
    Self {
      start: start.into(),
      end: end.into(),
      reverse: false,
      limit,
    }
  }

  /// Creates a reverse bounded scan range.
  pub fn reverse(start: impl Into<Vec<u8>>, end: impl Into<Vec<u8>>, limit: usize) -> Self {
    Self {
      start: start.into(),
      end: end.into(),
      reverse: true,
      limit,
    }
  }
}

/// Owned key/value pair returned by scans.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KvPair {
  /// Raw encoded key bytes.
  pub key: Vec<u8>,
  /// Raw value bytes.
  pub val: Vec<u8>,
}

/// Single key mutation payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WriteOp {
  /// Inserts or overwrites a key with value bytes.
  Put(Vec<u8>),
  /// Deletes a key (tombstone in MVCC history).
  Delete,
}

/// Precondition checked atomically before applying a write.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum WriteCond {
  /// Apply unconditionally (subject to MVCC conflict check inside a txn).
  #[default]
  None,
  /// Fail with `KvErr::AlreadyExists` if the key already has a live value.
  IfAbsent,
  /// Fail with `KvErr::KeyNotFound` if the key does not have a live value.
  IfPresent,
  /// Fail with `KvErr::StaleEpoch` if the shard epoch is strictly below `0`.
  EpochAtLeast(u64),
}

/// Lock strength requested by [`crate::KvTxn::lock_keys`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockMode {
  /// Exclusive lock blocking concurrent shared and exclusive locks and writes.
  Exclusive,
  /// Shared lock allowing concurrent shared locks while blocking exclusive locks and writes.
  Shared,
}

/// Contention policy for [`crate::KvTxn::lock_keys`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockWaitPolicy {
  /// Wait until conflicting locks clear or `deadline` expires.
  Block,
  /// Fail immediately with `KvErr::KeyLocked` if any key has a conflicting lock.
  NoWait,
}

/// One conditional write entry in a batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WriteItem {
  /// Target key bytes.
  pub key: Vec<u8>,
  /// Put or delete mutation.
  pub op: WriteOp,
  /// Optional precondition protecting against overwrite or stale routing.
  pub cond: WriteCond,
}

/// Commit execution path chosen for a transaction write set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommitMode {
  /// Fast path: all writes land in a single shard without cross-shard 2PC.
  SingleShard,
  /// On-demand two-phase commit spanning multiple shards.
  CrossShard2pc,
}

/// Result returned when a transaction commits successfully.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommitRes {
  /// Authoritative HLC commit timestamp assigned to all writes.
  pub commit_ts: HlcTs,
  /// Execution path taken by the commit.
  pub mode: CommitMode,
}

/// Change-data-capture operation kind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CdcOp {
  /// Key inserted or updated.
  Put,
  /// Key deleted.
  Delete,
}

/// Single committed change emitted by [`crate::CdcSource`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcEvent {
  /// Commit timestamp of the transaction that produced this change.
  pub commit_ts: HlcTs,
  /// Operation kind.
  pub op: CdcOp,
  /// Changed key bytes.
  pub key: Vec<u8>,
  /// New value bytes for `Put`, or `None` for `Delete`.
  pub val: Option<Vec<u8>>,
}

/// Aggregated tenant resource usage snapshot pushed to [`crate::UsageSink`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct TenantUsage {
  /// Tenant identifier.
  pub tenant_id: u64,
  /// Logical bytes read during the reporting interval.
  pub read_byte: u64,
  /// Logical bytes written during the reporting interval.
  pub write_byte: u64,
  /// Number of key/value operations served.
  pub op_count: u64,
}
