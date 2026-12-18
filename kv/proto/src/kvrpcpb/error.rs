//! Key level errors and MVCC debug payloads of `kvrpcpb`.

use prost::Message;

use super::{Assertion, Op};

/// Lock held by a transaction.
#[derive(Clone, PartialEq, Message)]
pub struct LockInfo {
  /// Primary key of the lock owner.
  #[prost(bytes = "vec", tag = "1")]
  pub primary_lock: Vec<u8>,
  /// Lock start timestamp.
  #[prost(uint64, tag = "2")]
  pub lock_version: u64,
  /// Locked key.
  #[prost(bytes = "vec", tag = "3")]
  pub key: Vec<u8>,
  /// Lock time to live.
  #[prost(uint64, tag = "4")]
  pub lock_ttl: u64,
  /// Keys involved in the region.
  #[prost(uint64, tag = "5")]
  pub txn_size: u64,
  /// Lock kind.
  #[prost(enumeration = "Op", tag = "6")]
  pub lock_type: i32,
  /// For-update timestamp.
  #[prost(uint64, tag = "7")]
  pub lock_for_update_ts: u64,
  /// Whether async commit is enabled.
  #[prost(bool, tag = "8")]
  pub use_async_commit: bool,
  /// Minimum commit timestamp.
  #[prost(uint64, tag = "9")]
  pub min_commit_ts: u64,
  /// Secondary keys.
  #[prost(bytes = "vec", repeated, tag = "10")]
  pub secondary_li: Vec<Vec<u8>>,
  /// Milliseconds since the lock wait info was refreshed.
  #[prost(uint64, tag = "11")]
  pub duration_to_last_update_ms: u64,
  /// Shared locks nested in this lock.
  #[prost(message, repeated, tag = "12")]
  pub shared_lock_li: Vec<LockInfo>,
  /// Whether the transaction uses file based storage.
  #[prost(bool, tag = "100")]
  pub is_txn_file: bool,
}

/// One key level failure.
#[derive(Clone, PartialEq, Message)]
pub struct KeyError {
  /// Conflicting lock.
  #[prost(message, optional, boxed, tag = "1")]
  pub locked: Option<Box<LockInfo>>,
  /// Retryable conflict reported as a bare message.
  #[prost(string, tag = "2")]
  pub retryable: String,
  /// Abort reason reported as a bare message.
  #[prost(string, tag = "3")]
  pub abort: String,
  /// Structured write conflict.
  #[prost(message, optional, boxed, tag = "4")]
  pub conflict: Option<Box<WriteConflict>>,
  /// Key already exists.
  #[prost(message, optional, boxed, tag = "5")]
  pub already_exist: Option<Box<AlreadyExist>>,
  /// Deadlock detected.
  #[prost(message, optional, boxed, tag = "6")]
  pub deadlock: Option<Box<Deadlock>>,
  /// Commit timestamp below the minimum commit timestamp.
  #[prost(message, optional, boxed, tag = "7")]
  pub commit_ts_expired: Option<Box<CommitTsExpired>>,
  /// Transaction not found.
  #[prost(message, optional, boxed, tag = "8")]
  pub txn_not_found: Option<Box<TxnNotFound>>,
  /// Commit timestamp above the allowed limit.
  #[prost(message, optional, boxed, tag = "9")]
  pub commit_ts_too_large: Option<Box<CommitTsTooLarge>>,
  /// Assertion failed.
  #[prost(message, optional, boxed, tag = "10")]
  pub assertion_failed: Option<Box<AssertionFailed>>,
  /// Primary lock mismatch.
  #[prost(message, optional, boxed, tag = "11")]
  pub primary_mismatch: Option<Box<PrimaryMismatch>>,
  /// Txn lock not found.
  #[prost(message, optional, boxed, tag = "12")]
  pub txn_lock_not_found: Option<Box<TxnLockNotFound>>,
  /// Shared-lock upgrade lost a race.
  #[prost(message, optional, boxed, tag = "13")]
  pub lock_upgrade_conflict: Option<Box<LockUpgradeConflict>>,
  /// Shared-lock ownership was definitively lost.
  #[prost(message, optional, boxed, tag = "14")]
  pub shared_lock_lost: Option<Box<SharedLockLost>>,
  /// Extra debugging information.
  #[prost(message, optional, boxed, tag = "100")]
  pub debug_info: Option<Box<DebugInfo>>,
}

/// Write conflict reason.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum WriteConflictReason {
  /// Unspecified reason.
  Unknown = 0,
  /// Optimistic transaction conflict.
  Optimistic = 1,
  /// Pessimistic retry conflict.
  PessimisticRetry = 2,
  /// Transaction rolled itself back.
  SelfRolledBack = 3,
  /// Read committed timestamp check failed.
  RcCheckTs = 4,
  /// Lazy uniqueness check failed.
  LazyUniquenessCheck = 5,
}

/// Structured optimistic write conflict.
#[derive(Clone, PartialEq, Message)]
pub struct WriteConflict {
  /// Start timestamp of the caller.
  #[prost(uint64, tag = "1")]
  pub start_ts: u64,
  /// Commit timestamp of the conflicting version.
  #[prost(uint64, tag = "2")]
  pub conflict_ts: u64,
  /// Conflicting key.
  #[prost(bytes = "vec", tag = "3")]
  pub key: Vec<u8>,
  /// Primary key of the conflicting transaction.
  #[prost(bytes = "vec", tag = "4")]
  pub primary: Vec<u8>,
  /// Commit timestamp of the conflicting key.
  #[prost(uint64, tag = "5")]
  pub conflict_commit_ts: u64,
  /// Why the conflict happened.
  #[prost(enumeration = "WriteConflictReason", tag = "6")]
  pub reason: i32,
}

/// Shared-lock upgrade lost a race with another upgrader.
#[derive(Clone, PartialEq, Message)]
pub struct LockUpgradeConflict {
  /// Key whose upgrade failed.
  #[prost(bytes = "vec", tag = "1")]
  pub key: Vec<u8>,
  /// Start timestamp of the caller.
  #[prost(uint64, tag = "2")]
  pub start_ts: u64,
  /// Start timestamp of the transaction that won the upgrade.
  #[prost(uint64, tag = "3")]
  pub owner_start_ts: u64,
  /// Structured reason of the conflict.
  #[prost(enumeration = "LockUpgradeConflictReason", tag = "4")]
  pub reason: i32,
}

/// Why a shared-lock upgrade conflicted.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum LockUpgradeConflictReason {
  /// Unspecified reason.
  Unknown = 0,
  /// Another upgrade of the same key is already in flight.
  DuplicateInFlight = 1,
  /// Another transaction owns the upgrade owner slot.
  SecondUpgrader = 2,
}

/// Shared-lock ownership was definitively lost.
#[derive(Clone, PartialEq, Message)]
pub struct SharedLockLost {
  /// Key whose shared lock is gone.
  #[prost(bytes = "vec", tag = "1")]
  pub key: Vec<u8>,
  /// Start timestamp of the transaction that lost the lock.
  #[prost(uint64, tag = "2")]
  pub start_ts: u64,
}

/// Key that already holds a value.
#[derive(Clone, PartialEq, Message)]
pub struct AlreadyExist {
  /// Existing key.
  #[prost(bytes = "vec", tag = "1")]
  pub key: Vec<u8>,
}

/// One edge of a deadlock wait chain.
#[derive(Clone, PartialEq, Message)]
pub struct WaitForEntry {
  /// Waiting transaction.
  #[prost(uint64, tag = "1")]
  pub txn: u64,
  /// Transaction it waits for.
  #[prost(uint64, tag = "2")]
  pub wait_for_txn: u64,
  /// Hash of the awaited key.
  #[prost(uint64, tag = "3")]
  pub key_hash: u64,
  /// Key the transaction tries to lock.
  #[prost(bytes = "vec", tag = "4")]
  pub key: Vec<u8>,
  /// Resource group tag of the lock request.
  #[prost(bytes = "vec", tag = "5")]
  pub resource_group_tag: Vec<u8>,
  /// Milliseconds spent waiting.
  #[prost(uint64, tag = "6")]
  pub wait_time: u64,
}

/// Deadlock detected by the pessimistic lock manager.
#[derive(Clone, PartialEq, Message)]
pub struct Deadlock {
  /// Start timestamp of the blocked transaction.
  #[prost(uint64, tag = "1")]
  pub lock_ts: u64,
  /// Key the blocked transaction tries to lock.
  #[prost(bytes = "vec", tag = "2")]
  pub lock_key: Vec<u8>,
  /// Hash of the deadlock key.
  #[prost(uint64, tag = "3")]
  pub deadlock_key_hash: u64,
  /// Wait chain of the deadlock.
  #[prost(message, repeated, tag = "4")]
  pub wait_chain_li: Vec<WaitForEntry>,
  /// Key held by the blocking transaction.
  #[prost(bytes = "vec", tag = "5")]
  pub deadlock_key: Vec<u8>,
}

/// Commit timestamp is below the minimum commit timestamp.
#[derive(Clone, PartialEq, Message)]
pub struct CommitTsExpired {
  /// Transaction start timestamp.
  #[prost(uint64, tag = "1")]
  pub start_ts: u64,
  /// Attempted commit timestamp.
  #[prost(uint64, tag = "2")]
  pub attempted_commit_ts: u64,
  /// Target key.
  #[prost(bytes = "vec", tag = "3")]
  pub key: Vec<u8>,
  /// Minimum commit timestamp of the lock.
  #[prost(uint64, tag = "4")]
  pub min_commit_ts: u64,
}

/// Transaction was not found.
#[derive(Clone, PartialEq, Message)]
pub struct TxnNotFound {
  /// Transaction start timestamp.
  #[prost(uint64, tag = "1")]
  pub start_ts: u64,
  /// Primary key of the transaction.
  #[prost(bytes = "vec", tag = "2")]
  pub primary_key: Vec<u8>,
}

/// Commit timestamp exceeds the transaction limit.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct CommitTsTooLarge {
  /// Calculated commit timestamp.
  #[prost(uint64, tag = "1")]
  pub commit_ts: u64,
}

/// Value assertion failed.
#[derive(Clone, PartialEq, Message)]
pub struct AssertionFailed {
  /// Transaction start timestamp.
  #[prost(uint64, tag = "1")]
  pub start_ts: u64,
  /// Target key.
  #[prost(bytes = "vec", tag = "2")]
  pub key: Vec<u8>,
  /// Assertion that failed.
  #[prost(enumeration = "Assertion", tag = "3")]
  pub assertion: i32,
  /// Start timestamp of the existing version.
  #[prost(uint64, tag = "4")]
  pub existing_start_ts: u64,
  /// Commit timestamp of the existing version.
  #[prost(uint64, tag = "5")]
  pub existing_commit_ts: u64,
}

/// The checked lock is not the primary lock.
#[derive(Clone, PartialEq, Message)]
pub struct PrimaryMismatch {
  /// Found lock.
  #[prost(message, optional, tag = "1")]
  pub lock_info: Option<LockInfo>,
}

/// The lock of the transaction disappeared.
#[derive(Clone, PartialEq, Message)]
pub struct TxnLockNotFound {
  /// Target key.
  #[prost(bytes = "vec", tag = "1")]
  pub key: Vec<u8>,
}

/// MVCC state of one key.
#[derive(Clone, PartialEq, Message)]
pub struct MvccDebugInfo {
  /// Key described by the entry.
  #[prost(bytes = "vec", tag = "1")]
  pub key: Vec<u8>,
  /// MVCC versions of the key.
  #[prost(message, optional, tag = "2")]
  pub mvcc: Option<MvccInfo>,
}

/// Debug payload attached to a key error.
#[derive(Clone, PartialEq, Message)]
pub struct DebugInfo {
  /// Per-key MVCC dumps.
  #[prost(message, repeated, tag = "1")]
  pub mvcc_info_li: Vec<MvccDebugInfo>,
}

/// MVCC versions of one key.
#[derive(Clone, PartialEq, Message)]
pub struct MvccInfo {
  /// Live lock.
  #[prost(message, optional, tag = "1")]
  pub lock: Option<MvccLock>,
  /// Committed writes.
  #[prost(message, repeated, tag = "2")]
  pub write_li: Vec<MvccWrite>,
  /// Written values.
  #[prost(message, repeated, tag = "3")]
  pub value_li: Vec<MvccValue>,
}

/// A committed write record.
#[derive(Clone, PartialEq, Message)]
pub struct MvccWrite {
  /// Write kind.
  #[prost(enumeration = "Op", tag = "1")]
  pub r#type: i32,
  /// Start timestamp.
  #[prost(uint64, tag = "2")]
  pub start_ts: u64,
  /// Commit timestamp.
  #[prost(uint64, tag = "3")]
  pub commit_ts: u64,
  /// Inlined value.
  #[prost(bytes = "vec", tag = "4")]
  pub short_value: Vec<u8>,
  /// Whether an overlapped rollback was written.
  #[prost(bool, tag = "5")]
  pub has_overlapped_rollback: bool,
  /// Whether a GC fence was written.
  #[prost(bool, tag = "6")]
  pub has_gc_fence: bool,
  /// GC fence timestamp.
  #[prost(uint64, tag = "7")]
  pub gc_fence: u64,
  /// Last change timestamp.
  #[prost(uint64, tag = "8")]
  pub last_change_ts: u64,
  /// Versions since the last change.
  #[prost(uint64, tag = "9")]
  pub version_to_last_change: u64,
}

/// A stored value version.
#[derive(Clone, PartialEq, Message)]
pub struct MvccValue {
  /// Start timestamp.
  #[prost(uint64, tag = "1")]
  pub start_ts: u64,
  /// Value bytes.
  #[prost(bytes = "vec", tag = "2")]
  pub value: Vec<u8>,
}

/// A live MVCC lock.
#[derive(Clone, PartialEq, Message)]
pub struct MvccLock {
  /// Lock kind.
  #[prost(enumeration = "Op", tag = "1")]
  pub r#type: i32,
  /// Start timestamp.
  #[prost(uint64, tag = "2")]
  pub start_ts: u64,
  /// Primary key.
  #[prost(bytes = "vec", tag = "3")]
  pub primary: Vec<u8>,
  /// Inlined value.
  #[prost(bytes = "vec", tag = "4")]
  pub short_value: Vec<u8>,
  /// Lock time to live.
  #[prost(uint64, tag = "5")]
  pub ttl: u64,
  /// For-update timestamp.
  #[prost(uint64, tag = "6")]
  pub for_update_ts: u64,
  /// Keys involved in the region.
  #[prost(uint64, tag = "7")]
  pub txn_size: u64,
  /// Whether async commit is enabled.
  #[prost(bool, tag = "8")]
  pub use_async_commit: bool,
  /// Secondary keys.
  #[prost(bytes = "vec", repeated, tag = "9")]
  pub secondary_li: Vec<Vec<u8>>,
  /// Rollback timestamps.
  #[prost(uint64, repeated, tag = "10")]
  pub rollback_ts_li: Vec<u64>,
  /// Last change timestamp.
  #[prost(uint64, tag = "11")]
  pub last_change_ts: u64,
  /// Versions since the last change.
  #[prost(uint64, tag = "12")]
  pub version_to_last_change: u64,
}
