//! Transactional request and response messages of `kvrpcpb`.

use prost::Message;

use super::{
  Action, Assertion, AssertionLevel, CommitRole, Context, Op, PessimisticAction,
  PessimisticLockKeyResultType, WakeUpMode,
  error::{KeyError, LockInfo},
  stat::ExecDetailsV2,
};
use crate::errorpb;

/// Read one key at a snapshot.
#[derive(Clone, PartialEq, Message)]
pub struct GetRequest {
  /// Routing context.
  #[prost(message, optional, tag = "1")]
  pub context: Option<Context>,
  /// Key to read.
  #[prost(bytes = "vec", tag = "2")]
  pub key: Vec<u8>,
  /// Snapshot timestamp.
  #[prost(uint64, tag = "3")]
  pub version: u64,
}

/// Result of [`GetRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct GetResponse {
  /// Region error.
  #[prost(message, optional, boxed, tag = "1")]
  pub region_error: Option<Box<errorpb::Error>>,
  /// Key level error.
  #[prost(message, optional, boxed, tag = "2")]
  pub error: Option<Box<KeyError>>,
  /// Value bytes.
  #[prost(bytes = "vec", tag = "3")]
  pub value: Vec<u8>,
  /// Whether the key is absent.
  #[prost(bool, tag = "4")]
  pub not_found: bool,
  /// Execution details.
  #[prost(message, optional, boxed, tag = "6")]
  pub exec_detail_v2: Option<Box<ExecDetailsV2>>,
}

/// Scan a key range at a snapshot.
#[derive(Clone, PartialEq, Message)]
pub struct ScanRequest {
  /// Routing context.
  #[prost(message, optional, tag = "1")]
  pub context: Option<Context>,
  /// Inclusive start key.
  #[prost(bytes = "vec", tag = "2")]
  pub start_key: Vec<u8>,
  /// Maximum number of pairs.
  #[prost(uint32, tag = "3")]
  pub limit: u32,
  /// Snapshot timestamp.
  #[prost(uint64, tag = "4")]
  pub version: u64,
  /// Return keys without values.
  #[prost(bool, tag = "5")]
  pub key_only: bool,
  /// Scan backwards.
  #[prost(bool, tag = "6")]
  pub reverse: bool,
  /// Exclusive bound; the scan range flips for a reverse scan.
  #[prost(bytes = "vec", tag = "7")]
  pub end_key: Vec<u8>,
  /// Skip this many minus one keys after each result.
  #[prost(uint32, tag = "8")]
  pub sample_step: u32,
}

/// Result of [`ScanRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct ScanResponse {
  /// Region error.
  #[prost(message, optional, boxed, tag = "1")]
  pub region_error: Option<Box<errorpb::Error>>,
  /// Scanned pairs.
  #[prost(message, repeated, tag = "2")]
  pub pair_li: Vec<KvPair>,
  /// Key level error covering the whole scan.
  #[prost(message, optional, boxed, tag = "3")]
  pub error: Option<Box<KeyError>>,
}

/// One mutation in a write batch.
#[derive(Clone, PartialEq, Message)]
pub struct Mutation {
  /// Mutation kind.
  #[prost(enumeration = "Op", tag = "1")]
  pub op: i32,
  /// Target key.
  #[prost(bytes = "vec", tag = "2")]
  pub key: Vec<u8>,
  /// Value for a put.
  #[prost(bytes = "vec", tag = "3")]
  pub value: Vec<u8>,
  /// Value assertion.
  #[prost(enumeration = "Assertion", tag = "4")]
  pub assertion: i32,
}

/// First phase of a two-phase commit.
#[derive(Clone, PartialEq, Message)]
pub struct PrewriteRequest {
  /// Routing context.
  #[prost(message, optional, tag = "1")]
  pub context: Option<Context>,
  /// Mutations to lock.
  #[prost(message, repeated, tag = "2")]
  pub mutation_li: Vec<Mutation>,
  /// Primary key of the transaction.
  #[prost(bytes = "vec", tag = "3")]
  pub primary_lock: Vec<u8>,
  /// Transaction start timestamp.
  #[prost(uint64, tag = "4")]
  pub start_version: u64,
  /// Lock time to live.
  #[prost(uint64, tag = "5")]
  pub lock_ttl: u64,
  /// Skip constraint checks.
  #[prost(bool, tag = "6")]
  pub skip_constraint_check: bool,
  /// Per-key pessimistic actions.
  #[prost(enumeration = "PessimisticAction", repeated, tag = "7")]
  pub pessimistic_action_li: Vec<i32>,
  /// Keys involved in the region.
  #[prost(uint64, tag = "8")]
  pub txn_size: u64,
  /// For-update timestamp of a pessimistic transaction.
  #[prost(uint64, tag = "9")]
  pub for_update_ts: u64,
  /// Minimum commit timestamp for a large transaction.
  #[prost(uint64, tag = "10")]
  pub min_commit_ts: u64,
  /// Enable async commit.
  #[prost(bool, tag = "11")]
  pub use_async_commit: bool,
  /// Secondary keys of an async commit transaction.
  #[prost(bytes = "vec", repeated, tag = "12")]
  pub secondary_li: Vec<Vec<u8>>,
  /// Try one-phase commit.
  #[prost(bool, tag = "13")]
  pub try_one_pc: bool,
  /// Upper bound of the commit timestamp.
  #[prost(uint64, tag = "14")]
  pub max_commit_ts: u64,
  /// Assertion enforcement level.
  #[prost(enumeration = "AssertionLevel", tag = "15")]
  pub assertion_level: i32,
  /// Per-key for-update timestamp constraints.
  #[prost(message, repeated, tag = "16")]
  pub for_update_ts_constraint_li: Vec<ForUpdateTsConstraint>,
}

/// Expected for-update timestamp of one prewritten key.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct ForUpdateTsConstraint {
  /// Index into the mutation list.
  #[prost(uint32, tag = "1")]
  pub index: u32,
  /// Expected for-update timestamp.
  #[prost(uint64, tag = "2")]
  pub expected_for_update_ts: u64,
}

/// Result of [`PrewriteRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct PrewriteResponse {
  /// Region error.
  #[prost(message, optional, boxed, tag = "1")]
  pub region_error: Option<Box<errorpb::Error>>,
  /// Per-key errors.
  #[prost(message, repeated, tag = "2")]
  pub error_li: Vec<KeyError>,
  /// Ready minimum commit timestamp.
  #[prost(uint64, tag = "3")]
  pub min_commit_ts: u64,
  /// Commit timestamp when 1PC succeeded.
  #[prost(uint64, tag = "4")]
  pub one_pc_commit_ts: u64,
  /// Execution details.
  #[prost(message, optional, boxed, tag = "5")]
  pub exec_detail_v2: Option<Box<ExecDetailsV2>>,
}

/// Lock a set of keys before writing them.
#[derive(Clone, PartialEq, Message)]
pub struct PessimisticLockRequest {
  /// Routing context.
  #[prost(message, optional, tag = "1")]
  pub context: Option<Context>,
  /// Mutations whose op is [`Op::PessimisticLock`].
  #[prost(message, repeated, tag = "2")]
  pub mutation_li: Vec<Mutation>,
  /// Primary key of the transaction.
  #[prost(bytes = "vec", tag = "3")]
  pub primary_lock: Vec<u8>,
  /// Transaction start timestamp.
  #[prost(uint64, tag = "4")]
  pub start_version: u64,
  /// Lock time to live.
  #[prost(uint64, tag = "5")]
  pub lock_ttl: u64,
  /// For-update timestamp of the statement.
  #[prost(uint64, tag = "6")]
  pub for_update_ts: u64,
  /// Whether this is the first lock request of the transaction.
  #[prost(bool, tag = "7")]
  pub is_first_lock: bool,
  /// Milliseconds to wait for a conflicting lock.
  #[prost(int64, tag = "8")]
  pub wait_timeout: i64,
  /// Return the current values.
  #[prost(bool, tag = "10")]
  pub return_value: bool,
  /// Minimum commit timestamp for a large transaction.
  #[prost(uint64, tag = "11")]
  pub min_commit_ts: u64,
  /// Report whether each key exists.
  #[prost(bool, tag = "12")]
  pub check_existence: bool,
  /// Lock only keys that already exist.
  #[prost(bool, tag = "13")]
  pub lock_only_if_exists: bool,
  /// Behaviour after waking up from a lock wait.
  #[prost(enumeration = "WakeUpMode", tag = "14")]
  pub wake_up_mode: i32,
}

/// Result of one key in [`PessimisticLockResponse`].
#[derive(Clone, PartialEq, Message)]
pub struct PessimisticLockKeyResult {
  /// Result kind.
  #[prost(enumeration = "PessimisticLockKeyResultType", tag = "1")]
  pub r#type: i32,
  /// Current value.
  #[prost(bytes = "vec", tag = "2")]
  pub value: Vec<u8>,
  /// Whether the key exists.
  #[prost(bool, tag = "3")]
  pub existence: bool,
  /// Commit timestamp of the conflicting version.
  #[prost(uint64, tag = "4")]
  pub locked_with_conflict_ts: u64,
  /// Hint that lock resolution is unnecessary.
  #[prost(bool, tag = "11")]
  pub skip_resolving_lock: bool,
}

/// Result of [`PessimisticLockRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct PessimisticLockResponse {
  /// Region error.
  #[prost(message, optional, boxed, tag = "1")]
  pub region_error: Option<Box<errorpb::Error>>,
  /// Per-key errors.
  #[prost(message, repeated, tag = "2")]
  pub error_li: Vec<KeyError>,
  /// Returned values.
  #[prost(bytes = "vec", repeated, tag = "5")]
  pub value_li: Vec<Vec<u8>>,
  /// Whether each returned value corresponds to an existing key.
  #[prost(bool, repeated, tag = "6")]
  pub not_found_li: Vec<bool>,
  /// Execution details.
  #[prost(message, optional, boxed, tag = "7")]
  pub exec_detail_v2: Option<Box<ExecDetailsV2>>,
  /// Per-key results in force-lock mode.
  #[prost(message, repeated, tag = "8")]
  pub result_li: Vec<PessimisticLockKeyResult>,
}

/// Unlock keys acquired by a pessimistic lock.
#[derive(Clone, PartialEq, Message)]
pub struct PessimisticRollbackRequest {
  /// Routing context.
  #[prost(message, optional, tag = "1")]
  pub context: Option<Context>,
  /// Transaction start timestamp.
  #[prost(uint64, tag = "2")]
  pub start_version: u64,
  /// For-update timestamp to roll back.
  #[prost(uint64, tag = "3")]
  pub for_update_ts: u64,
  /// Keys to unlock.
  #[prost(bytes = "vec", repeated, tag = "4")]
  pub key_li: Vec<Vec<u8>>,
}

/// Result of [`PessimisticRollbackRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct PessimisticRollbackResponse {
  /// Region error.
  #[prost(message, optional, boxed, tag = "1")]
  pub region_error: Option<Box<errorpb::Error>>,
  /// Per-key errors.
  #[prost(message, repeated, tag = "2")]
  pub error_li: Vec<KeyError>,
  /// Execution details.
  #[prost(message, optional, boxed, tag = "3")]
  pub exec_detail_v2: Option<Box<ExecDetailsV2>>,
}

/// Refresh the TTL of a large transaction.
#[derive(Clone, PartialEq, Message)]
pub struct TxnHeartBeatRequest {
  /// Routing context.
  #[prost(message, optional, tag = "1")]
  pub context: Option<Context>,
  /// Primary lock key.
  #[prost(bytes = "vec", tag = "2")]
  pub primary_lock: Vec<u8>,
  /// Transaction start timestamp.
  #[prost(uint64, tag = "3")]
  pub start_version: u64,
  /// Advised lock TTL.
  #[prost(uint64, tag = "4")]
  pub advise_lock_ttl: u64,
  /// Optional minimum commit timestamp.
  #[prost(uint64, tag = "5")]
  pub min_commit_ts: u64,
  /// Whether the transaction uses file based storage.
  #[prost(bool, tag = "100")]
  pub is_txn_file: bool,
}

/// Result of [`TxnHeartBeatRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct TxnHeartBeatResponse {
  /// Region error.
  #[prost(message, optional, boxed, tag = "1")]
  pub region_error: Option<Box<errorpb::Error>>,
  /// Key level error.
  #[prost(message, optional, boxed, tag = "2")]
  pub error: Option<Box<KeyError>>,
  /// TTL actually stored.
  #[prost(uint64, tag = "3")]
  pub lock_ttl: u64,
  /// Execution details.
  #[prost(message, optional, boxed, tag = "4")]
  pub exec_detail_v2: Option<Box<ExecDetailsV2>>,
}

/// Ask the server to resolve a transaction's status.
#[derive(Clone, PartialEq, Message)]
pub struct CheckTxnStatusRequest {
  /// Routing context.
  #[prost(message, optional, tag = "1")]
  pub context: Option<Context>,
  /// Primary key of the transaction.
  #[prost(bytes = "vec", tag = "2")]
  pub primary_key: Vec<u8>,
  /// Transaction start timestamp.
  #[prost(uint64, tag = "3")]
  pub lock_ts: u64,
  /// Start timestamp of the caller.
  #[prost(uint64, tag = "4")]
  pub caller_start_ts: u64,
  /// Current wall clock in physical time.
  #[prost(uint64, tag = "5")]
  pub current_ts: u64,
  /// Write a rollback tombstone when the lock is missing.
  #[prost(bool, tag = "6")]
  pub rollback_if_not_exist: bool,
  /// Force sync-commit semantics.
  #[prost(bool, tag = "7")]
  pub force_sync_commit: bool,
  /// Resolve a pessimistic lock as well.
  #[prost(bool, tag = "8")]
  pub resolving_pessimistic_lock: bool,
  /// Verify that the found lock is the primary.
  #[prost(bool, tag = "9")]
  pub verify_is_primary: bool,
  /// Whether the transaction uses file based storage.
  #[prost(bool, tag = "100")]
  pub is_txn_file: bool,
}

/// Result of [`CheckTxnStatusRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct CheckTxnStatusResponse {
  /// Region error.
  #[prost(message, optional, boxed, tag = "1")]
  pub region_error: Option<Box<errorpb::Error>>,
  /// Key level error.
  #[prost(message, optional, boxed, tag = "2")]
  pub error: Option<Box<KeyError>>,
  /// Remaining lock TTL.
  #[prost(uint64, tag = "3")]
  pub lock_ttl: u64,
  /// Commit timestamp when committed.
  #[prost(uint64, tag = "4")]
  pub commit_version: u64,
  /// Action taken by the server.
  #[prost(enumeration = "Action", tag = "5")]
  pub action: i32,
  /// Lock details when still locked.
  #[prost(message, optional, tag = "6")]
  pub lock_info: Option<LockInfo>,
  /// Execution details.
  #[prost(message, optional, boxed, tag = "7")]
  pub exec_detail_v2: Option<Box<ExecDetailsV2>>,
}

/// Check the locks of an async commit transaction's secondaries.
#[derive(Clone, PartialEq, Message)]
pub struct CheckSecondaryLocksRequest {
  /// Routing context.
  #[prost(message, optional, tag = "1")]
  pub context: Option<Context>,
  /// Secondary keys.
  #[prost(bytes = "vec", repeated, tag = "2")]
  pub key_li: Vec<Vec<u8>>,
  /// Transaction start timestamp.
  #[prost(uint64, tag = "3")]
  pub start_version: u64,
}

/// Result of [`CheckSecondaryLocksRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct CheckSecondaryLocksResponse {
  /// Region error.
  #[prost(message, optional, boxed, tag = "1")]
  pub region_error: Option<Box<errorpb::Error>>,
  /// Key level error.
  #[prost(message, optional, boxed, tag = "2")]
  pub error: Option<Box<KeyError>>,
  /// Locks still owned by the transaction.
  #[prost(message, repeated, tag = "3")]
  pub lock_li: Vec<LockInfo>,
  /// Commit timestamp when a lock was already committed.
  #[prost(uint64, tag = "4")]
  pub commit_ts: u64,
  /// Execution details.
  #[prost(message, optional, boxed, tag = "5")]
  pub exec_detail_v2: Option<Box<ExecDetailsV2>>,
}

/// Second phase of a two-phase commit.
#[derive(Clone, PartialEq, Message)]
pub struct CommitRequest {
  /// Routing context.
  #[prost(message, optional, tag = "1")]
  pub context: Option<Context>,
  /// Transaction start timestamp.
  #[prost(uint64, tag = "2")]
  pub start_version: u64,
  /// Keys to commit.
  #[prost(bytes = "vec", repeated, tag = "3")]
  pub key_li: Vec<Vec<u8>>,
  /// Commit timestamp.
  #[prost(uint64, tag = "4")]
  pub commit_version: u64,
  /// Whether this is the primary or a secondary commit.
  #[prost(enumeration = "CommitRole", tag = "6")]
  pub commit_role: i32,
  /// Primary key of the transaction.
  #[prost(bytes = "vec", tag = "7")]
  pub primary_key: Vec<u8>,
  /// Whether the transaction uses file based storage.
  #[prost(bool, tag = "100")]
  pub is_txn_file: bool,
}

/// Result of [`CommitRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct CommitResponse {
  /// Region error.
  #[prost(message, optional, boxed, tag = "1")]
  pub region_error: Option<Box<errorpb::Error>>,
  /// Key level error.
  #[prost(message, optional, boxed, tag = "2")]
  pub error: Option<Box<KeyError>>,
  /// Commit timestamp derived from the minimum commit timestamp.
  #[prost(uint64, tag = "3")]
  pub commit_version: u64,
  /// Execution details.
  #[prost(message, optional, boxed, tag = "4")]
  pub exec_detail_v2: Option<Box<ExecDetailsV2>>,
}

/// Read several keys at a snapshot.
#[derive(Clone, PartialEq, Message)]
pub struct BatchGetRequest {
  /// Routing context.
  #[prost(message, optional, tag = "1")]
  pub context: Option<Context>,
  /// Keys to read.
  #[prost(bytes = "vec", repeated, tag = "2")]
  pub key_li: Vec<Vec<u8>>,
  /// Snapshot timestamp.
  #[prost(uint64, tag = "3")]
  pub version: u64,
}

/// Result of [`BatchGetRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct BatchGetResponse {
  /// Region error.
  #[prost(message, optional, boxed, tag = "1")]
  pub region_error: Option<Box<errorpb::Error>>,
  /// Read pairs.
  #[prost(message, repeated, tag = "2")]
  pub pair_li: Vec<KvPair>,
  /// Execution details.
  #[prost(message, optional, boxed, tag = "4")]
  pub exec_detail_v2: Option<Box<ExecDetailsV2>>,
  /// Key level error covering the whole batch.
  #[prost(message, optional, boxed, tag = "5")]
  pub error: Option<Box<KeyError>>,
}

/// Roll back a prewritten transaction.
#[derive(Clone, PartialEq, Message)]
pub struct BatchRollbackRequest {
  /// Routing context.
  #[prost(message, optional, tag = "1")]
  pub context: Option<Context>,
  /// Transaction start timestamp.
  #[prost(uint64, tag = "2")]
  pub start_version: u64,
  /// Keys to roll back.
  #[prost(bytes = "vec", repeated, tag = "3")]
  pub key_li: Vec<Vec<u8>>,
  /// Whether the transaction uses file based storage.
  #[prost(bool, tag = "100")]
  pub is_txn_file: bool,
}

/// Result of [`BatchRollbackRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct BatchRollbackResponse {
  /// Region error.
  #[prost(message, optional, boxed, tag = "1")]
  pub region_error: Option<Box<errorpb::Error>>,
  /// Key level error.
  #[prost(message, optional, boxed, tag = "2")]
  pub error: Option<Box<KeyError>>,
  /// Execution details.
  #[prost(message, optional, boxed, tag = "3")]
  pub exec_detail_v2: Option<Box<ExecDetailsV2>>,
}

/// Scan unresolved locks in a key range up to `max_version`.
#[derive(Clone, PartialEq, Message)]
pub struct ScanLockRequest {
  /// Routing context.
  #[prost(message, optional, tag = "1")]
  pub context: Option<Context>,
  /// Inclusive maximum transaction start timestamp.
  #[prost(uint64, tag = "2")]
  pub max_version: u64,
  /// Inclusive physical start key.
  #[prost(bytes = "vec", tag = "3")]
  pub start_key: Vec<u8>,
  /// Maximum number of locks returned in one response.
  #[prost(uint32, tag = "4")]
  pub limit: u32,
  /// Exclusive physical end key; empty means unbounded.
  #[prost(bytes = "vec", tag = "5")]
  pub end_key: Vec<u8>,
}

/// Result of [`ScanLockRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct ScanLockResponse {
  /// Region error.
  #[prost(message, optional, boxed, tag = "1")]
  pub region_error: Option<Box<errorpb::Error>>,
  /// Key level error, such as an in-memory pessimistic lock.
  #[prost(message, optional, boxed, tag = "2")]
  pub error: Option<Box<KeyError>>,
  /// Unresolved locks matching the scan filter.
  #[prost(message, repeated, tag = "3")]
  pub lock_li: Vec<LockInfo>,
}

/// Resolve all locks of one or more transactions.
#[derive(Clone, PartialEq, Message)]
pub struct ResolveLockRequest {
  /// Routing context.
  #[prost(message, optional, tag = "1")]
  pub context: Option<Context>,
  /// Transaction start timestamp.
  #[prost(uint64, tag = "2")]
  pub start_version: u64,
  /// Commit timestamp; zero rolls the transaction back.
  #[prost(uint64, tag = "3")]
  pub commit_version: u64,
  /// Transactions to resolve.
  #[prost(message, repeated, tag = "4")]
  pub txn_info_li: Vec<TxnInfo>,
  /// Restrict resolution to these keys.
  #[prost(bytes = "vec", repeated, tag = "5")]
  pub key_li: Vec<Vec<u8>>,
  /// Whether the transaction uses file based storage.
  #[prost(bool, tag = "100")]
  pub is_txn_file: bool,
}

/// Transaction identifier paired with a status code.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct TxnInfo {
  /// Transaction start timestamp.
  #[prost(uint64, tag = "1")]
  pub txn: u64,
  /// Status to apply.
  #[prost(uint64, tag = "2")]
  pub status: u64,
  /// Whether the transaction uses file based storage.
  #[prost(bool, tag = "100")]
  pub is_txn_file: bool,
}

/// Result of [`ResolveLockRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct ResolveLockResponse {
  /// Region error.
  #[prost(message, optional, boxed, tag = "1")]
  pub region_error: Option<Box<errorpb::Error>>,
  /// Key level error.
  #[prost(message, optional, boxed, tag = "2")]
  pub error: Option<Box<KeyError>>,
  /// Execution details.
  #[prost(message, optional, boxed, tag = "3")]
  pub exec_detail_v2: Option<Box<ExecDetailsV2>>,
}

/// Destroy a range without replicating the data deletion.
#[derive(Clone, PartialEq, Message)]
pub struct UnsafeDestroyRangeRequest {
  /// Routing context.
  #[prost(message, optional, tag = "1")]
  pub context: Option<Context>,
  /// Inclusive start key.
  #[prost(bytes = "vec", tag = "2")]
  pub start_key: Vec<u8>,
  /// Exclusive end key.
  #[prost(bytes = "vec", tag = "3")]
  pub end_key: Vec<u8>,
}

/// Result of [`UnsafeDestroyRangeRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct UnsafeDestroyRangeResponse {
  /// Region error.
  #[prost(message, optional, boxed, tag = "1")]
  pub region_error: Option<Box<errorpb::Error>>,
  /// Human readable error.
  #[prost(string, tag = "2")]
  pub error: String,
}

/// Flush a generation of a pipelined transaction.
#[derive(Clone, PartialEq, Message)]
pub struct FlushRequest {
  /// Routing context.
  #[prost(message, optional, tag = "1")]
  pub context: Option<Context>,
  /// Mutations to flush.
  #[prost(message, repeated, tag = "2")]
  pub mutation_li: Vec<Mutation>,
  /// Primary key of the transaction.
  #[prost(bytes = "vec", tag = "3")]
  pub primary_key: Vec<u8>,
  /// Transaction start timestamp.
  #[prost(uint64, tag = "4")]
  pub start_ts: u64,
  /// Minimum commit timestamp.
  #[prost(uint64, tag = "5")]
  pub min_commit_ts: u64,
  /// Monotonic generation of the flush.
  #[prost(uint64, tag = "6")]
  pub generation: u64,
  /// Lock time to live.
  #[prost(uint64, tag = "7")]
  pub lock_ttl: u64,
  /// Assertion enforcement level.
  #[prost(enumeration = "AssertionLevel", tag = "8")]
  pub assertion_level: i32,
}

/// Result of [`FlushRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct FlushResponse {
  /// Region error.
  #[prost(message, optional, boxed, tag = "1")]
  pub region_error: Option<Box<errorpb::Error>>,
  /// Per-key errors.
  #[prost(message, repeated, tag = "2")]
  pub error_li: Vec<KeyError>,
  /// Execution details.
  #[prost(message, optional, boxed, tag = "3")]
  pub exec_detail_v2: Option<Box<ExecDetailsV2>>,
}

/// Read data flushed by the same pipelined transaction.
#[derive(Clone, PartialEq, Message)]
pub struct BufferBatchGetRequest {
  /// Routing context.
  #[prost(message, optional, tag = "1")]
  pub context: Option<Context>,
  /// Keys to read.
  #[prost(bytes = "vec", repeated, tag = "2")]
  pub key_li: Vec<Vec<u8>>,
  /// Snapshot timestamp.
  #[prost(uint64, tag = "3")]
  pub version: u64,
}

/// Result of [`BufferBatchGetRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct BufferBatchGetResponse {
  /// Region error.
  #[prost(message, optional, boxed, tag = "1")]
  pub region_error: Option<Box<errorpb::Error>>,
  /// Key level error.
  #[prost(message, optional, boxed, tag = "2")]
  pub error: Option<Box<KeyError>>,
  /// Read pairs.
  #[prost(message, repeated, tag = "3")]
  pub pair_li: Vec<KvPair>,
  /// Execution details.
  #[prost(message, optional, boxed, tag = "4")]
  pub exec_detail_v2: Option<Box<ExecDetailsV2>>,
}

/// Store health signal attached to batch responses.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct HealthFeedback {
  /// Store that produced the feedback.
  #[prost(uint64, tag = "1")]
  pub store_id: u64,
  /// Monotonic sequence number.
  #[prost(uint64, tag = "2")]
  pub feedback_seq_no: u64,
  /// Raftstore slow score.
  #[prost(int32, tag = "3")]
  pub slow_score: i32,
}

/// One key/value pair returned by a read.
#[derive(Clone, PartialEq, Message)]
pub struct KvPair {
  /// Error for this key.
  #[prost(message, optional, boxed, tag = "1")]
  pub error: Option<Box<KeyError>>,
  /// Key bytes.
  #[prost(bytes = "vec", tag = "2")]
  pub key: Vec<u8>,
  /// Value bytes.
  #[prost(bytes = "vec", tag = "3")]
  pub value: Vec<u8>,
}
