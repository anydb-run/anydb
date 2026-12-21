//! Transactional key/value messages mirrored from `kvrpcpb.proto` of kvproto
//! `08fddd37b0f5526219ac9730c51d4689cf3b6d33`.

mod error;
mod stat;
mod txn;

pub use error::{
  AlreadyExist, AssertionFailed, CommitTsExpired, CommitTsTooLarge, Deadlock, DebugInfo, KeyError,
  LockInfo, LockUpgradeConflict, LockUpgradeConflictReason, MvccDebugInfo, MvccInfo, MvccLock,
  MvccValue, MvccWrite, PrimaryMismatch, SharedLockLost, TxnLockNotFound, TxnNotFound,
  WaitForEntry, WriteConflict, WriteConflictReason,
};
use prost::Message;
pub use stat::{
  ExecDetailsV2, KeyRange, ScanDetailV2, StoreSafeTsRequest, StoreSafeTsResponse, TimeDetailV2,
  WriteDetail,
};
pub use txn::{
  BatchGetRequest, BatchGetResponse, BatchRollbackRequest, BatchRollbackResponse,
  BufferBatchGetRequest, BufferBatchGetResponse, CheckSecondaryLocksRequest,
  CheckSecondaryLocksResponse, CheckTxnStatusRequest, CheckTxnStatusResponse, CommitRequest,
  CommitResponse, ExecDetailLite, FlushRequest, FlushResponse, ForUpdateTsConstraint, GetRequest,
  GetResponse, HealthFeedback, KvPair, Mutation, PessimisticLockKeyResult, PessimisticLockRequest,
  PessimisticLockResponse, PessimisticRollbackRequest, PessimisticRollbackResponse,
  PrewriteRequest, PrewriteResponse, ResolveLockRequest, ResolveLockResponse, ScanLockRequest,
  ScanLockResponse, ScanRequest, ScanResponse, TxnHeartBeatRequest, TxnHeartBeatResponse, TxnInfo,
  UnsafeDestroyRangeRequest, UnsafeDestroyRangeResponse,
};

use crate::metapb;

/// Encoding generation of keys and values.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum ApiVersion {
  /// Keyspace aware encoding.
  V2 = 2,
}

/// Scheduling priority of a request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum CommandPri {
  /// Default priority.
  Normal = 0,
  /// Low priority.
  Low = 1,
  /// High priority.
  High = 2,
}

/// Transaction isolation level.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum IsolationLevel {
  /// Snapshot isolation.
  Si = 0,
  /// Read committed with a timestamp check.
  RcCheckTs = 2,
}

/// Operations allowed while a disk is nearly or completely full.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum DiskFullOpt {
  /// Rejected on both thresholds.
  NotAllowedOnFull = 0,
  /// Allowed when almost full.
  AllowedOnAlmostFull = 1,
  /// Allowed when already full.
  AllowedOnAlreadyFull = 2,
}

/// Mutation kind of a write.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum Op {
  /// Write a value.
  Put = 0,
  /// Delete a key.
  Del = 1,
  /// Write a lock.
  Lock = 2,
  /// Write a rollback tombstone.
  Rollback = 3,
  /// Insert that requires the key to be absent.
  Insert = 4,
  /// Acquire a pessimistic lock.
  PessimisticLock = 5,
  /// Require the key to be absent.
  CheckNotExists = 6,
  /// Write a shared lock.
  SharedLock = 7,
  /// Acquire a shared pessimistic lock.
  SharedPessimisticLock = 8,
}

/// Transaction protocol version declared by every request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(u32)]
pub enum TxnProtocolVersion {
  /// No promise to handle `IncompatibleRequest`.
  Legacy = 0,
  /// Handles `IncompatibleRequest` according to its error contract.
  IncompatibleErrorHandling = 1,
  /// Also parses shared-lock wrappers and resolves nested holders.
  SharedLock = 2,
}

/// Value assertion attached to a mutation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum Assertion {
  /// No assertion.
  None = 0,
  /// Key must exist.
  Exist = 1,
  /// Key must not exist.
  NotExist = 2,
}

/// How strictly assertions are enforced.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum AssertionLevel {
  /// Assertions disabled.
  Off = 0,
  /// Assertions enabled without a performance hit.
  Fast = 1,
  /// Assertions always enforced.
  Strict = 2,
}

/// Action taken by `CheckTxnStatus`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum Action {
  /// Nothing happened.
  NoAction = 0,
  /// Lock expired and was rolled back.
  TtlExpireRollback = 1,
  /// Lock was missing and a rollback was written.
  LockNotExistRollback = 2,
  /// Min commit timestamp was pushed forward.
  MinCommitTsPushed = 3,
  /// Expired pessimistic lock was rolled back.
  TtlExpirePessimisticRollback = 4,
  /// Lock was missing and nothing was written.
  LockNotExistDoNothing = 5,
}

/// Role of the sender in a commit request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum CommitRole {
  /// Unknown role from an older client.
  Unknown = 0,
  /// Primary commit.
  Primary = 1,
  /// Secondary commit.
  Secondary = 2,
}

/// Behaviour after waiting for a conflicting pessimistic lock.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum WakeUpMode {
  /// Return a write conflict and let the client retry.
  WakeUpModeNormal = 0,
  /// Keep trying until the lock is acquired.
  WakeUpModeForceLock = 1,
}

/// Result kind of one pessimistic lock key.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum PessimisticLockKeyResultType {
  /// Lock acquired without conflict.
  LockResultNormal = 0,
  /// Lock acquired despite a write conflict.
  LockResultLockedWithConflict = 1,
  /// Lock acquisition failed.
  LockResultFailed = 2,
}

/// Extra operation requested from CDC.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum ExtraOp {
  /// No extra operation.
  Noop = 0,
  /// Emit the previous value of a changed key.
  ReadOldValue = 1,
}

/// Prewrite key action.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum PessimisticAction {
  /// No pessimistic check.
  SkipPessimisticCheck = 0,
  /// Key must already be locked.
  DoPessimisticCheck = 1,
  /// Check constraints only.
  DoConstraintCheck = 2,
}

/// One span of a remote trace parent.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct RemoteParentSpan {
  /// Trace identifier.
  #[prost(uint64, tag = "1")]
  pub trace_id: u64,
  /// Span identifier of the caller.
  #[prost(uint64, tag = "2")]
  pub span_id: u64,
}

/// Trace context forwarded with a request.
#[derive(Clone, PartialEq, Message)]
pub struct TraceContext {
  /// Remote parent spans.
  #[prost(message, repeated, tag = "1")]
  pub remote_parent_span_li: Vec<RemoteParentSpan>,
  /// Only record spans above this duration.
  #[prost(uint32, tag = "2")]
  pub duration_threshold_ms: u32,
}

/// Resource consumption used as a scheduling penalty.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct Consumption {
  /// Read request units.
  #[prost(double, tag = "1")]
  pub r_r_u: f64,
  /// Write request units.
  #[prost(double, tag = "2")]
  pub w_r_u: f64,
  /// Bytes read.
  #[prost(double, tag = "3")]
  pub read_byte: f64,
  /// Bytes written.
  #[prost(double, tag = "4")]
  pub write_byte: f64,
  /// Total CPU time.
  #[prost(double, tag = "5")]
  pub total_cpu_time_ms: f64,
  /// SQL layer CPU time.
  #[prost(double, tag = "6")]
  pub sql_layer_cpu_time_ms: f64,
  /// Read RPC count.
  #[prost(double, tag = "7")]
  pub kv_read_rpc_count: f64,
  /// Write RPC count.
  #[prost(double, tag = "8")]
  pub kv_write_rpc_count: f64,
}

/// Resource group override attached to a request.
#[derive(Clone, PartialEq, Message)]
pub struct ResourceControlContext {
  /// Resource group name.
  #[prost(string, tag = "1")]
  pub resource_group_name: String,
  /// Completed consumption since the previous request.
  #[prost(message, optional, tag = "2")]
  pub penalty: Option<Consumption>,
  /// Priority overriding the group priority.
  #[prost(uint64, tag = "3")]
  pub override_priority: u64,
}

/// Where a statement request came from.
#[derive(Clone, PartialEq, Message)]
pub struct SourceStmt {
  /// Statement start timestamp.
  #[prost(uint64, tag = "1")]
  pub start_ts: u64,
  /// Connection identifier.
  #[prost(uint64, tag = "2")]
  pub connection_id: u64,
  /// Statement identifier.
  #[prost(uint64, tag = "3")]
  pub stmt_id: u64,
  /// Session alias.
  #[prost(string, tag = "4")]
  pub session_alias: String,
}

/// Routing and execution context shared by every request.
#[derive(Clone, PartialEq, Message)]
pub struct Context {
  /// Region the request is routed to.
  #[prost(uint64, tag = "1")]
  pub region_id: u64,
  /// Region metadata version.
  #[prost(message, optional, tag = "2")]
  pub region_epoch: Option<metapb::RegionEpoch>,
  /// Peer the request is routed to.
  #[prost(message, optional, tag = "3")]
  pub peer: Option<metapb::Peer>,
  /// Raft term observed by the client.
  #[prost(uint64, tag = "5")]
  pub term: u64,
  /// Scheduling priority.
  #[prost(enumeration = "CommandPri", tag = "6")]
  pub priority: i32,
  /// Isolation level.
  #[prost(enumeration = "IsolationLevel", tag = "7")]
  pub isolation_level: i32,
  /// Skip filling the block cache.
  #[prost(bool, tag = "8")]
  pub not_fill_cache: bool,
  /// Synchronize the raft log before replying.
  #[prost(bool, tag = "9")]
  pub sync_log: bool,
  /// Collect time statistics.
  #[prost(bool, tag = "10")]
  pub record_time_stat: bool,
  /// Collect scan statistics.
  #[prost(bool, tag = "11")]
  pub record_scan_stat: bool,
  /// Allow reading a follower.
  #[prost(bool, tag = "12")]
  pub replica_read: bool,
  /// Transactions whose locks may be ignored.
  #[prost(uint64, repeated, tag = "13")]
  pub resolved_lock_li: Vec<u64>,
  /// Server-side execution deadline.
  #[prost(uint64, tag = "14")]
  pub max_execution_duration_ms: u64,
  /// Applied index observed by the client.
  #[prost(uint64, tag = "15")]
  pub applied_index: u64,
  /// Fair scheduling task identifier.
  #[prost(uint64, tag = "16")]
  pub task_id: u64,
  /// Accept a replica whose safe timestamp covers the read.
  #[prost(bool, tag = "17")]
  pub stale_read: bool,
  /// Serialized resource group tag.
  #[prost(bytes = "vec", tag = "18")]
  pub resource_group_tag: Vec<u8>,
  /// Disk-full policy.
  #[prost(enumeration = "DiskFullOpt", tag = "19")]
  pub disk_full_opt: i32,
  /// Whether this is a retry of an earlier request.
  #[prost(bool, tag = "20")]
  pub is_retry_request: bool,
  /// Key and value encoding generation.
  ///
  /// Encoded as a raw `int32`: API v2 is the only encoding, and an enum whose
  /// sole variant is non-zero would be treated as the prost default and
  /// dropped from the wire.
  #[prost(int32, tag = "21")]
  pub api_version: i32,
  /// Transactions whose locks may be read through.
  #[prost(uint64, repeated, tag = "22")]
  pub committed_lock_li: Vec<u64>,
  /// Trace context.
  #[prost(message, optional, boxed, tag = "23")]
  pub trace_context: Option<Box<TraceContext>>,
  /// Metrics label of the request source.
  #[prost(string, tag = "24")]
  pub request_source: String,
  /// Source of the current transaction.
  #[prost(uint64, tag = "25")]
  pub txn_source: u64,
  /// Busy threshold before the server rejects the request.
  #[prost(uint32, tag = "27")]
  pub busy_threshold_ms: u32,
  /// Resource control override.
  #[prost(message, optional, boxed, tag = "28")]
  pub resource_control_context: Option<Box<ResourceControlContext>>,
  /// Keyspace of the request under API v2.
  #[prost(uint32, tag = "32")]
  pub keyspace_id: u32,
  /// Bucket version the request was built against.
  #[prost(uint64, tag = "33")]
  pub bucket_version: u64,
  /// Statement that produced the request.
  #[prost(message, optional, boxed, tag = "34")]
  pub source_stmt: Option<Box<SourceStmt>>,
  /// Cluster identifier.
  #[prost(uint64, tag = "35")]
  pub cluster_id: u64,
  /// Transaction protocol version.
  #[prost(uint32, tag = "39")]
  pub txn_protocol_version: u32,
}
