//! Transactional key/value messages mirrored from `kvrpcpb.proto` of kvproto
//! `08fddd37b0f5526219ac9730c51d4689cf3b6d33`.

use std::string::String;

use prost::{Message, Oneof, bytes::Bytes};

use crate::{coprocessor::Request, errorpb, metapb, tikvpb::BatchCommandsEmptyRequest};

/// Encoding generation of keys and values.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum ApiVersion {
  /// Legacy TiDB encoding.
  V1 = 0,
  /// Legacy raw KV encoding with an appended TTL.
  V1Ttl = 1,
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
  /// Read committed.
  Rc = 1,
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
  pub read_bytes: f64,
  /// Bytes written.
  #[prost(double, tag = "4")]
  pub write_bytes: f64,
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
  #[prost(enumeration = "ApiVersion", tag = "21")]
  pub api_version: i32,
  /// Transactions whose locks may be read through.
  #[prost(uint64, repeated, tag = "22")]
  pub committed_lock_li: Vec<u64>,
  /// Trace context.
  #[prost(message, optional, tag = "23")]
  pub trace_context: Option<TraceContext>,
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
  #[prost(message, optional, tag = "28")]
  pub resource_control_context: Option<ResourceControlContext>,
  /// Keyspace of the request under API v2.
  #[prost(uint32, tag = "32")]
  pub keyspace_id: u32,
  /// Bucket version the request was built against.
  #[prost(uint64, tag = "33")]
  pub buckets_version: u64,
  /// Statement that produced the request.
  #[prost(message, optional, tag = "34")]
  pub source_stmt: Option<SourceStmt>,
  /// Cluster identifier.
  #[prost(uint64, tag = "35")]
  pub cluster_id: u64,
}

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
  #[prost(message, optional, tag = "1")]
  pub region_error: Option<errorpb::Error>,
  /// Key level error.
  #[prost(message, optional, tag = "2")]
  pub error: Option<KeyError>,
  /// Value bytes.
  #[prost(bytes = "vec", tag = "3")]
  pub value: Vec<u8>,
  /// Whether the key is absent.
  #[prost(bool, tag = "4")]
  pub not_found: bool,
  /// Execution details.
  #[prost(message, optional, tag = "6")]
  pub exec_details_v2: Option<ExecDetailsV2>,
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
  #[prost(message, optional, tag = "1")]
  pub region_error: Option<errorpb::Error>,
  /// Scanned pairs.
  #[prost(message, repeated, tag = "2")]
  pub pair_li: Vec<KvPair>,
  /// Key level error covering the whole scan.
  #[prost(message, optional, tag = "3")]
  pub error: Option<KeyError>,
  /// Execution details.
  #[prost(message, optional, tag = "4")]
  pub exec_details_v2: Option<ExecDetailsV2>,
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
  #[prost(message, optional, tag = "1")]
  pub region_error: Option<errorpb::Error>,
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
  #[prost(message, optional, tag = "5")]
  pub exec_details_v2: Option<ExecDetailsV2>,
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
  /// Deprecated force flag.
  #[prost(bool, tag = "9")]
  pub force: bool,
  /// Return the current values.
  #[prost(bool, tag = "10")]
  pub return_values: bool,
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
  #[prost(message, optional, tag = "1")]
  pub region_error: Option<errorpb::Error>,
  /// Per-key errors.
  #[prost(message, repeated, tag = "2")]
  pub error_li: Vec<KeyError>,
  /// Deprecated commit timestamp.
  #[prost(uint64, tag = "3")]
  pub commit_ts: u64,
  /// Deprecated value.
  #[prost(bytes = "vec", tag = "4")]
  pub value: Vec<u8>,
  /// Returned values.
  #[prost(bytes = "vec", repeated, tag = "5")]
  pub value_li: Vec<Vec<u8>>,
  /// Whether each returned value corresponds to an existing key.
  #[prost(bool, repeated, tag = "6")]
  pub not_found_li: Vec<bool>,
  /// Execution details.
  #[prost(message, optional, tag = "7")]
  pub exec_details_v2: Option<ExecDetailsV2>,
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
  #[prost(message, optional, tag = "1")]
  pub region_error: Option<errorpb::Error>,
  /// Per-key errors.
  #[prost(message, repeated, tag = "2")]
  pub error_li: Vec<KeyError>,
  /// Execution details.
  #[prost(message, optional, tag = "3")]
  pub exec_details_v2: Option<ExecDetailsV2>,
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
  #[prost(message, optional, tag = "1")]
  pub region_error: Option<errorpb::Error>,
  /// Key level error.
  #[prost(message, optional, tag = "2")]
  pub error: Option<KeyError>,
  /// TTL actually stored.
  #[prost(uint64, tag = "3")]
  pub lock_ttl: u64,
  /// Execution details.
  #[prost(message, optional, tag = "4")]
  pub exec_details_v2: Option<ExecDetailsV2>,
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
  #[prost(message, optional, tag = "1")]
  pub region_error: Option<errorpb::Error>,
  /// Key level error.
  #[prost(message, optional, tag = "2")]
  pub error: Option<KeyError>,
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
  #[prost(message, optional, tag = "7")]
  pub exec_details_v2: Option<ExecDetailsV2>,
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
  #[prost(message, optional, tag = "1")]
  pub region_error: Option<errorpb::Error>,
  /// Key level error.
  #[prost(message, optional, tag = "2")]
  pub error: Option<KeyError>,
  /// Locks still owned by the transaction.
  #[prost(message, repeated, tag = "3")]
  pub lock_li: Vec<LockInfo>,
  /// Commit timestamp when a lock was already committed.
  #[prost(uint64, tag = "4")]
  pub commit_ts: u64,
  /// Execution details.
  #[prost(message, optional, tag = "5")]
  pub exec_details_v2: Option<ExecDetailsV2>,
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
  #[prost(message, optional, tag = "1")]
  pub region_error: Option<errorpb::Error>,
  /// Key level error.
  #[prost(message, optional, tag = "2")]
  pub error: Option<KeyError>,
  /// Commit timestamp derived from the minimum commit timestamp.
  #[prost(uint64, tag = "3")]
  pub commit_version: u64,
  /// Execution details.
  #[prost(message, optional, tag = "4")]
  pub exec_details_v2: Option<ExecDetailsV2>,
}

/// Unlock a key and roll back its lock if needed.
#[derive(Clone, PartialEq, Message)]
pub struct CleanupRequest {
  /// Routing context.
  #[prost(message, optional, tag = "1")]
  pub context: Option<Context>,
  /// Key to clean up.
  #[prost(bytes = "vec", tag = "2")]
  pub key: Vec<u8>,
  /// Transaction start timestamp.
  #[prost(uint64, tag = "3")]
  pub start_version: u64,
  /// Current time used to evaluate the lock TTL.
  #[prost(uint64, tag = "4")]
  pub current_ts: u64,
}

/// Result of [`CleanupRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct CleanupResponse {
  /// Region error.
  #[prost(message, optional, tag = "1")]
  pub region_error: Option<errorpb::Error>,
  /// Key level error.
  #[prost(message, optional, tag = "2")]
  pub error: Option<KeyError>,
  /// Commit timestamp when the key was already committed.
  #[prost(uint64, tag = "3")]
  pub commit_version: u64,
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
  #[prost(message, optional, tag = "1")]
  pub region_error: Option<errorpb::Error>,
  /// Read pairs.
  #[prost(message, repeated, tag = "2")]
  pub pair_li: Vec<KvPair>,
  /// Execution details.
  #[prost(message, optional, tag = "4")]
  pub exec_details_v2: Option<ExecDetailsV2>,
  /// Key level error covering the whole batch.
  #[prost(message, optional, tag = "5")]
  pub error: Option<KeyError>,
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
  #[prost(message, optional, tag = "1")]
  pub region_error: Option<errorpb::Error>,
  /// Key level error.
  #[prost(message, optional, tag = "2")]
  pub error: Option<KeyError>,
  /// Execution details.
  #[prost(message, optional, tag = "3")]
  pub exec_details_v2: Option<ExecDetailsV2>,
}

/// Scan for locks below a timestamp.
#[derive(Clone, PartialEq, Message)]
pub struct ScanLockRequest {
  /// Routing context.
  #[prost(message, optional, tag = "1")]
  pub context: Option<Context>,
  /// Return locks started before this timestamp.
  #[prost(uint64, tag = "2")]
  pub max_version: u64,
  /// Inclusive start key.
  #[prost(bytes = "vec", tag = "3")]
  pub start_key: Vec<u8>,
  /// Maximum number of locks.
  #[prost(uint32, tag = "4")]
  pub limit: u32,
  /// Exclusive end key.
  #[prost(bytes = "vec", tag = "5")]
  pub end_key: Vec<u8>,
}

/// Result of [`ScanLockRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct ScanLockResponse {
  /// Region error.
  #[prost(message, optional, tag = "1")]
  pub region_error: Option<errorpb::Error>,
  /// Key level error.
  #[prost(message, optional, tag = "2")]
  pub error: Option<KeyError>,
  /// Locks found.
  #[prost(message, repeated, tag = "3")]
  pub lock_li: Vec<LockInfo>,
  /// Execution details.
  #[prost(message, optional, tag = "4")]
  pub exec_details_v2: Option<ExecDetailsV2>,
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
  #[prost(message, optional, tag = "1")]
  pub region_error: Option<errorpb::Error>,
  /// Key level error.
  #[prost(message, optional, tag = "2")]
  pub error: Option<KeyError>,
  /// Execution details.
  #[prost(message, optional, tag = "3")]
  pub exec_details_v2: Option<ExecDetailsV2>,
}

/// Delete a key range.
#[derive(Clone, PartialEq, Message)]
pub struct DeleteRangeRequest {
  /// Routing context.
  #[prost(message, optional, tag = "1")]
  pub context: Option<Context>,
  /// Inclusive start key.
  #[prost(bytes = "vec", tag = "2")]
  pub start_key: Vec<u8>,
  /// Exclusive end key.
  #[prost(bytes = "vec", tag = "3")]
  pub end_key: Vec<u8>,
  /// Only notify the range will be destroyed.
  #[prost(bool, tag = "4")]
  pub notify_only: bool,
}

/// Result of [`DeleteRangeRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct DeleteRangeResponse {
  /// Region error.
  #[prost(message, optional, tag = "1")]
  pub region_error: Option<errorpb::Error>,
  /// Human readable error.
  #[prost(string, tag = "2")]
  pub error: String,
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
  #[prost(message, optional, tag = "1")]
  pub region_error: Option<errorpb::Error>,
  /// Human readable error.
  #[prost(string, tag = "2")]
  pub error: String,
}

/// Lock a region before a flashback.
#[derive(Clone, PartialEq, Message)]
pub struct PrepareFlashbackToVersionRequest {
  /// Routing context.
  #[prost(message, optional, tag = "1")]
  pub context: Option<Context>,
  /// Inclusive start key.
  #[prost(bytes = "vec", tag = "2")]
  pub start_key: Vec<u8>,
  /// Exclusive end key.
  #[prost(bytes = "vec", tag = "3")]
  pub end_key: Vec<u8>,
  /// Start timestamp of the flashback lock.
  #[prost(uint64, tag = "4")]
  pub start_ts: u64,
  /// Version the data is flashed back to.
  #[prost(uint64, tag = "5")]
  pub version: u64,
}

/// Result of [`PrepareFlashbackToVersionRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct PrepareFlashbackToVersionResponse {
  /// Region error.
  #[prost(message, optional, tag = "1")]
  pub region_error: Option<errorpb::Error>,
  /// Human readable error.
  #[prost(string, tag = "2")]
  pub error: String,
}

/// Flash a prepared region back to an earlier version.
#[derive(Clone, PartialEq, Message)]
pub struct FlashbackToVersionRequest {
  /// Routing context.
  #[prost(message, optional, tag = "1")]
  pub context: Option<Context>,
  /// Version the data is flashed back to.
  #[prost(uint64, tag = "2")]
  pub version: u64,
  /// Inclusive start key.
  #[prost(bytes = "vec", tag = "3")]
  pub start_key: Vec<u8>,
  /// Exclusive end key.
  #[prost(bytes = "vec", tag = "4")]
  pub end_key: Vec<u8>,
  /// Start timestamp of the written versions.
  #[prost(uint64, tag = "5")]
  pub start_ts: u64,
  /// Commit timestamp of the written versions.
  #[prost(uint64, tag = "6")]
  pub commit_ts: u64,
}

/// Result of [`FlashbackToVersionRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct FlashbackToVersionResponse {
  /// Region error.
  #[prost(message, optional, tag = "1")]
  pub region_error: Option<errorpb::Error>,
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
  #[prost(message, optional, tag = "1")]
  pub region_error: Option<errorpb::Error>,
  /// Per-key errors.
  #[prost(message, repeated, tag = "2")]
  pub error_li: Vec<KeyError>,
  /// Execution details.
  #[prost(message, optional, tag = "3")]
  pub exec_details_v2: Option<ExecDetailsV2>,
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
  #[prost(message, optional, tag = "1")]
  pub region_error: Option<errorpb::Error>,
  /// Key level error.
  #[prost(message, optional, tag = "2")]
  pub error: Option<KeyError>,
  /// Read pairs.
  #[prost(message, repeated, tag = "3")]
  pub pair_li: Vec<KvPair>,
  /// Execution details.
  #[prost(message, optional, tag = "4")]
  pub exec_details_v2: Option<ExecDetailsV2>,
}

/// Ask a store to report its health.
#[derive(Clone, PartialEq, Message)]
pub struct GetHealthFeedbackRequest {
  /// Routing context.
  #[prost(message, optional, tag = "1")]
  pub context: Option<Context>,
}

/// Result of [`GetHealthFeedbackRequest`].
#[derive(Clone, PartialEq, Message)]
pub struct GetHealthFeedbackResponse {
  /// Region error.
  #[prost(message, optional, tag = "1")]
  pub region_error: Option<errorpb::Error>,
  /// Health feedback of the store.
  #[prost(message, optional, tag = "2")]
  pub health_feedback: Option<HealthFeedback>,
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

/// Push transaction status changes to a store.
#[derive(Clone, PartialEq, Message)]
pub struct BroadcastTxnStatusRequest {
  /// Routing context.
  #[prost(message, optional, tag = "1")]
  pub context: Option<Context>,
  /// Status changes.
  #[prost(message, repeated, tag = "2")]
  pub txn_status_li: Vec<TxnStatus>,
}

/// Status of one transaction in a broadcast.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct TxnStatus {
  /// Transaction start timestamp.
  #[prost(uint64, tag = "1")]
  pub start_ts: u64,
  /// Non-zero while the transaction is ongoing.
  #[prost(uint64, tag = "2")]
  pub min_commit_ts: u64,
  /// Non-zero once committed.
  #[prost(uint64, tag = "3")]
  pub commit_ts: u64,
  /// Whether the transaction was rolled back.
  #[prost(bool, tag = "4")]
  pub rolled_back: bool,
  /// Whether every key is unlocked.
  #[prost(bool, tag = "5")]
  pub is_completed: bool,
}

/// Result of [`BroadcastTxnStatusRequest`].
#[derive(Clone, Copy, PartialEq, Message)]
pub struct BroadcastTxnStatusResponse {}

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
  /// Whether the transaction uses file based storage.
  #[prost(bool, tag = "100")]
  pub is_txn_file: bool,
}

/// One key level failure.
#[derive(Clone, PartialEq, Message)]
pub struct KeyError {
  /// Conflicting lock.
  #[prost(message, optional, tag = "1")]
  pub locked: Option<LockInfo>,
  /// Retryable message kept for older clients.
  #[prost(string, tag = "2")]
  pub retryable: String,
  /// Abort message kept for older clients.
  #[prost(string, tag = "3")]
  pub abort: String,
  /// Structured write conflict.
  #[prost(message, optional, tag = "4")]
  pub conflict: Option<WriteConflict>,
  /// Key already exists.
  #[prost(message, optional, tag = "5")]
  pub already_exist: Option<AlreadyExist>,
  /// Deadlock detected.
  #[prost(message, optional, tag = "6")]
  pub deadlock: Option<Deadlock>,
  /// Commit timestamp below the minimum commit timestamp.
  #[prost(message, optional, tag = "7")]
  pub commit_ts_expired: Option<CommitTsExpired>,
  /// Transaction not found.
  #[prost(message, optional, tag = "8")]
  pub txn_not_found: Option<TxnNotFound>,
  /// Commit timestamp above the allowed limit.
  #[prost(message, optional, tag = "9")]
  pub commit_ts_too_large: Option<CommitTsTooLarge>,
  /// Assertion failed.
  #[prost(message, optional, tag = "10")]
  pub assertion_failed: Option<AssertionFailed>,
  /// Primary lock mismatch.
  #[prost(message, optional, tag = "11")]
  pub primary_mismatch: Option<PrimaryMismatch>,
  /// Txn lock not found.
  #[prost(message, optional, tag = "12")]
  pub txn_lock_not_found: Option<TxnLockNotFound>,
  /// Extra debugging information.
  #[prost(message, optional, tag = "100")]
  pub debug_info: Option<DebugInfo>,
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
  pub versions_to_last_change: u64,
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
  pub versions_to_last_change: u64,
}

/// One key/value pair returned by a read.
#[derive(Clone, PartialEq, Message)]
pub struct KvPair {
  /// Error for this key.
  #[prost(message, optional, tag = "1")]
  pub error: Option<KeyError>,
  /// Key bytes.
  #[prost(bytes = "bytes", tag = "2")]
  pub key: Bytes,
  /// Value bytes.
  #[prost(bytes = "bytes", tag = "3")]
  pub value: Bytes,
}

/// Wall clock breakdown of a request.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct TimeDetail {
  /// Off-CPU wait time in milliseconds.
  #[prost(uint64, tag = "1")]
  pub wait_wall_time_ms: u64,
  /// Processing time in milliseconds.
  #[prost(uint64, tag = "2")]
  pub process_wall_time_ms: u64,
  /// KV read time in milliseconds.
  #[prost(uint64, tag = "3")]
  pub kv_read_wall_time_ms: u64,
  /// Total RPC time in nanoseconds.
  #[prost(uint64, tag = "4")]
  pub total_rpc_wall_time_ns: u64,
}

/// Nanosecond wall clock breakdown of a request.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct TimeDetailV2 {
  /// Off-CPU wait time.
  #[prost(uint64, tag = "1")]
  pub wait_wall_time_ns: u64,
  /// Processing time.
  #[prost(uint64, tag = "2")]
  pub process_wall_time_ns: u64,
  /// Time waiting in a queue.
  #[prost(uint64, tag = "3")]
  pub process_suspend_wall_time_ns: u64,
  /// KV read time.
  #[prost(uint64, tag = "4")]
  pub kv_read_wall_time_ns: u64,
  /// Total RPC time.
  #[prost(uint64, tag = "5")]
  pub total_rpc_wall_time_ns: u64,
  /// Time spent in the gRPC layer.
  #[prost(uint64, tag = "6")]
  pub kv_grpc_process_time_ns: u64,
  /// Time spent waiting for a gRPC executor.
  #[prost(uint64, tag = "7")]
  pub kv_grpc_wait_time_ns: u64,
}

/// Scan counters.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct ScanInfo {
  /// Total keys considered.
  #[prost(int64, tag = "1")]
  pub total: i64,
  /// Keys processed.
  #[prost(int64, tag = "2")]
  pub processed: i64,
  /// Bytes read.
  #[prost(int64, tag = "3")]
  pub read_bytes: i64,
}

/// Legacy scan detail.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct ScanDetail {
  /// Write column family scan.
  #[prost(message, optional, tag = "1")]
  pub write: Option<ScanInfo>,
  /// Lock column family scan.
  #[prost(message, optional, tag = "2")]
  pub lock: Option<ScanInfo>,
  /// Default column family scan.
  #[prost(message, optional, tag = "3")]
  pub data: Option<ScanInfo>,
}

/// Detailed scan counters.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct ScanDetailV2 {
  /// Versions processed.
  #[prost(uint64, tag = "1")]
  pub processed_versions: u64,
  /// Total versions seen.
  #[prost(uint64, tag = "2")]
  pub total_versions: u64,
  /// RocksDB tombstones skipped.
  #[prost(uint64, tag = "3")]
  pub rocksdb_delete_skipped_count: u64,
  /// Internal keys skipped.
  #[prost(uint64, tag = "4")]
  pub rocksdb_key_skipped_count: u64,
  /// Block cache hits.
  #[prost(uint64, tag = "5")]
  pub rocksdb_block_cache_hit_count: u64,
  /// Block reads.
  #[prost(uint64, tag = "6")]
  pub rocksdb_block_read_count: u64,
  /// Bytes read in blocks.
  #[prost(uint64, tag = "7")]
  pub rocksdb_block_read_byte: u64,
  /// Bytes of processed versions.
  #[prost(uint64, tag = "8")]
  pub processed_versions_size: u64,
  /// Time spent reading blocks.
  #[prost(uint64, tag = "9")]
  pub rocksdb_block_read_nanos: u64,
  /// Time spent taking a snapshot.
  #[prost(uint64, tag = "10")]
  pub get_snapshot_nanos: u64,
  /// Time proposing the read index.
  #[prost(uint64, tag = "11")]
  pub read_index_propose_wait_nanos: u64,
  /// Time confirming the read index.
  #[prost(uint64, tag = "12")]
  pub read_index_confirm_wait_nanos: u64,
  /// Time waiting for a read pool worker.
  #[prost(uint64, tag = "13")]
  pub read_pool_schedule_wait_nanos: u64,
}

/// Raftstore write breakdown.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct WriteDetail {
  /// Store loop batch wait.
  #[prost(uint64, tag = "1")]
  pub store_batch_wait_nanos: u64,
  /// Proposal send wait.
  #[prost(uint64, tag = "2")]
  pub propose_send_wait_nanos: u64,
  /// Log persistence time.
  #[prost(uint64, tag = "3")]
  pub persist_log_nanos: u64,
  /// Wait for the log write leader.
  #[prost(uint64, tag = "4")]
  pub raft_db_write_leader_wait_nanos: u64,
  /// Log fsync time.
  #[prost(uint64, tag = "5")]
  pub raft_db_sync_log_nanos: u64,
  /// Log memtable write time.
  #[prost(uint64, tag = "6")]
  pub raft_db_write_memtable_nanos: u64,
  /// Time waiting for peers to confirm.
  #[prost(uint64, tag = "7")]
  pub commit_log_nanos: u64,
  /// Apply loop batch wait.
  #[prost(uint64, tag = "8")]
  pub apply_batch_wait_nanos: u64,
  /// Apply time.
  #[prost(uint64, tag = "9")]
  pub apply_log_nanos: u64,
  /// KV RocksDB lock wait.
  #[prost(uint64, tag = "10")]
  pub apply_mutex_lock_nanos: u64,
  /// Wait for the KV write leader.
  #[prost(uint64, tag = "11")]
  pub apply_write_leader_wait_nanos: u64,
  /// KV WAL write time.
  #[prost(uint64, tag = "12")]
  pub apply_write_wal_nanos: u64,
  /// KV memtable write time.
  #[prost(uint64, tag = "13")]
  pub apply_write_memtable_nanos: u64,
  /// Latch wait.
  #[prost(uint64, tag = "14")]
  pub latch_wait_nanos: u64,
  /// Transaction layer processing.
  #[prost(uint64, tag = "15")]
  pub process_nanos: u64,
  /// Scheduler throttling.
  #[prost(uint64, tag = "16")]
  pub throttle_nanos: u64,
  /// Pessimistic lock wait.
  #[prost(uint64, tag = "17")]
  pub pessimistic_lock_wait_nanos: u64,
}

/// Key range `[start_key, end_key)` carried by store safe-ts queries.
#[derive(Clone, PartialEq, Message)]
pub struct KeyRange {
  /// Inclusive start key.
  #[prost(bytes = "vec", tag = "1")]
  pub start_key: Vec<u8>,
  /// Exclusive end key.
  #[prost(bytes = "vec", tag = "2")]
  pub end_key: Vec<u8>,
}

/// Request of `tikvpb.Tikv/GetStoreSafeTS`.
#[derive(Clone, PartialEq, Message)]
pub struct StoreSafeTsRequest {
  /// Overlapping physical key range; empty means all regions on the store.
  #[prost(message, optional, tag = "1")]
  pub key_range: Option<KeyRange>,
}

/// Response of `tikvpb.Tikv/GetStoreSafeTS`.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct StoreSafeTsResponse {
  /// Minimal safe timestamp across matching regions on the store.
  #[prost(uint64, tag = "1")]
  pub safe_ts: u64,
}

/// Execution details shared by write responses.
#[derive(Clone, PartialEq, Message)]
pub struct ExecDetailsV2 {
  /// Legacy time detail.
  #[prost(message, optional, tag = "1")]
  pub time_detail: Option<TimeDetail>,
  /// Scan detail.
  #[prost(message, optional, tag = "2")]
  pub scan_detail_v2: Option<ScanDetailV2>,
  /// Raftstore write detail.
  #[prost(message, optional, tag = "3")]
  pub write_detail: Option<WriteDetail>,
  /// Nanosecond time detail.
  #[prost(message, optional, tag = "4")]
  pub time_detail_v2: Option<TimeDetailV2>,
}

/// One command of a batch request.
#[derive(Clone, PartialEq, Oneof)]
pub enum BatchCmd {
  /// Point read.
  #[prost(message, tag = "1")]
  Get(GetRequest),
  /// Range scan.
  #[prost(message, tag = "2")]
  Scan(ScanRequest),
  /// Prewrite.
  #[prost(message, tag = "3")]
  Prewrite(PrewriteRequest),
  /// Commit.
  #[prost(message, tag = "4")]
  Commit(CommitRequest),
  /// Cleanup.
  #[prost(message, tag = "6")]
  Cleanup(CleanupRequest),
  /// Batch read.
  #[prost(message, tag = "7")]
  BatchGet(BatchGetRequest),
  /// Batch rollback.
  #[prost(message, tag = "8")]
  BatchRollback(BatchRollbackRequest),
  /// Lock scan.
  #[prost(message, tag = "9")]
  ScanLock(ScanLockRequest),
  /// Lock resolution.
  #[prost(message, tag = "10")]
  ResolveLock(ResolveLockRequest),
  /// Range deletion.
  #[prost(message, tag = "12")]
  DeleteRange(DeleteRangeRequest),
  /// Coprocessor request.
  #[prost(message, tag = "22")]
  Coprocessor(Request),
  /// Pessimistic lock.
  #[prost(message, tag = "23")]
  PessimisticLock(PessimisticLockRequest),
  /// Pessimistic rollback.
  #[prost(message, tag = "24")]
  PessimisticRollback(PessimisticRollbackRequest),
  /// Transaction status check.
  #[prost(message, tag = "25")]
  CheckTxnStatus(CheckTxnStatusRequest),
  /// Transaction heartbeat.
  #[prost(message, tag = "26")]
  TxnHeartBeat(TxnHeartBeatRequest),
  /// Secondary lock check.
  #[prost(message, tag = "33")]
  CheckSecondaryLocks(CheckSecondaryLocksRequest),
  /// Flashback phase two.
  #[prost(message, tag = "35")]
  FlashbackToVersion(FlashbackToVersionRequest),
  /// Flashback phase one.
  #[prost(message, tag = "36")]
  PrepareFlashbackToVersion(PrepareFlashbackToVersionRequest),
  /// Pipelined flush.
  #[prost(message, tag = "37")]
  Flush(FlushRequest),
  /// Buffer batch read.
  #[prost(message, tag = "38")]
  BufferBatchGet(BufferBatchGetRequest),
  /// Health feedback request.
  #[prost(message, tag = "39")]
  GetHealthFeedback(GetHealthFeedbackRequest),
  /// Transaction status broadcast.
  #[prost(message, tag = "40")]
  BroadcastTxnStatus(BroadcastTxnStatusRequest),
  /// Test-only empty command.
  #[prost(message, tag = "255")]
  Empty(BatchCommandsEmptyRequest),
}
