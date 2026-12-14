//! Request and response values exchanged with a KV backend.

use std::{rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_kv_proto::{coprocessor::KeyRange, tipb::FieldType};
use hipstr::LocalHipStr;

use crate::{
  error::{KvError, KvResult, LockedKey},
  txn::{MutationEntry, ReadMode},
};

/// Read one batch of keys at a snapshot.
#[derive(Debug, Clone)]
pub struct GetReq {
  /// Logical keys to read.
  pub key_li: Vec<Vec<u8>>,
  /// Snapshot timestamp.
  pub ts: u64,
  /// Read routing mode.
  pub mode: ReadMode,
  /// Remaining statement budget.
  pub budget: TimeoutBudget,
  /// Monotonic reading of the budget.
  pub now: Instant,
  /// Metrics label of the request source; `internal_*` work is not billed.
  pub request_source: Option<LocalHipStr<'static>>,
}

/// Scan one logical range at a snapshot.
#[derive(Debug, Clone)]
pub struct ScanReq {
  /// Inclusive logical begin.
  pub begin: Vec<u8>,
  /// Exclusive logical end; empty means the keyspace bound.
  pub end: Vec<u8>,
  /// Maximum pair count.
  pub limit: u32,
  /// Snapshot timestamp.
  pub ts: u64,
  /// Read routing mode.
  pub mode: ReadMode,
  /// Follower-read hedge threshold in milliseconds.
  pub busy_threshold_ms: u32,
  /// Skip filling the block cache.
  pub not_fill_cache: bool,
  /// Metrics label of the request source.
  pub request_source: LocalHipStr<'static>,
  /// Remaining statement budget.
  pub budget: TimeoutBudget,
  /// Monotonic reading of the budget.
  pub now: Instant,
}

/// Prewrite every buffered mutation.
#[derive(Debug, Clone)]
pub struct PrewriteReq {
  /// Buffered mutations with logical keys.
  ///
  /// The list is shared with the transaction state so a failed prewrite can
  /// restore the buffer without cloning every mutation.
  pub mutation_li: Rc<Vec<MutationEntry>>,
  /// Primary logical key.
  pub primary: Vec<u8>,
  /// Secondary logical keys for async commit.
  pub secondary_li: Vec<Vec<u8>>,
  /// Transaction start timestamp.
  pub start_ts: u64,
  /// Lock lease in milliseconds.
  pub lock_ttl: u64,
  /// Total keys of the transaction.
  pub txn_size: u64,
  /// Client-selected minimum commit timestamp for async commit.
  pub min_commit_ts: u64,
  /// Whether one-phase commit may be attempted.
  pub try_one_pc: bool,
  /// Whether async commit may be attempted.
  pub use_async_commit: bool,
  /// Async commit upper bound.
  pub max_commit_ts: u64,
  /// `for_update_ts` of a pessimistic transaction.
  pub for_update_ts: u64,
  /// Transaction source marker.
  pub txn_source: u64,
  /// Remaining statement budget.
  pub budget: TimeoutBudget,
  /// Monotonic reading of the budget.
  pub now: Instant,
  /// Metrics label of the request source; `internal_*` work is not billed.
  pub request_source: Option<LocalHipStr<'static>>,
}

/// Result of one prewrite round.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PrewriteResp {
  /// Minimum commit timestamp requested by the regions.
  pub min_commit_ts: u64,
  /// Commit timestamp assigned by one-phase commit, or zero.
  pub one_pc_commit_ts: u64,
  /// Commit timestamp reported when an undetermined prewrite already committed.
  pub already_committed_ts: u64,
  /// Number of regions that participated.
  pub region_cnt: usize,
}

/// One `WakeUpModeForceLock` acquisition result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForceLockResult {
  /// Logical key acquired through the force-lock wake-up path.
  pub key: Vec<u8>,
  /// Value observed under the conflicting lock.
  pub value: Option<Vec<u8>>,
  /// Conflict timestamp reported by TiKV.
  pub conflict_ts: u64,
}

/// Acquire pessimistic locks.
#[derive(Debug, Clone)]
pub struct PessimisticReq {
  /// Logical keys to lock.
  pub key_li: Vec<Vec<u8>>,
  /// Keys this transaction already holds; the backend must not release them
  /// when the request is cancelled or fails.
  pub held_key_li: Vec<Vec<u8>>,
  /// Primary logical key.
  pub primary: Vec<u8>,
  /// Transaction start timestamp.
  pub start_ts: u64,
  /// Lock lease in milliseconds.
  pub lock_ttl: u64,
  /// `for_update_ts` to attach.
  pub for_update_ts: u64,
  /// Server-side wait budget; `-1` means `NOWAIT`.
  pub wait_timeout: i64,
  /// Force-lock wake-up mode for a single key.
  pub force_single: bool,
  /// Return the current value through `LockedWithConflict`.
  pub return_value: bool,
  /// Whether this is the first lock of the transaction.
  pub first_lock: bool,
  /// Whether the request acquires a shared lock instead of an exclusive
  /// pessimistic lock.
  pub is_shared: bool,
  /// Remaining statement budget.
  pub budget: TimeoutBudget,
  /// Monotonic reading of the budget.
  pub now: Instant,
  /// Metrics label of the request source; `internal_*` work is not billed.
  pub request_source: Option<LocalHipStr<'static>>,
}

/// Result of one pessimistic lock round.
#[derive(Debug, Clone, Default)]
pub struct PessimisticResp {
  /// Values returned by force-lock for each key.
  pub value_li: Vec<Option<Vec<u8>>>,
  /// Conflicts reported through `LockedWithConflict`.
  pub conflict_li: Vec<LockedKey>,
  /// Keys acquired through the force-lock path.
  pub force_li: Vec<ForceLockResult>,
}

/// Commit a set of keys.
#[derive(Debug, Clone)]
pub struct CommitReq {
  /// Logical keys to commit.
  pub key_li: Vec<Vec<u8>>,
  /// Transaction start timestamp.
  pub start_ts: u64,
  /// Commit timestamp.
  pub commit_ts: u64,
  /// Primary logical key.
  pub primary: Vec<u8>,
  /// Remaining statement budget.
  pub budget: TimeoutBudget,
  /// Monotonic reading of the budget.
  pub now: Instant,
  /// Metrics label of the request source; `internal_*` work is not billed.
  pub request_source: Option<LocalHipStr<'static>>,
}

/// Result of one commit round.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CommitResp {
  /// Commit timestamp actually applied by TiKV.
  pub commit_ts: u64,
}

/// Roll back a set of keys.
#[derive(Debug, Clone)]
pub struct RollbackReq {
  /// Logical keys to roll back.
  pub key_li: Vec<Vec<u8>>,
  /// Transaction start timestamp.
  pub start_ts: u64,
  /// `for_update_ts` of a pessimistic transaction.
  ///
  /// TiKV releases a pessimistic lock only when `lock.for_update_ts` is not
  /// greater than this value, so a bumped `for_update_ts` must be echoed here.
  pub for_update_ts: u64,
  /// Remaining statement budget.
  pub budget: TimeoutBudget,
  /// Monotonic reading of the budget.
  pub now: Instant,
}

/// Ask TiKV for the status of one transaction through its primary key.
#[derive(Debug, Clone)]
pub struct CheckTxnStatusReq {
  /// Physical primary key, already keyspace-prefixed.
  pub primary: Vec<u8>,
  /// Start timestamp of the transaction being resolved.
  pub lock_ts: u64,
  /// Start timestamp of the resolving transaction.
  pub caller_start_ts: u64,
  /// Current physical timestamp.
  pub current_ts: u64,
  /// Write a rollback tombstone when the lock is already gone.
  pub rollback_if_not_exist: bool,
  /// Resolve a pessimistic lock as well.
  pub resolving_pessimistic_lock: bool,
  /// Verify that the found lock really is the primary.
  pub verify_is_primary: bool,
  /// Remaining statement budget.
  pub budget: TimeoutBudget,
  /// Monotonic reading of the budget.
  pub now: Instant,
}

/// Result of one transaction status probe.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CheckTxnStatusResp {
  /// Remaining lease of a still-active lock.
  pub lock_ttl: u64,
  /// Commit timestamp when the transaction already committed.
  pub commit_ts: u64,
  /// Action taken by TiKV as `kvrpcpb::Action`.
  pub action: i32,
  /// Lock details when the transaction is still running.
  pub lock: Option<LockedKey>,
}

/// Resolve the locks of one transaction.
#[derive(Debug, Clone)]
pub struct ResolveLockReq {
  /// Physical primary key, used to route the transaction-wide resolution RPC.
  pub primary: Vec<u8>,
  /// Physical blocking key whose region must also be resolved.
  ///
  /// A large transaction is resolved transaction-wide on the primary region,
  /// but the write path must still clear the lock it actually hit, which may
  /// live in another region.
  pub blocking_key: Vec<u8>,
  /// Physical keys to resolve; non-empty selects a per-key `ResolveLock`.
  pub key_li: Vec<Vec<u8>>,
  /// Start timestamp of the transaction being resolved.
  pub start_ts: u64,
  /// Commit timestamp; zero rolls the transaction back.
  pub commit_ts: u64,
  /// Remaining statement budget.
  pub budget: TimeoutBudget,
  /// Monotonic reading of the budget.
  pub now: Instant,
}

/// Renew the lease of a transaction.
#[derive(Debug, Clone)]
pub struct HeartbeatReq {
  /// Primary logical key.
  pub primary: Vec<u8>,
  /// Transaction start timestamp.
  pub start_ts: u64,
  /// Requested lease in milliseconds.
  pub ttl: u64,
  /// Remaining statement budget.
  pub budget: TimeoutBudget,
  /// Monotonic reading of the budget.
  pub now: Instant,
  /// Metrics label of the request source; `internal_*` work is not billed.
  pub request_source: Option<LocalHipStr<'static>>,
}

/// Persist one pipelined DML chunk.
#[derive(Debug, Clone)]
pub struct FlushReq {
  /// Mutations of the chunk with logical keys.
  ///
  /// The list is shared with the transaction state so an in-flight flush and a
  /// failed flush never require a full mutation-list clone.
  pub mutation_li: Rc<Vec<MutationEntry>>,
  /// Primary logical key.
  pub primary: Vec<u8>,
  /// Transaction start timestamp.
  pub start_ts: u64,
  /// Strictly increasing flush generation.
  pub generation: u64,
  /// Minimum commit timestamp requested by the client.
  pub min_commit_ts: u64,
  /// Lock lease in milliseconds.
  pub lock_ttl: u64,
  /// Remaining statement budget.
  pub budget: TimeoutBudget,
  /// Monotonic reading of the budget.
  pub now: Instant,
  /// Metrics label of the request source; `internal_*` work is not billed.
  pub request_source: Option<LocalHipStr<'static>>,
}

/// Read values already flushed by the current pipelined transaction.
#[derive(Debug, Clone)]
pub struct BufferGetReq {
  /// Logical keys to read.
  pub key_li: Vec<Vec<u8>>,
  /// Transaction start timestamp.
  pub start_ts: u64,
  /// Remaining statement budget.
  pub budget: TimeoutBudget,
  /// Monotonic reading of the budget.
  pub now: Instant,
  /// Metrics label of the request source; `internal_*` work is not billed.
  pub request_source: Option<LocalHipStr<'static>>,
}

/// Probe secondary locks of an async-commit transaction.
#[derive(Debug, Clone)]
pub struct CheckSecondaryReq {
  /// Physical secondary keys to probe, already keyspace-prefixed.
  pub key_li: Vec<Vec<u8>>,
  /// Transaction start timestamp.
  pub start_ts: u64,
  /// Remaining statement budget.
  pub budget: TimeoutBudget,
  /// Monotonic reading of the budget.
  pub now: Instant,
}

/// Result of a secondary lock probe.
#[derive(Debug, Clone, Default)]
pub struct CheckSecondaryResp {
  /// Locks still present on the probed keys.
  pub lock_li: Vec<LockedKey>,
  /// Commit timestamp reported by the primary when already committed.
  pub commit_ts: u64,
}

/// Routing of one physical sub-range to a region and its leader store.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Route {
  /// Inclusive physical start.
  pub start: Vec<u8>,
  /// Exclusive physical end.
  pub end: Vec<u8>,
  /// Region serving the sub-range.
  pub region_id: u64,
  /// Store serving the region leader.
  pub store_id: u64,
}

/// Destroy one guarded physical range on every replica store.
#[derive(Debug, Clone)]
pub struct DestroyReq {
  start: Vec<u8>,
  end: Vec<u8>,
  budget: TimeoutBudget,
  now: Instant,
}

impl DestroyReq {
  /// Builds a guarded range destruction request.
  ///
  /// The caller must have already validated the keyspace and system-table
  /// guard; this constructor only rejects an empty or inverted range.
  pub fn new(start: Vec<u8>, end: Vec<u8>, budget: TimeoutBudget, now: Instant) -> KvResult<Self> {
    if start.is_empty() || end.is_empty() || start >= end {
      return Err(KvError::UnsafeDestroyRejected(
        "destroy range must be a non-empty half-open interval",
      ));
    }
    Ok(Self {
      start,
      end,
      budget,
      now,
    })
  }

  /// Inclusive physical start.
  #[inline]
  pub fn start(&self) -> &[u8] {
    &self.start
  }

  /// Exclusive physical end.
  #[inline]
  pub fn end(&self) -> &[u8] {
    &self.end
  }

  /// Remaining statement budget.
  #[inline]
  pub const fn budget(&self) -> TimeoutBudget {
    self.budget
  }

  /// Monotonic reading of the budget.
  #[inline]
  pub const fn now(&self) -> Instant {
    self.now
  }
}

/// One region task of a coprocessor dispatch.
#[derive(Debug, Clone, PartialEq)]
pub struct CoprTask {
  /// Target region.
  pub region_id: u64,
  /// Leader store.
  pub store_id: u64,
  /// Physical range of the task.
  pub range: KeyRange,
}

/// One coprocessor dispatch built by [`crate::copr::CoprClient`].
#[derive(Debug, Clone)]
pub struct CoprReq {
  /// Encoded `tipb::DagRequest` shared by every region of one query.
  ///
  /// The scheduler encodes the plan once and clones this handle per region
  /// round, so a dispatch never re-serialises the plan.
  pub dag_data: Rc<[u8]>,
  /// Output column descriptors used to decode the response.
  pub out_field_li: Vec<FieldType>,
  /// Region tasks of this dispatch.
  pub task_li: Vec<CoprTask>,
  /// Whether the plan scans an index in descending order.
  pub desc: bool,
  /// Snapshot timestamp.
  pub start_ts: u64,
  /// Page size; zero disables paging.
  pub paging_size: u64,
  /// Whether the request may use the coprocessor cache.
  pub is_cache_enabled: bool,
  /// Cached response version check (`0` skips version check).
  pub cache_if_match_version: u64,
  /// Coprocessor request type (`REQ_TYPE_DAG` or `REQ_TYPE_ANALYZE`).
  pub req_type: i64,
  /// Whether this dispatch targets exactly one region.
  pub single_region: bool,
  /// Whether the backend must return at most one page and report the rest.
  pub single_page: bool,
  /// Read routing mode.
  pub read_mode: ReadMode,
  /// Follower-read hedge threshold in milliseconds.
  pub busy_threshold_ms: u32,
  /// Skip filling the block cache.
  pub not_fill_cache: bool,
  /// Metrics label of the request source.
  pub request_source: LocalHipStr<'static>,
  /// Remaining statement budget.
  pub budget: TimeoutBudget,
  /// Monotonic reading of the budget.
  pub now: Instant,
}

impl CoprReq {
  /// Shared encoded plan body of this dispatch.
  #[inline]
  pub fn dag_body(&self) -> &[u8] {
    &self.dag_data
  }

  /// Owned plan body of one wire message.
  ///
  /// The protobuf `data` field owns its bytes, so each RPC needs one owned
  /// buffer. Every layer above shares the single encode through `Rc` instead
  /// of re-encoding or duplicating the plan per region.
  #[inline]
  pub fn wire_dag_body(&self) -> Vec<u8> {
    self.dag_body().to_vec()
  }
}
