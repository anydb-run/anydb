//! Backend abstraction shared by the real TiKV client and the mock cluster.

use std::{rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_flow::{AdaptiveWindow, WindowCfg};
use anydb_kv_proto::{coprocessor::KeyRange, tipb::FieldType};
use enum_dispatch::enum_dispatch;
use hipstr::LocalHipStr;
use ihash::HashSet;

use crate::{
  copr::{CoprBatch, DagPlan},
  error::{KvError, KvResult, LockedKey},
  keyspace::KeyspaceCodec,
  mock::MockTiKvClient,
  real::TiKvClient,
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
  pub mutation_li: Vec<MutationEntry>,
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
  /// Whether the request acquires a TiKV 9 shared lock instead of an exclusive
  /// pessimistic lock.
  pub is_shared: bool,
  /// Whether an active competing lock must be waited out instead of force-locked.
  ///
  /// A real server applies its own wait policy; the deterministic simulator uses
  /// this hint to model a blocking client.
  pub wait_on_active: bool,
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
}

/// Persist one pipelined DML chunk.
#[derive(Debug, Clone)]
pub struct FlushReq {
  /// Mutations of the chunk with logical keys.
  pub mutation_li: Vec<MutationEntry>,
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
  /// Encoded `tipb::DagRequest`.
  pub dag_data: Vec<u8>,
  /// Output column descriptors used to decode the response.
  pub out_field_li: Vec<FieldType>,
  /// Region tasks of this dispatch.
  pub task_li: Vec<CoprTask>,
  /// Rust-level plan the mock executes.
  pub plan: DagPlan,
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

/// Encoded key/value pair list.
pub type PairLi = Vec<(Vec<u8>, Vec<u8>)>;

/// Optional value list aligned with a key list.
pub type ValueLi = Vec<Option<Vec<u8>>>;

/// Identity and routing facts shared by every backend.
#[enum_dispatch]
pub trait KvIdentity {
  /// Configured API v2 keyspace.
  fn keyspace(&self) -> &KeyspaceCodec;
  /// Cluster identifier reported by PD.
  fn cluster_id(&self) -> u64;
}

/// Every operation the transaction, coprocessor and CDC layers need.
pub trait KvClient: KvIdentity {
  /// Allocates one timestamp.
  fn tso(&self) -> impl Future<Output = KvResult<u64>>;

  /// Reads one batch of keys.
  fn get(&self, req: GetReq) -> impl Future<Output = KvResult<ValueLi>>;

  /// Scans one range.
  fn scan(&self, req: ScanReq) -> impl Future<Output = KvResult<PairLi>>;

  /// Scans one range in descending key order.
  fn scan_reverse(&self, req: ScanReq) -> impl Future<Output = KvResult<PairLi>>;

  /// Prewrites every buffered mutation.
  fn prewrite(&self, req: PrewriteReq) -> impl Future<Output = KvResult<PrewriteResp>>;

  /// Commits one batch of keys.
  fn commit(&self, req: CommitReq) -> impl Future<Output = KvResult<CommitResp>>;

  /// Rolls back one batch of keys.
  fn rollback(&self, req: RollbackReq) -> impl Future<Output = KvResult<()>>;

  /// Acquires pessimistic locks.
  fn pessimistic_lock(
    &self,
    req: PessimisticReq,
  ) -> impl Future<Output = KvResult<PessimisticResp>>;

  /// Rolls back pessimistic locks.
  fn pessimistic_rollback(&self, req: RollbackReq) -> impl Future<Output = KvResult<()>>;

  /// Probes the secondary locks of an async-commit transaction.
  fn check_secondary_lock(
    &self,
    req: CheckSecondaryReq,
  ) -> impl Future<Output = KvResult<CheckSecondaryResp>>;

  /// Reads the status of one transaction through its primary key.
  fn check_txn_status(
    &self,
    req: CheckTxnStatusReq,
  ) -> impl Future<Output = KvResult<CheckTxnStatusResp>>;

  /// Resolves the locks of one transaction.
  fn resolve_lock(&self, req: ResolveLockReq) -> impl Future<Output = KvResult<()>>;

  /// Renews a transaction lease.
  fn heartbeat(&self, req: HeartbeatReq) -> impl Future<Output = KvResult<u64>>;

  /// Persists one pipelined DML chunk.
  fn flush(&self, req: FlushReq) -> impl Future<Output = KvResult<()>>;

  /// Reads values already flushed by the transaction.
  fn buffer_get(&self, req: BufferGetReq) -> impl Future<Output = KvResult<ValueLi>>;

  /// Queries the minimal resolved safe timestamp of one store over `[start, end)`.
  fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> impl Future<Output = KvResult<u64>>;

  /// Runs one coprocessor request.
  fn coprocessor(&self, req: CoprReq) -> impl Future<Output = KvResult<CoprBatch>>;

  /// Destroys one guarded physical range.
  fn destroy_range(&self, req: DestroyReq) -> impl Future<Output = KvResult<()>>;

  /// Splits one physical range across the region cache.
  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route>;

  /// Adaptive concurrency window of one store.
  ///
  /// A real transport shares the window with its `BatchCmdMux` feedback, so
  /// the coprocessor and KV paths throttle one store with one estimator. A
  /// backend without a shared transport gets a private window.
  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    let _ = store_id;
    Rc::new(AdaptiveWindow::new(WindowCfg::new()))
  }

  /// Whether a coprocessor request needs the protobuf-encoded plan.
  ///
  /// The in-memory simulator executes the Rust-level plan and never reads
  /// `CoprReq::dag_data`, so encoding it there is pure overhead on the hot
  /// path.
  #[inline]
  fn uses_encoded_plan(&self) -> bool {
    true
  }

  /// Ensures the routing cache covers `[start, end)` before a coprocessor
  /// dispatch. The default is a no-op for backends whose routing is complete
  /// by construction.
  fn warm_range(&self, start: &[u8], end: &[u8]) -> impl Future<Output = KvResult<()>> {
    let _ = (start, end);
    async { Ok(()) }
  }

  /// Number of distinct regions covering the routing probe.
  ///
  /// The probe is keyed by logical mutations, so the default packs every key
  /// and counts the regions the backend routes the whole range through.
  /// Returns `usize::MAX` when routing is unknown so the caller can warm it
  /// through PD first. A backend with an authoritative cache overrides the
  /// walk to answer in one pass.
  fn region_cnt(&self, route_li: &[MutationEntry]) -> usize {
    if route_li.is_empty() {
      return usize::MAX;
    }
    let mut begin: Option<Vec<u8>> = None;
    let mut end: Option<Vec<u8>> = None;
    for entry in route_li {
      let physical = self.keyspace().pack_key(&entry.key);
      if begin.as_ref().is_none_or(|cur| physical < *cur) {
        begin = Some(physical.clone());
      }
      if end.as_ref().is_none_or(|cur| physical >= *cur) {
        end = Some(physical);
      }
    }
    let (Some(begin), Some(mut end)) = (begin, end) else {
      return usize::MAX;
    };
    end.push(0);
    let id_set: HashSet<u64> = self
      .route(&begin, &end)
      .into_iter()
      .map(|route| route.region_id)
      .collect();
    if id_set.is_empty() {
      usize::MAX
    } else {
      id_set.len().max(1)
    }
  }

  /// Warms routing metadata for the probe and reports the region count.
  ///
  /// The default backend is complete by construction, so it answers directly;
  /// clients that resolve regions through PD override the walk.
  fn warm_region_cnt(&self, route_li: &[MutationEntry]) -> impl Future<Output = KvResult<usize>> {
    let cnt = self.region_cnt(route_li);
    async move { Ok(cnt) }
  }
}

/// Backend selected at connect time.
#[derive(Clone)]
#[enum_dispatch(KvIdentity)]
pub enum KvBackend {
  /// Real TiKV cluster over gRPC.
  TiKv(TiKvClient),
  /// Deterministic in-memory simulator.
  Mock(MockTiKvClient),
}

impl KvClient for KvBackend {
  async fn tso(&self) -> KvResult<u64> {
    match self {
      Self::TiKv(client) => client.tso().await,
      Self::Mock(client) => client.tso().await,
    }
  }

  async fn get(&self, req: GetReq) -> KvResult<ValueLi> {
    match self {
      Self::TiKv(client) => client.get(req).await,
      Self::Mock(client) => client.get(req).await,
    }
  }

  async fn scan(&self, req: ScanReq) -> KvResult<PairLi> {
    match self {
      Self::TiKv(client) => client.scan(req).await,
      Self::Mock(client) => client.scan(req).await,
    }
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<PairLi> {
    match self {
      Self::TiKv(client) => client.scan_reverse(req).await,
      Self::Mock(client) => client.scan_reverse(req).await,
    }
  }

  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    match self {
      Self::TiKv(client) => client.prewrite(req).await,
      Self::Mock(client) => client.prewrite(req).await,
    }
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    match self {
      Self::TiKv(client) => client.commit(req).await,
      Self::Mock(client) => client.commit(req).await,
    }
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    match self {
      Self::TiKv(client) => client.rollback(req).await,
      Self::Mock(client) => client.rollback(req).await,
    }
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    match self {
      Self::TiKv(client) => client.pessimistic_lock(req).await,
      Self::Mock(client) => client.pessimistic_lock(req).await,
    }
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    match self {
      Self::TiKv(client) => client.pessimistic_rollback(req).await,
      Self::Mock(client) => client.pessimistic_rollback(req).await,
    }
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    match self {
      Self::TiKv(client) => client.check_secondary_lock(req).await,
      Self::Mock(client) => client.check_secondary_lock(req).await,
    }
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    match self {
      Self::TiKv(client) => client.check_txn_status(req).await,
      Self::Mock(client) => client.check_txn_status(req).await,
    }
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    match self {
      Self::TiKv(client) => client.resolve_lock(req).await,
      Self::Mock(client) => client.resolve_lock(req).await,
    }
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    match self {
      Self::TiKv(client) => client.heartbeat(req).await,
      Self::Mock(client) => client.heartbeat(req).await,
    }
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    match self {
      Self::TiKv(client) => client.flush(req).await,
      Self::Mock(client) => client.flush(req).await,
    }
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<ValueLi> {
    match self {
      Self::TiKv(client) => client.buffer_get(req).await,
      Self::Mock(client) => client.buffer_get(req).await,
    }
  }

  async fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    match self {
      Self::TiKv(client) => {
        client
          .get_store_safe_ts(store_id, start, end, budget, now)
          .await
      }
      Self::Mock(client) => {
        client
          .get_store_safe_ts(store_id, start, end, budget, now)
          .await
      }
    }
  }

  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    match self {
      Self::TiKv(client) => client.coprocessor(req).await,
      Self::Mock(client) => client.coprocessor(req).await,
    }
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    match self {
      Self::TiKv(client) => client.destroy_range(req).await,
      Self::Mock(client) => client.destroy_range(req).await,
    }
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    match self {
      Self::TiKv(client) => client.route(start, end),
      Self::Mock(client) => client.route(start, end),
    }
  }

  fn uses_encoded_plan(&self) -> bool {
    match self {
      Self::TiKv(client) => client.uses_encoded_plan(),
      Self::Mock(client) => client.uses_encoded_plan(),
    }
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    match self {
      Self::TiKv(client) => client.window(store_id),
      Self::Mock(client) => client.window(store_id),
    }
  }

  async fn warm_range(&self, start: &[u8], end: &[u8]) -> KvResult<()> {
    match self {
      Self::TiKv(client) => client.warm_range(start, end).await,
      Self::Mock(client) => client.warm_range(start, end).await,
    }
  }

  fn region_cnt(&self, route_li: &[MutationEntry]) -> usize {
    match self {
      Self::TiKv(client) => client.region_cnt(route_li),
      Self::Mock(client) => client.region_cnt(route_li),
    }
  }

  async fn warm_region_cnt(&self, route_li: &[MutationEntry]) -> KvResult<usize> {
    match self {
      Self::TiKv(client) => client.warm_region_cnt(route_li).await,
      Self::Mock(client) => client.warm_region_cnt(route_li).await,
    }
  }
}
