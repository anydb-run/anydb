//! Deterministic in-memory TiKV 9, PD, keyspace and CDC simulator.
//!
//! Multiple [`MockTiKvClient`] instances with different API v2 keyspaces can
//! share one cluster, so multi-tenant isolation is exercised end to end. The
//! simulator keeps real MVCC versions, pessimistic locks, V2 safe points and a
//! committed-change log for CDC.

use anydb_kv::TiKvTxn;
mod client;
mod cluster;
mod copr;
mod eval;
mod route;
mod route_util;
mod txn_rpc;

use std::{cell::RefCell, collections::BTreeMap, ops::Bound, rc::Rc};

use anydb_base::{KeyspaceId, Tso};
use anydb_kv::{
  CdcPollReq, CdcPollResp, CdcSource, ClusterBackend, CoprRow, GcBarrier, GcCoordinator, GcPd,
  GcState, KeyspaceCodec, KeyspaceSource, KvError, KvResult, LockedKey, MutOp, MutationEntry,
  TsoAlloc, TsoSource, TxnSafePointAdvance,
};
use anydb_kv_proto::{cdcpb, keyspacepb::KeyspaceMeta, kvrpcpb};
use anydb_tuple::decode_memcmp;
pub use client::MockTiKvClient;
use ihash::HashMap;
use smallvec::SmallVec;

/// Encoded key/value pair list.
pub type PairLi = Vec<(Vec<u8>, Vec<u8>)>;

/// Optional value list aligned with a key list.
pub type ValueLi = Vec<Option<Vec<u8>>>;

/// Bounded commit-history cap in [`MockCluster`] so long-running sessions stay bounded.
const MOCK_COMMIT_CAP: usize = 16_384;
/// Bounded call-log cap for observability slices in [`MockCluster`].
const MOCK_LOG_CAP: usize = 4_096;

/// One MVCC timestamp-value pair for a mock physical key.
type VersionEntry = (u64, Option<Vec<u8>>);

/// Borrowed MVCC version entry and its commit timestamp.
type VersionRef<'a> = (u64, &'a Option<Vec<u8>>);

/// One data mutation already decided by an async commit.
type DecidedEntry = (u64, Option<Vec<u8>>);

/// MVCC versions of one physical key sorted ascending by timestamp.
#[derive(Default)]
struct VersionLi(SmallVec<[VersionEntry; 2]>);

impl VersionLi {
  /// Newest version at or below `ts`, including its own commit timestamp.
  #[inline]
  fn latest_entry_at(&self, ts: u64) -> Option<VersionRef<'_>> {
    if self.0.len() <= 8 {
      for (ver_ts, val) in self.0.iter().rev() {
        if *ver_ts <= ts {
          return Some((*ver_ts, val));
        }
      }
      return None;
    }
    let idx = self.0.partition_point(|(ver_ts, _)| *ver_ts <= ts);
    idx.checked_sub(1).map(|i| (self.0[i].0, &self.0[i].1))
  }

  #[inline]
  fn latest_at(&self, ts: u64) -> Option<&Vec<u8>> {
    self.latest_entry_at(ts).and_then(|(_, val)| val.as_ref())
  }

  #[inline]
  fn has_after(&self, ts: u64) -> bool {
    self.0.last().is_some_and(|(ver_ts, _)| *ver_ts > ts)
  }

  #[inline]
  fn max_ts_after(&self, ts: u64) -> Option<u64> {
    self
      .0
      .last()
      .and_then(|(ver_ts, _)| (*ver_ts > ts).then_some(*ver_ts))
  }

  #[inline]
  fn insert(&mut self, ts: u64, value: Option<Vec<u8>>) {
    if let Some((last_ts, last_val)) = self.0.last_mut() {
      if *last_ts < ts {
        self.0.push((ts, value));
        return;
      }
      if *last_ts == ts {
        *last_val = value;
        return;
      }
    } else {
      self.0.push((ts, value));
      return;
    }
    match self.0.binary_search_by_key(&ts, |(ver_ts, _)| *ver_ts) {
      Ok(idx) => self.0[idx].1 = value,
      Err(idx) => self.0.insert(idx, (ts, value)),
    }
  }
}

/// Keys flushed or prewritten by one transaction, in key order.
type TxnWriteMap = BTreeMap<Vec<u8>, Option<Vec<u8>>>;

/// GC barriers keyed by keyspace and identifier.
type BarrierMap = BTreeMap<(u32, String), (u64, i64)>;

/// Holders of one physical key; more than one only for shared locks.
type LockHolderLi = Vec<MockLock>;

/// One committed write list.
pub type WriteLi = Vec<(Vec<u8>, Option<Vec<u8>>)>;

/// One region tracked by the simulator.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MockRegion {
  /// Region identifier.
  pub id: u64,
  /// Leader store.
  pub store_id: u64,
  /// Inclusive start key.
  pub start_key: Vec<u8>,
  /// Exclusive end key; empty means unbounded.
  pub end_key: Vec<u8>,
}

impl MockRegion {
  /// Whether `key` is inside the region.
  fn contains(&self, key: &[u8]) -> bool {
    key >= self.start_key.as_slice() && (self.end_key.is_empty() || key < self.end_key.as_slice())
  }

  /// Whether the region overlaps `[start, end)`.
  fn overlaps(&self, start: &[u8], end: &[u8]) -> bool {
    (self.end_key.is_empty() || start < self.end_key.as_slice())
      && (end.is_empty() || self.start_key.as_slice() < end)
  }
}

/// A lock held by one transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MockLock {
  /// Owning transaction start timestamp.
  pub start_ts: u64,
  /// Primary key.
  pub primary: Vec<u8>,
  /// Lease in milliseconds.
  pub ttl_ms: u64,
  /// `for_update_ts` attached to a pessimistic lock.
  pub for_update_ts: u64,
  /// Value written by the owner, when known.
  pub value: Option<Vec<u8>>,
  /// Lock kind as `kvrpcpb::Op`.
  pub lock_type: i32,
  /// Minimum commit timestamp carried by an async-commit lock.
  pub min_commit_ts: u64,
  /// Whether the owning transaction uses async commit.
  pub use_async_commit: bool,
  /// Secondary keys of an async-commit transaction.
  pub secondary_li: Vec<Vec<u8>>,
  /// Number of keys in the owning transaction.
  pub txn_size: u64,
}

impl MockLock {
  /// Whether this holder is a shared lock.
  #[inline]
  fn is_shared(&self) -> bool {
    self.lock_type == kvrpcpb::Op::SharedLock as i32
  }

  /// Commit timestamp an async-commit lock already decided, if any.
  ///
  /// TiKV resolves a lock left behind by an async-commit transaction through
  /// the primary's `min_commit_ts`: once that timestamp is readable the
  /// prewritten value is committed even if the secondary commit record has not
  /// been written yet. Lock-only mutations carry no data change and are
  /// skipped.
  #[inline]
  fn async_commit_ts(&self) -> Option<u64> {
    let writes_data =
      self.lock_type == kvrpcpb::Op::Put as i32 || self.lock_type == kvrpcpb::Op::Del as i32;
    (self.use_async_commit && writes_data && self.min_commit_ts != 0).then_some(self.min_commit_ts)
  }

  /// Data mutation an async commit already made visible at `ts`.
  #[inline]
  fn async_commit_entry(&self, ts: u64) -> Option<DecidedEntry> {
    self
      .async_commit_ts()
      .filter(|commit_ts| *commit_ts <= ts)
      .map(|commit_ts| (commit_ts, self.value.clone()))
  }

  /// Builds the client view of this lock.
  fn view(&self, key: &[u8]) -> LockedKey {
    LockedKey {
      key: key.to_vec(),
      lock_ts: self.start_ts,
      primary: self.primary.clone(),
      ttl: self.ttl_ms,
      lock_type: self.lock_type,
      min_commit_ts: self.min_commit_ts,
      use_async_commit: self.use_async_commit,
      secondary_li: self.secondary_li.clone(),
      txn_size: self.txn_size,
      for_update_ts: self.for_update_ts,
      shared_lock_li: Vec::new(),
    }
  }
}

/// Value of `key` visible at `ts`, including pending async-commit mutations.
fn visible_value_at(state: &ClusterState, key: &[u8], ts: u64) -> Option<Vec<u8>> {
  let committed = state
    .data
    .get(key)
    .and_then(|version_li| version_li.latest_entry_at(ts));
  let pending = state.lock.get(key).and_then(|holder_li| {
    holder_li
      .iter()
      .filter_map(|lock| lock.async_commit_entry(ts))
      .max_by_key(|(commit_ts, _)| *commit_ts)
  });
  match (committed, pending) {
    (Some((committed_ts, value)), Some((commit_ts, pending_value))) => {
      if commit_ts > committed_ts {
        pending_value
      } else {
        value.clone()
      }
    }
    (Some((_, value)), None) => value.clone(),
    (None, Some((_, pending_value))) => pending_value,
    (None, None) => None,
  }
}

/// Inserts or refreshes one holder of a key.
fn insert_holder(holder_li: &mut LockHolderLi, lock: MockLock) {
  match holder_li
    .iter_mut()
    .find(|holder| holder.start_ts == lock.start_ts)
  {
    Some(slot) => *slot = lock,
    None => holder_li.push(lock),
  }
}

/// One old/new change of a committed transaction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MockChange {
  /// Physical key.
  pub key: Vec<u8>,
  /// Value before the commit.
  pub old: Option<Vec<u8>>,
  /// Value after the commit.
  pub new: Option<Vec<u8>>,
}

/// One committed transaction retained for CDC.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MockCommit {
  /// Start timestamp.
  pub start_ts: u64,
  /// Commit timestamp.
  pub commit_ts: u64,
  /// Transaction source marker.
  pub txn_source: u64,
  /// Per-key changes.
  pub change_li: Vec<MockChange>,
}

/// One dispatched coprocessor call observed by tests.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MockCoprCall {
  /// Page size carried by the request.
  pub paging_size: u64,
  /// Whether the cache flag was set.
  pub is_cache_enabled: bool,
  /// Whether the dispatch used one region.
  pub single_region: bool,
  /// Number of batched store tasks.
  pub task_cnt: usize,
  /// Store that received the call.
  pub store_id: u64,
}

/// Mutable state shared by every handle of one mock cluster.
struct ClusterState {
  cluster_id: u64,
  physical_ms: u64,
  logical: u64,
  tso_batch_cnt: u64,
  data: BTreeMap<Vec<u8>, VersionLi>,
  lock: BTreeMap<Vec<u8>, LockHolderLi>,
  region: BTreeMap<Vec<u8>, MockRegion>,
  region_gen: u64,
  next_region_id: u64,
  keyspace: BTreeMap<String, KeyspaceMeta>,
  next_keyspace_id: u32,
  txn_buffer: HashMap<u64, TxnWriteMap>,
  prewrite: HashMap<u64, TxnWriteMap>,
  prewrite_txn_source: HashMap<u64, u64>,
  /// Committed transactions ordered by `(commit_ts, start_ts, sequence)`.
  commit_map: BTreeMap<(u64, u64, u64), MockCommit>,
  /// Commit timestamp of every committed transaction, keyed by start timestamp.
  commit_by_start: HashMap<u64, u64>,
  /// Monotonic tie-breaker for commits sharing one timestamp.
  commit_seq: u64,
  gc_safe_point: BTreeMap<u32, u64>,
  txn_safe_point: BTreeMap<u32, u64>,
  barrier_map: BarrierMap,
  copr_call_li: Vec<MockCoprCall>,
  table_li: BTreeMap<i64, Vec<CoprRow>>,
  destroy_li: PairLi,
  stale_not_ready: bool,
  stale_fallback_cnt: u64,
  slow_score: i32,
  lock_force_single: bool,
  lock_cnt: u64,
  prewrite_call_cnt: u64,
  commit_call_cnt: u64,
  scan_call_cnt: u64,
  internal_ddl_scan_cnt: u64,
  scan_limit_li: Vec<u32>,
  one_pc_enabled: bool,
  conflict_once: bool,
  /// Retryable failures consumed by the next prewrite calls.
  prewrite_error_li: Vec<KvError>,
}

/// Shared deterministic cluster.
#[derive(Clone)]
pub struct MockCluster {
  state: Rc<RefCell<ClusterState>>,
}

impl Default for MockCluster {
  fn default() -> Self {
    Self::new()
  }
}

impl KeyspaceSource for MockCluster {
  async fn load_keyspace(&self, name: &str) -> KvResult<Option<KeyspaceMeta>> {
    Ok(self.state.borrow().keyspace.get(name).cloned())
  }

  async fn create_keyspace(&self, name: &str) -> KvResult<()> {
    self.add_keyspace(name);
    Ok(())
  }
}

impl TsoSource for MockCluster {
  async fn tso_batch(&self, count: u32) -> KvResult<TsoAlloc> {
    Ok(self.tso_count(count))
  }
}

impl GcPd for MockCluster {
  async fn get_gc_state(&self, keyspace_id: u32) -> KvResult<GcState> {
    KeyspaceId::new(keyspace_id)?;
    let state = self.state.borrow();
    let barrier_li = state
      .barrier_map
      .range((keyspace_id, String::new())..)
      .take_while(|((ks, _), _)| *ks == keyspace_id)
      .map(|((_, id), (ts, ttl))| GcBarrier {
        barrier_id: id.clone(),
        barrier_ts: *ts,
        ttl_second: *ttl,
      })
      .collect();
    Ok(GcState {
      is_keyspace_level_gc: true,
      txn_safe_point: state.txn_safe_point.get(&keyspace_id).copied().unwrap_or(0),
      gc_safe_point: state.gc_safe_point.get(&keyspace_id).copied().unwrap_or(0),
      barrier_li,
    })
  }

  async fn advance_txn_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
  ) -> KvResult<TxnSafePointAdvance> {
    KeyspaceId::new(keyspace_id)?;
    let mut state = self.state.borrow_mut();
    let old = state.txn_safe_point.get(&keyspace_id).copied().unwrap_or(0);
    let floor = state
      .barrier_map
      .range((keyspace_id, String::new())..)
      .take_while(|((ks, _), _)| *ks == keyspace_id)
      .map(|(_, (ts, _))| *ts)
      .min()
      .unwrap_or(target);
    let next = target.min(floor);
    let new = old.max(next);
    state.txn_safe_point.insert(keyspace_id, new);
    // The simulated GC safe point follows the transaction safe point, as PD 9
    // derives it from `gc_life_time` once no barrier pins it back.
    let gc = state.gc_safe_point.entry(keyspace_id).or_insert(0);
    *gc = (*gc).max(new);
    Ok(TxnSafePointAdvance {
      old_txn_safe_point: old,
      new_txn_safe_point: new,
      blocker_description: if new < target {
        String::from("gc barrier blocks the transaction safe point")
      } else {
        String::new()
      },
    })
  }

  async fn set_gc_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_second: i64,
  ) -> KvResult<GcBarrier> {
    KeyspaceId::new(keyspace_id)?;
    GcCoordinator::validate_service_id(keyspace_id, barrier_id)?;
    let mut state = self.state.borrow_mut();
    state.barrier_map.insert(
      (keyspace_id, barrier_id.to_owned()),
      (barrier_ts, ttl_second),
    );
    Ok(GcBarrier {
      barrier_id: barrier_id.to_owned(),
      barrier_ts,
      ttl_second,
    })
  }

  async fn delete_gc_barrier(&self, keyspace_id: u32, barrier_id: &str) -> KvResult<()> {
    KeyspaceId::new(keyspace_id)?;
    GcCoordinator::validate_service_id(keyspace_id, barrier_id)?;
    self
      .state
      .borrow_mut()
      .barrier_map
      .remove(&(keyspace_id, barrier_id.to_owned()));
    Ok(())
  }
}

impl CdcSource for MockCluster {
  async fn poll_commit(&self, req: CdcPollReq) -> KvResult<CdcPollResp> {
    let (start, _) = decode_memcmp(&req.observed_start)?;
    let (end, _) = decode_memcmp(&req.observed_end)?;
    let state = self.state.borrow();
    let mut row_li = Vec::new();
    // The map is ordered by `commit_ts`, so the checkpoint seeks straight to
    // the first unseen commit instead of scanning the whole history.
    let first = Bound::Excluded((req.checkpoint_ts, u64::MAX, u64::MAX));
    for commit in state
      .commit_map
      .range((first, Bound::Unbounded))
      .map(|(_, commit)| commit)
    {
      if req.filter_loop && commit.txn_source & 0xFF != 0 {
        continue;
      }
      for change in &commit.change_li {
        // The observed bounds form a half-open interval; a sub-range start is
        // not a prefix of every key it covers, so compare the key directly.
        if change.key < start || change.key >= end {
          continue;
        }
        let (op_type, value) = match &change.new {
          Some(value) => (cdcpb::OpType::Put as i32, value.clone()),
          None => (cdcpb::OpType::Delete as i32, Vec::new()),
        };
        row_li.push(cdcpb::EventRow {
          start_ts: commit.start_ts,
          commit_ts: commit.commit_ts,
          r#type: cdcpb::EventType::Commit as i32,
          op_type,
          key: change.key.clone(),
          value,
          old_value: change.old.clone().unwrap_or_default(),
          expire_ts_unix_sec: 0,
          txn_source: commit.txn_source,
          generation: 0,
        });
      }
    }
    row_li.sort_by_key(|row| (row.commit_ts, row.start_ts));
    let resolved_ts = compose(state.physical_ms, state.logical);
    Ok(CdcPollResp {
      row_li,
      resolved_ts,
      region_resolved_li: vec![(1, resolved_ts)],
      active_region_li: vec![1],
    })
  }

  async fn read_at(&self, key: Vec<u8>, ts: u64) -> KvResult<Option<Vec<u8>>> {
    Ok(self.get_value(&key, ts))
  }
}

/// Projects one per-transaction write map into ordered pairs.
fn write_li_of(map: &HashMap<u64, TxnWriteMap>, start_ts: u64) -> WriteLi {
  map
    .get(&start_ts)
    .map(|inner| {
      inner
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
    })
    .unwrap_or_default()
}

/// Maps one mutation kind onto its `kvrpcpb::Op` lock type.
fn mutation_lock_type(op: MutOp) -> i32 {
  match op {
    MutOp::Put => kvrpcpb::Op::Put as i32,
    MutOp::Delete => kvrpcpb::Op::Del as i32,
    MutOp::Lock => kvrpcpb::Op::Lock as i32,
    MutOp::SharedLock => kvrpcpb::Op::SharedLock as i32,
  }
}

/// Projects mutations into write pairs with physical keys.
fn mutation_write_li(keyspace: &KeyspaceCodec, mutation_li: &[MutationEntry]) -> WriteLi {
  let mut out = Vec::with_capacity(mutation_li.len());
  for entry in mutation_li {
    let value = match entry.op {
      MutOp::Put => Some(entry.value.clone()),
      MutOp::Delete => None,
      MutOp::Lock | MutOp::SharedLock => continue,
    };
    out.push((keyspace.pack_key(&entry.key), value));
  }
  out
}

/// Composes one raw timestamp.
fn compose(physical_ms: u64, logical: u64) -> u64 {
  match Tso::compose(physical_ms, logical) {
    Ok(tso) => tso.get(),
    Err(_) => (physical_ms << 18) | logical,
  }
}

/// Production backend of the deterministic simulator.
///
/// One mock cluster is its own keyspace source, GC control plane and CDC
/// source, so a test deployment names a single static backend.
#[derive(Clone, Copy, Debug, Default)]
pub struct MockClusterBackend;

impl ClusterBackend for MockClusterBackend {
  type Kv = MockTiKvClient;
  type Keyspace = MockCluster;
  type Gc = MockCluster;
  type Cdc = MockCluster;
}

/// Starts a deterministic transaction over a shared mock cluster.
///
/// # Errors
///
/// Returns the timestamp or transaction-start failure.
pub async fn begin_mock(
  cluster: MockCluster,
  keyspace: KeyspaceCodec,
  cfg: anydb_kv::TxnCfg,
  budget: anydb_base::TimeoutBudget,
) -> KvResult<anydb_kv::TiKvTxn<MockTiKvClient>> {
  begin_mock_at(cluster, keyspace, cfg, budget, 0).await
}

/// Starts a deterministic transaction at an explicit `start_ts`.
///
/// # Errors
///
/// Returns the timestamp or transaction-start failure.
pub async fn begin_mock_at(
  cluster: MockCluster,
  keyspace: KeyspaceCodec,
  cfg: anydb_kv::TxnCfg,
  budget: anydb_base::TimeoutBudget,
  start_ts: u64,
) -> KvResult<anydb_kv::TiKvTxn<MockTiKvClient>> {
  TiKvTxn::begin_at(
    MockTiKvClient::new(cluster, keyspace),
    cfg,
    budget,
    start_ts,
  )
  .await
}
