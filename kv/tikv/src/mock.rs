//! Deterministic in-memory TiKV 9, PD, keyspace and CDC simulator.
//!
//! Multiple [`MockTiKvClient`] instances with different API v2 keyspaces can
//! share one cluster, so multi-tenant isolation is exercised end to end. The
//! simulator keeps real MVCC versions, pessimistic locks, V2 safe points and a
//! committed-change log for CDC.

use std::{
  cell::RefCell,
  cmp::Ordering,
  collections::{BTreeMap, BinaryHeap},
  ops::Bound,
  rc::Rc,
  time::Instant,
};

use anydb_base::{
  KeyspaceId, KeyspaceLayout, KeyspaceSlot, SqlDecimal, TSO_LOGICAL_BIT, TimeoutBudget, Tso,
};
use anydb_kv_proto::{
  cdcpb, coprocessor,
  keyspacepb::{KeyspaceMeta, KeyspaceState},
  kvrpcpb, metapb, tipb,
};
use anydb_tuple::decode_memcmp;
use ihash::{HashMap, HashMapExt};
use smallvec::SmallVec;

use crate::{
  backend::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, CoprReq, DestroyReq, FlushReq, ForceLockResult, GetReq, HeartbeatReq,
    KvClient, KvIdentity, PairLi, PessimisticReq, PessimisticResp, PrewriteReq, PrewriteResp,
    ResolveLockReq, RollbackReq, Route, ScanReq, ValueLi,
  },
  cdc::{CdcPollReq, CdcPollResp, CdcSource},
  copr::{CoprBatch, CoprRow, CoprValue, DagPlan, ExecNode, TP_BLOB},
  error::{KvError, KvResult, LockedKey},
  keyspace::{KeyspaceCodec, KeyspaceSource, MIN_PHYSICAL_TABLE_ID, resolve_keyspace_layout},
  pd::{GcBarrier, GcPd, GcState, TsoAlloc, TsoSource, TxnSafePointAdvance},
  region::{LocalRegionCache, RegionMeta},
  txn::{MutOp, MutationEntry, ReadMode},
  usage::RpcUsage,
};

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

/// Holders of one physical key; more than one only for shared locks.
type LockHolderLi = Vec<MockLock>;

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
}

/// Shared deterministic cluster.
#[derive(Clone)]
pub struct MockCluster {
  state: Rc<RefCell<ClusterState>>,
}

impl MockCluster {
  /// Creates a cluster with one region covering the whole keyspace.
  pub fn new() -> Self {
    let mut region = BTreeMap::new();
    region.insert(
      Vec::new(),
      MockRegion {
        id: 1,
        store_id: 1,
        start_key: Vec::new(),
        end_key: Vec::new(),
      },
    );
    let mut keyspace = BTreeMap::new();
    keyspace.insert(
      String::from("anydb"),
      KeyspaceMeta {
        id: Some(1),
        name: String::from("anydb"),
        state: KeyspaceState::Enabled as i32,
        created_at: 0,
        state_changed_at: 0,
        config: BTreeMap::new(),
      },
    );
    Self {
      state: Rc::new(RefCell::new(ClusterState {
        cluster_id: 7,
        physical_ms: 1_000_000,
        logical: 0,
        tso_batch_cnt: 0,
        data: BTreeMap::new(),
        lock: BTreeMap::new(),
        region,
        next_region_id: 2,
        keyspace,
        next_keyspace_id: 2,
        txn_buffer: HashMap::new(),
        prewrite: HashMap::new(),
        prewrite_txn_source: HashMap::new(),
        commit_map: BTreeMap::new(),
        commit_by_start: HashMap::new(),
        commit_seq: 0,
        gc_safe_point: BTreeMap::new(),
        txn_safe_point: BTreeMap::new(),
        barrier_map: BTreeMap::new(),
        copr_call_li: Vec::new(),
        table_li: BTreeMap::new(),
        destroy_li: Vec::new(),
        stale_not_ready: false,
        stale_fallback_cnt: 0,
        slow_score: 0,
        lock_force_single: false,
        lock_cnt: 0,
        prewrite_call_cnt: 0,
        commit_call_cnt: 0,
        scan_call_cnt: 0,
        internal_ddl_scan_cnt: 0,
        scan_limit_li: Vec::new(),
        one_pc_enabled: true,
        conflict_once: false,
      })),
    }
  }

  /// Cluster identifier reported to clients.
  #[inline]
  pub fn cluster_id(&self) -> u64 {
    self.state.borrow().cluster_id
  }

  /// Creates one enabled keyspace and returns its metadata.
  pub fn add_keyspace(&self, name: &str) -> KeyspaceMeta {
    let mut state = self.state.borrow_mut();
    let id = state.next_keyspace_id;
    state.next_keyspace_id += 1;
    let meta = KeyspaceMeta {
      id: Some(id),
      name: name.to_owned(),
      state: KeyspaceState::Enabled as i32,
      created_at: 0,
      state_changed_at: 0,
      config: BTreeMap::new(),
    };
    state.keyspace.insert(name.to_owned(), meta.clone());
    meta
  }

  /// Changes the lifecycle state of one keyspace.
  pub fn set_keyspace_state(&self, name: &str, state: KeyspaceState) {
    if let Some(meta) = self.state.borrow_mut().keyspace.get_mut(name) {
      meta.state = state as i32;
    }
  }

  /// Builds a codec for one existing keyspace.
  pub fn codec(&self, name: &str) -> KvResult<KeyspaceCodec> {
    let state = self.state.borrow();
    let meta = state
      .keyspace
      .get(name)
      .ok_or(KvError::InvalidKeyspace("keyspace does not exist"))?;
    if meta.state != KeyspaceState::Enabled as i32 {
      return Err(KvError::InvalidKeyspace("keyspace is not enabled"));
    }
    let id = meta
      .id
      .ok_or(KvError::InvalidKeyspace("keyspace id is missing"))?;
    Ok(KeyspaceCodec::new(KeyspaceId::new(id)?, &meta.name))
  }

  /// Resolves (and optionally creates) every slot in `layout`.
  pub async fn resolve_layout(
    &self,
    layout: &KeyspaceLayout,
    slot_li: &[KeyspaceSlot],
    auto_create: bool,
  ) -> KvResult<Vec<(KeyspaceSlot, KeyspaceCodec)>> {
    resolve_keyspace_layout(self, layout, slot_li, auto_create).await
  }

  /// Builds a mock client bound to one slot of `layout` (must already exist and be enabled).
  pub fn client_for_slot(
    &self,
    layout: &KeyspaceLayout,
    slot: KeyspaceSlot,
  ) -> KvResult<MockTiKvClient> {
    let name = layout.name_for(slot);
    let codec = self.codec(name.as_str())?;
    Ok(MockTiKvClient::new(self.clone(), codec))
  }

  /// Allocates one timestamp.
  pub fn tso_one(&self) -> u64 {
    let mut state = self.state.borrow_mut();
    state.logical += 1;
    compose(state.physical_ms, state.logical)
  }

  /// Allocates `count` consecutive timestamps in one logical round trip.
  pub fn tso_count(&self, count: u32) -> TsoAlloc {
    let mut state = self.state.borrow_mut();
    state.tso_batch_cnt += 1;
    let logical_end = state.logical + u64::from(count);
    state.logical = logical_end;
    TsoAlloc {
      physical: state.physical_ms,
      logical_end,
      suffix_bits: 0,
    }
  }

  /// Number of PD TSO batch calls observed.
  #[inline]
  pub fn tso_batch_cnt(&self) -> u64 {
    self.state.borrow().tso_batch_cnt
  }

  /// Seeds a table consumed by the in-memory coprocessor.
  pub fn seed_table(&self, table_id: i64, mut row_li: Vec<CoprRow>) {
    // A real range scan yields rows in physical key order. Paging packs the
    // last returned handle into the next range boundary, so storing rows in
    // any other order would let a continuation resume behind the cursor and
    // either drop or duplicate pages.
    row_li.sort_by(|left, right| left.handle.cmp(&right.handle));
    self.state.borrow_mut().table_li.insert(table_id, row_li);
  }

  /// Splits the region containing `at` and returns the new right-hand region.
  pub fn split_region(&self, at: &[u8]) -> Option<u64> {
    let mut state = self.state.borrow_mut();
    let key_li: Vec<Vec<u8>> = state
      .region
      .values()
      .filter(|region| region.contains(at))
      .map(|region| region.start_key.clone())
      .collect();
    let start = key_li.into_iter().next()?;
    let old = state.region.get(&start)?.clone();
    if at <= old.start_key.as_slice() || (!old.end_key.is_empty() && at >= old.end_key.as_slice()) {
      return None;
    }
    let new_id = state.next_region_id;
    state.next_region_id += 1;
    let mut left = old.clone();
    left.end_key = at.to_vec();
    let right = MockRegion {
      id: new_id,
      store_id: old.store_id,
      start_key: at.to_vec(),
      end_key: old.end_key,
    };
    state.region.insert(left.start_key.clone(), left);
    state.region.insert(right.start_key.clone(), right);
    Some(new_id)
  }

  /// Removes every region, simulating a cold PD cache.
  pub fn clear_region(&self) {
    self.state.borrow_mut().region.clear();
  }

  /// Regions in start-key order.
  pub fn region_li(&self) -> Vec<MockRegion> {
    self.state.borrow().region.values().cloned().collect()
  }

  /// Number of regions overlapping `[start, end)`.
  pub fn region_cnt(&self, start: &[u8], end: &[u8]) -> usize {
    let state = self.state.borrow();
    state
      .region
      .values()
      .filter(|region| region.overlaps(start, end))
      .count()
  }

  /// Copies the current region layout into a fresh local cache.
  pub fn fill_cache(&self, cache: &mut LocalRegionCache) {
    let region_li = self.region_li();
    let mut meta_li = Vec::with_capacity(region_li.len());
    for region in region_li {
      let meta = metapb::Region {
        id: region.id,
        start_key: region.start_key.clone(),
        end_key: region.end_key.clone(),
        region_epoch: Some(metapb::RegionEpoch {
          conf_ver: 1,
          version: 1,
        }),
        peer_li: Vec::new(),
        encryption_meta: Vec::new(),
        is_in_flashback: false,
        flashback_start_ts: 0,
      };
      let leader = metapb::Peer {
        id: 0,
        store_id: region.store_id,
        role: 0,
        is_witness: false,
      };
      meta_li.push(RegionMeta::from_pd(&meta, Some(&leader)));
    }
    cache.insert_li(meta_li);
  }

  /// Splits `[start, end)` across the simulated regions.
  pub fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    let state = self.state.borrow();
    let mut out = Vec::new();
    for region in state.region.values() {
      if !region.overlaps(start, end) {
        continue;
      }
      let sub_start = if start > region.start_key.as_slice() {
        start.to_vec()
      } else {
        region.start_key.clone()
      };
      let sub_end = if region.end_key.is_empty() || region.end_key.as_slice() > end {
        end.to_vec()
      } else {
        region.end_key.clone()
      };
      if sub_end.is_empty() || sub_start.as_slice() < sub_end.as_slice() {
        out.push(Route {
          start: sub_start,
          end: sub_end,
          region_id: region.id,
          store_id: region.store_id,
        });
      }
    }
    out
  }

  /// Reads the value of one physical key at `ts`.
  pub fn get_value(&self, key: &[u8], ts: u64) -> Option<Vec<u8>> {
    let state = self.state.borrow();
    visible_value_at(&state, key, ts)
  }

  /// Scans physical keys in `[start, end)` at `ts`.
  pub fn scan_range(&self, start: &[u8], end: &[u8], ts: u64, limit: u32) -> PairLi {
    self.scan_range_dir(start, end, ts, limit, false)
  }

  /// Scans physical keys in `[start, end)` in descending order at `ts`.
  pub fn scan_range_reverse(&self, start: &[u8], end: &[u8], ts: u64, limit: u32) -> PairLi {
    self.scan_range_dir(start, end, ts, limit, true)
  }

  fn scan_range_dir(&self, start: &[u8], end: &[u8], ts: u64, limit: u32, reverse: bool) -> PairLi {
    let state = self.state.borrow();
    let mut out = Vec::new();
    // Pending async commits are rare and short-lived; keep the common path a
    // plain committed-version scan.
    let async_key_li: Vec<&[u8]> = state
      .lock
      .range::<[u8], _>((Bound::Included(start), Bound::Excluded(end)))
      .filter(|(_, holder_li)| {
        holder_li
          .iter()
          .any(|lock| lock.async_commit_ts().is_some())
      })
      .map(|(key, _)| key.as_slice())
      .collect();
    if async_key_li.is_empty() {
      let range = state
        .data
        .range::<[u8], _>((Bound::Included(start), Bound::Excluded(end)));
      if reverse {
        for (key, version_li) in range.rev() {
          if out.len() >= limit as usize {
            break;
          }
          if let Some(value) = version_li.latest_at(ts) {
            out.push((key.clone(), value.clone()));
          }
        }
      } else {
        for (key, version_li) in range {
          if out.len() >= limit as usize {
            break;
          }
          if let Some(value) = version_li.latest_at(ts) {
            out.push((key.clone(), value.clone()));
          }
        }
      }
      return out;
    }
    // Async-commit mutations may still be locks, so the visible key set is the
    // union of committed versions and decided async-commit holders.
    let mut key_li: BTreeMap<&[u8], ()> = BTreeMap::new();
    for (key, _) in state
      .data
      .range::<[u8], _>((Bound::Included(start), Bound::Excluded(end)))
    {
      key_li.insert(key.as_slice(), ());
    }
    for key in async_key_li {
      key_li.insert(key, ());
    }
    let push = |out: &mut PairLi, key: &[u8]| {
      if let Some(value) = visible_value_at(&state, key, ts) {
        out.push((key.to_vec(), value));
      }
    };
    if reverse {
      for key in key_li.keys().rev() {
        if out.len() >= limit as usize {
          break;
        }
        push(&mut out, key);
      }
    } else {
      for key in key_li.keys() {
        if out.len() >= limit as usize {
          break;
        }
        push(&mut out, key);
      }
    }
    out
  }

  /// Whether an optimistic transaction at `start_ts` would conflict.
  pub fn has_conflict(&self, key: &[u8], start_ts: u64) -> bool {
    self.has_conflict_at(key, start_ts, start_ts)
  }

  /// Whether a write owned by `owner_start_ts` conflicts with versions committed after `snapshot_ts`.
  pub fn has_conflict_at(&self, key: &[u8], owner_start_ts: u64, snapshot_ts: u64) -> bool {
    self.has_conflict_kind(key, owner_start_ts, snapshot_ts, false)
  }

  /// Whether a mutation of the given lock kind conflicts at `snapshot_ts`.
  ///
  /// Two shared locks coexist; every other combination is exclusive.
  pub fn has_conflict_kind(
    &self,
    key: &[u8],
    owner_start_ts: u64,
    snapshot_ts: u64,
    is_shared: bool,
  ) -> bool {
    let state = self.state.borrow();
    if let Some(version_li) = state.data.get(key)
      && version_li.has_after(snapshot_ts)
    {
      return true;
    }
    let Some(holder_li) = state.lock.get(key) else {
      return false;
    };
    for lock in holder_li {
      // A decided async commit is already readable at its commit timestamp, so
      // it conflicts only when that timestamp is newer than our snapshot and
      // never as a live lock.
      if let Some(commit_ts) = lock.async_commit_ts() {
        if commit_ts > snapshot_ts {
          return true;
        }
        continue;
      }
      if lock.start_ts != owner_start_ts && !(is_shared && lock.is_shared()) {
        return true;
      }
    }
    false
  }

  /// Applies one committed transaction and records its changes for CDC.
  pub fn commit_write(&self, write_li: WriteLi, start_ts: u64, commit_ts: u64, txn_source: u64) {
    let mut state = self.state.borrow_mut();
    let mut change_li = Vec::with_capacity(write_li.len());
    for (key, value) in write_li {
      let old = if let Some(version_li) = state.data.get_mut(&key) {
        let old = version_li.latest_at(start_ts).cloned();
        version_li.insert(commit_ts, value.clone());
        old
      } else {
        let mut version_li = VersionLi::default();
        version_li.insert(commit_ts, value.clone());
        state.data.insert(key.clone(), version_li);
        None
      };
      change_li.push(MockChange {
        key,
        old,
        new: value,
      });
    }
    // Keep the PD resolved watermark at or above the newest commit so a fused
    // 1PC commit is visible to CDC immediately.
    let commit_logical = commit_ts & ((1_u64 << TSO_LOGICAL_BIT) - 1);
    let commit_physical = commit_ts >> TSO_LOGICAL_BIT;
    if commit_physical == state.physical_ms && commit_logical > state.logical {
      state.logical = commit_logical;
    }
    let seq = state.commit_seq;
    state.commit_seq = seq.saturating_add(1);
    state.commit_map.insert(
      (commit_ts, start_ts, seq),
      MockCommit {
        start_ts,
        commit_ts,
        txn_source,
        change_li,
      },
    );
    if state.commit_map.len() > MOCK_COMMIT_CAP
      && let Some(((_, evicted_start, _), _)) = state.commit_map.pop_first()
    {
      state.commit_by_start.remove(&evicted_start);
    }
    state.commit_by_start.insert(start_ts, commit_ts);
  }

  /// Acquires pessimistic locks for one request.
  pub async fn pessimistic_lock(
    &self,
    req: PessimisticReq,
    single: bool,
    wait_on_active: bool,
    keyspace: &KeyspaceCodec,
  ) -> KvResult<PessimisticResp> {
    let physical_li: Vec<Vec<u8>> = req
      .key_li
      .iter()
      .map(|key| keyspace.pack_key(key))
      .collect();
    let primary = keyspace.pack_key(&req.primary);
    let logical_li = req.key_li.clone();
    let mut state = self.state.borrow_mut();
    state.lock_force_single = single && req.force_single && !req.is_shared;
    state.lock_cnt += 1;
    let read_ts = req.for_update_ts.max(req.start_ts);
    let can_steal_active = !wait_on_active && single && req.force_single && req.return_value;
    let can_force_commit = single && req.force_single && req.return_value;
    let lock_type = if req.is_shared {
      kvrpcpb::Op::SharedLock as i32
    } else {
      kvrpcpb::Op::PessimisticLock as i32
    };
    // Validate every key before inserting any lock, so a conflict on key `i`
    // never leaves keys `0..i` orphaned in the lock table.
    for key in &physical_li {
      if let Some(holder_li) = state.lock.get(key)
        && let Some(lock) = holder_li
          .iter()
          .find(|lock| lock.start_ts != req.start_ts && !(req.is_shared && lock.is_shared()))
        && !can_steal_active
      {
        return Err(KvError::KeyLocked(Box::new(lock.view(key))));
      }
      if !can_force_commit
        && state
          .data
          .get(key)
          .and_then(|version_li| version_li.max_ts_after(read_ts))
          .is_some()
      {
        return Err(KvError::Conflict);
      }
    }
    let mut value_li = Vec::with_capacity(physical_li.len());
    let mut force_li = Vec::new();
    for (index, key) in physical_li.iter().enumerate() {
      let conflicting = state.lock.get(key).and_then(|holder_li| {
        holder_li
          .iter()
          .find(|lock| lock.start_ts != req.start_ts && !(req.is_shared && lock.is_shared()))
          .cloned()
      });
      if let Some(lock) = conflicting {
        if can_steal_active {
          // Force-lock acquires the key while reporting the conflicting value.
          state.lock.insert(
            key.clone(),
            vec![MockLock {
              start_ts: req.start_ts,
              primary: primary.clone(),
              ttl_ms: req.lock_ttl,
              // Force-locking bumps `for_update_ts` past the conflicting lock
              // so a later rollback must echo the bumped value.
              for_update_ts: req.for_update_ts.max(lock.start_ts.saturating_add(1)),
              value: lock.value.clone(),
              lock_type,
              min_commit_ts: 0,
              use_async_commit: false,
              secondary_li: Vec::new(),
              txn_size: 0,
            }],
          );
          force_li.push(ForceLockResult {
            key: logical_li.get(index).cloned().unwrap_or_default(),
            value: lock.value.clone(),
            conflict_ts: lock.start_ts,
          });
          value_li.push(lock.value);
          continue;
        }
        return Err(KvError::KeyLocked(Box::new(lock.view(key))));
      }
      if can_force_commit
        && let Some(commit_ts) = state
          .data
          .get(key)
          .and_then(|version_li| version_li.max_ts_after(read_ts))
      {
        let value = state
          .data
          .get(key)
          .and_then(|version_li| version_li.latest_at(commit_ts))
          .cloned();
        state.lock.insert(
          key.clone(),
          vec![MockLock {
            start_ts: req.start_ts,
            primary: primary.clone(),
            ttl_ms: req.lock_ttl,
            for_update_ts: req.for_update_ts.max(commit_ts.saturating_add(1)),
            value: value.clone(),
            lock_type,
            min_commit_ts: 0,
            use_async_commit: false,
            secondary_li: Vec::new(),
            txn_size: 0,
          }],
        );
        force_li.push(ForceLockResult {
          key: logical_li.get(index).cloned().unwrap_or_default(),
          value: value.clone(),
          conflict_ts: commit_ts,
        });
        value_li.push(value);
        continue;
      }
      let value = state
        .data
        .get(key)
        .and_then(|version_li| version_li.latest_at(read_ts))
        .cloned();
      value_li.push(value.clone());
      insert_holder(
        state.lock.entry(key.clone()).or_default(),
        MockLock {
          start_ts: req.start_ts,
          primary: primary.clone(),
          ttl_ms: req.lock_ttl,
          for_update_ts: req.for_update_ts,
          value,
          lock_type,
          min_commit_ts: 0,
          use_async_commit: false,
          secondary_li: Vec::new(),
          txn_size: 0,
        },
      );
    }
    Ok(PessimisticResp {
      value_li,
      conflict_li: Vec::new(),
      force_li,
    })
  }

  /// Records the mutations of one prewrite round.
  pub fn prewrite_store(&self, start_ts: u64, write_li: WriteLi) {
    self.prewrite_store_with_source(start_ts, write_li, 0);
  }

  /// Records the mutations and `txn_source` of one prewrite round.
  pub fn prewrite_store_with_source(&self, start_ts: u64, write_li: WriteLi, txn_source: u64) {
    let mut state = self.state.borrow_mut();
    if txn_source != 0 {
      state.prewrite_txn_source.insert(start_ts, txn_source);
    }
    let map = state.prewrite.entry(start_ts).or_default();
    for (key, value) in write_li {
      map.insert(key, value);
    }
  }

  /// Returns the mutations prewritten by one transaction.
  pub fn prewrite_write_li(&self, start_ts: u64) -> WriteLi {
    write_li_of(&self.state.borrow().prewrite, start_ts)
  }

  /// Returns every value one transaction must commit.
  ///
  /// Pipelined chunks live in the buffer map and are merged under the prewrite
  /// map, so a later write to the same key wins exactly like TiKV's phase two.
  fn txn_write_li(&self, start_ts: u64) -> WriteLi {
    let state = self.state.borrow();
    let mut merged = TxnWriteMap::new();
    if let Some(map) = state.txn_buffer.get(&start_ts) {
      merged.extend(map.iter().map(|(key, value)| (key.clone(), value.clone())));
    }
    if let Some(map) = state.prewrite.get(&start_ts) {
      merged.extend(map.iter().map(|(key, value)| (key.clone(), value.clone())));
    }
    merged.into_iter().collect()
  }

  /// Returns the values flushed by one pipelined transaction.
  pub fn txn_buffer_li(&self, start_ts: u64) -> WriteLi {
    write_li_of(&self.state.borrow().txn_buffer, start_ts)
  }

  /// Locks held by one transaction, as reported by `CheckSecondaryLocks`.
  pub fn txn_lock_li(&self, start_ts: u64) -> Vec<LockedKey> {
    let state = self.state.borrow();
    let mut out = Vec::new();
    for (key, holder_li) in &state.lock {
      for lock in holder_li {
        if lock.start_ts == start_ts {
          out.push(lock.view(key));
        }
      }
    }
    out
  }

  /// Builds the shared-lock container view of one key.
  ///
  /// A shared key is reported the way TiKV reports it: an apparently empty lock
  /// whose real holders live in `shared_lock_li`.
  pub fn lock_container(&self, key: &[u8]) -> Option<LockedKey> {
    let state = self.state.borrow();
    let holder_li = state.lock.get(key)?;
    let shared_li: Vec<LockedKey> = holder_li
      .iter()
      .filter(|lock| lock.is_shared())
      .map(|lock| lock.view(key))
      .collect();
    if shared_li.is_empty() {
      return None;
    }
    Some(LockedKey {
      key: key.to_vec(),
      lock_ts: 0,
      primary: Vec::new(),
      ttl: 0,
      lock_type: kvrpcpb::Op::SharedLock as i32,
      min_commit_ts: 0,
      use_async_commit: false,
      secondary_li: Vec::new(),
      txn_size: 0,
      for_update_ts: 0,
      shared_lock_li: shared_li,
    })
  }

  /// Releases every holder of `key` owned by `start_ts` when `for_update_ts`
  /// covers it.
  pub fn release_lock(&self, key: &[u8], start_ts: u64, for_update_ts: u64) {
    let mut state = self.state.borrow_mut();
    let Some(holder_li) = state.lock.get_mut(key) else {
      return;
    };
    holder_li.retain(|lock| !(lock.start_ts == start_ts && lock.for_update_ts <= for_update_ts));
    if holder_li.is_empty() {
      state.lock.remove(key);
    }
  }

  /// Number of live lock holders.
  pub fn lock_cnt(&self) -> usize {
    self
      .state
      .borrow()
      .lock
      .values()
      .map(Vec::len)
      .sum::<usize>()
  }

  /// Lease of one live lock.
  pub fn lock_ttl(&self, key: &[u8]) -> Option<u64> {
    self
      .state
      .borrow()
      .lock
      .get(key)
      .and_then(|holder_li| holder_li.first())
      .map(|lock| lock.ttl_ms)
  }

  /// Owner of one live lock.
  pub fn lock_owner(&self, key: &[u8]) -> Option<u64> {
    self
      .state
      .borrow()
      .lock
      .get(key)
      .and_then(|holder_li| holder_li.first())
      .map(|lock| lock.start_ts)
  }

  /// Whether `start_ts` holds any lock on `key`.
  pub fn holds_lock(&self, key: &[u8], start_ts: u64) -> bool {
    self
      .state
      .borrow()
      .lock
      .get(key)
      .is_some_and(|holder_li| holder_li.iter().any(|lock| lock.start_ts == start_ts))
  }

  /// Whether the last pessimistic lock used `WakeUpModeForceLock`.
  pub fn last_force_single(&self) -> bool {
    self.state.borrow().lock_force_single
  }

  /// Number of pessimistic lock calls observed.
  pub fn lock_call_cnt(&self) -> u64 {
    self.state.borrow().lock_cnt
  }

  /// Enables or disables the mock one-phase prewrite short circuit.
  pub fn set_one_pc(&self, enabled: bool) {
    self.state.borrow_mut().one_pc_enabled = enabled;
  }

  /// Makes the next prewrite report `KvError::Conflict` once.
  pub fn inject_prewrite_conflict(&self) {
    self.state.borrow_mut().conflict_once = true;
  }

  /// Number of prewrite calls observed.
  pub fn prewrite_call_cnt(&self) -> u64 {
    self.state.borrow().prewrite_call_cnt
  }

  /// Number of commit calls observed.
  pub fn commit_call_cnt(&self) -> u64 {
    self.state.borrow().commit_call_cnt
  }

  /// Number of scan calls observed.
  pub fn scan_call_cnt(&self) -> u64 {
    self.state.borrow().scan_call_cnt
  }

  /// Number of scans requested by the DDL backfill path.
  pub fn internal_ddl_scan_cnt(&self) -> u64 {
    self.state.borrow().internal_ddl_scan_cnt
  }

  /// Limits of every scan observed, in call order.
  pub fn scan_limit_li(&self) -> Vec<u32> {
    self.state.borrow().scan_limit_li.clone()
  }

  /// Commit timestamp of one already committed transaction.
  pub fn commit_ts_for(&self, start_ts: u64) -> Option<u64> {
    self.state.borrow().commit_by_start.get(&start_ts).copied()
  }

  /// Makes every lock of `start_ts` look expired.
  pub fn expire_lock(&self, start_ts: u64) {
    let mut state = self.state.borrow_mut();
    for holder_li in state.lock.values_mut() {
      for lock in holder_li {
        if lock.start_ts == start_ts {
          lock.ttl_ms = 0;
        }
      }
    }
  }

  /// Reports the status of one transaction through its primary key.
  ///
  /// Returns the `kvrpcpb::Action`, the commit timestamp when already
  /// committed, the remaining TTL and the live lock view.
  pub fn check_txn_status(
    &self,
    start_ts: u64,
    primary: &[u8],
  ) -> (i32, u64, u64, Option<LockedKey>) {
    let state = self.state.borrow();
    if let Some(commit_ts) = state.commit_by_start.get(&start_ts).copied() {
      return (kvrpcpb::Action::NoAction as i32, commit_ts, 0, None);
    }
    let holder = state
      .lock
      .get(primary)
      .and_then(|holder_li| holder_li.iter().find(|lock| lock.start_ts == start_ts));
    let expired = holder.is_some_and(|lock| lock.ttl_ms == 0);
    if expired {
      // Keep the locks: an async-commit transaction is only resolvable after
      // its secondaries were probed.
      return (kvrpcpb::Action::TtlExpireRollback as i32, 0, 0, None);
    }
    match holder {
      Some(lock) => (
        kvrpcpb::Action::NoAction as i32,
        0,
        lock.ttl_ms,
        Some(lock.view(primary)),
      ),
      None => (kvrpcpb::Action::LockNotExistRollback as i32, 0, 0, None),
    }
  }

  /// Applies one lock resolution, committing or rolling back `start_ts`.
  pub fn resolve_txn(&self, start_ts: u64, commit_ts: u64) {
    if commit_ts != 0 {
      let write_li = self.txn_write_li(start_ts);
      let txn_source = self
        .state
        .borrow()
        .prewrite_txn_source
        .get(&start_ts)
        .copied()
        .unwrap_or(0);
      self.commit_write(write_li, start_ts, commit_ts, txn_source);
    }
    self.drop_txn(start_ts);
  }

  /// Renews one lock and returns its lease.
  pub fn heartbeat_lock(&self, key: &[u8], start_ts: u64, ttl: u64) -> u64 {
    let mut state = self.state.borrow_mut();
    match state
      .lock
      .get_mut(key)
      .and_then(|holder_li| holder_li.iter_mut().find(|lock| lock.start_ts == start_ts))
    {
      Some(lock) => {
        lock.ttl_ms = ttl;
        ttl
      }
      None => 0,
    }
  }

  /// Records one value persisted by a pipelined flush.
  pub fn txn_buffer_insert(&self, start_ts: u64, key: Vec<u8>, value: Option<Vec<u8>>) {
    self
      .state
      .borrow_mut()
      .txn_buffer
      .entry(start_ts)
      .or_default()
      .insert(key, value);
  }

  /// Reads one value persisted by a pipelined flush.
  pub fn txn_buffer_get(&self, start_ts: u64, key: &[u8]) -> Option<Option<Vec<u8>>> {
    self
      .state
      .borrow()
      .txn_buffer
      .get(&start_ts)
      .and_then(|map| map.get(key))
      .cloned()
  }

  /// Drops every lock and buffered value of one transaction.
  pub fn drop_txn(&self, start_ts: u64) {
    let mut state = self.state.borrow_mut();
    // Both write maps are keyed by the transaction, so removing one entry is
    // O(log n) instead of scanning every pending transaction.
    state.txn_buffer.remove(&start_ts);
    state.prewrite.remove(&start_ts);
    state.prewrite_txn_source.remove(&start_ts);
    state.lock.retain(|_, holder_li| {
      holder_li.retain(|lock| lock.start_ts != start_ts);
      !holder_li.is_empty()
    });
  }

  /// Deletes every physical key in `[start, end)`.
  pub fn destroy_range(&self, start: Vec<u8>, end: Vec<u8>) {
    let mut state = self.state.borrow_mut();
    let key_li: Vec<Vec<u8>> = state
      .data
      .range::<[u8], _>((
        Bound::Included(start.as_slice()),
        Bound::Excluded(end.as_slice()),
      ))
      .map(|(key, _)| key.clone())
      .collect();
    for key in key_li {
      state.data.remove(&key);
    }
    if state.destroy_li.len() >= MOCK_LOG_CAP {
      state.destroy_li.drain(..MOCK_LOG_CAP / 2);
    }
    state.destroy_li.push((start, end));
  }

  /// Ranges destroyed so far.
  pub fn destroy_li(&self) -> PairLi {
    self.state.borrow().destroy_li.clone()
  }

  /// Keys still present, used by isolation tests.
  pub fn key_li(&self) -> Vec<Vec<u8>> {
    self.state.borrow().data.keys().cloned().collect()
  }

  /// Enables or disables the simulated stale-read rejection.
  pub fn set_stale_not_ready(&self, not_ready: bool) {
    self.state.borrow_mut().stale_not_ready = not_ready;
  }

  /// Whether a stale read at `ts` must fall back to the leader.
  pub fn stale_not_ready(&self, _ts: u64) -> bool {
    self.state.borrow().stale_not_ready
  }

  /// Number of stale reads that fell back to the leader.
  pub fn stale_fallback_cnt(&self) -> u64 {
    self.state.borrow().stale_fallback_cnt
  }

  /// Records one stale-read fallback.
  pub fn record_stale_fallback(&self) {
    self.state.borrow_mut().stale_fallback_cnt += 1;
  }

  /// Sets the simulated TiKV `slow_score`.
  pub fn set_slow_score(&self, score: i32) {
    self.state.borrow_mut().slow_score = score;
  }

  /// Current simulated `slow_score`.
  pub fn slow_score(&self) -> i32 {
    self.state.borrow().slow_score
  }

  /// Dispatched coprocessor calls observed so far.
  pub fn copr_call_li(&self) -> Vec<MockCoprCall> {
    self.state.borrow().copr_call_li.clone()
  }

  /// Runs one DAG plan against the seeded tables.
  ///
  /// The scan borrows the seeded rows instead of cloning the table, and every
  /// executor consumes that view in place; only the rows actually returned
  /// (selection survivors, projected output, the top-k of a sort) are moved
  /// into the result.
  fn run_plan(&self, req: &CoprReq) -> CoprBatch {
    let state = self.state.borrow();
    let table_id = plan_table_id(&req.plan);
    let empty: &[CoprRow] = &[];
    let input_li = table_id
      .and_then(|id| state.table_li.get(&id))
      .map_or(empty, Vec::as_slice);
    let row_li = eval_node(&req.plan.root, RowView::Slice(input_li)).into_vec();
    CoprBatch {
      row_li,
      raw_li: Vec::new(),
      region_cnt: req.task_li.len(),
      is_cache_hit: req.is_cache_enabled,
      cache_last_version: if req.is_cache_enabled { 1 } else { 0 },
      paging_size: req.paging_size,
      slow_score: state.slow_score.max(1),
      rtt_us: 0,
      usage: RpcUsage::default(),
      next_range: None,
    }
  }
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

  async fn delete_gc_barrier(&self, keyspace_id: u32, barrier_id: &str) -> KvResult<GcBarrier> {
    let mut state = self.state.borrow_mut();
    match state
      .barrier_map
      .remove(&(keyspace_id, barrier_id.to_owned()))
    {
      Some((barrier_ts, ttl_second)) => Ok(GcBarrier {
        barrier_id: barrier_id.to_owned(),
        barrier_ts,
        ttl_second,
      }),
      None => Ok(GcBarrier::default()),
    }
  }
}

impl CdcSource for MockCluster {
  async fn poll_commit(&self, req: CdcPollReq) -> KvResult<CdcPollResp> {
    let (prefix, _) = decode_memcmp(&req.observed_start)?;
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
        if !change.key.starts_with(prefix.as_slice()) || change.key >= end {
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

  async fn read_at(&self, key: Vec<u8>, ts: u64) -> Option<Vec<u8>> {
    self.get_value(&key, ts)
  }
}

/// One client bound to a keyspace inside a shared mock cluster.
pub struct MockTiKvClient {
  cluster: MockCluster,
  keyspace: KeyspaceCodec,
  cache: RefCell<LocalRegionCache>,
}

impl Clone for MockTiKvClient {
  /// Clones the cluster and keyspace handles with an independent region cache.
  fn clone(&self) -> Self {
    Self::new(self.cluster.clone(), self.keyspace.clone())
  }
}

impl MockTiKvClient {
  /// Binds a client to one keyspace.
  pub fn new(cluster: MockCluster, keyspace: KeyspaceCodec) -> Self {
    Self {
      cluster,
      keyspace,
      cache: RefCell::new(LocalRegionCache::default()),
    }
  }

  /// Shared cluster handle.
  #[inline]
  pub fn cluster(&self) -> &MockCluster {
    &self.cluster
  }

  /// Configured API v2 keyspace.
  #[inline]
  pub fn keyspace(&self) -> &KeyspaceCodec {
    &self.keyspace
  }

  /// Local region cache.
  #[inline]
  pub fn cache(&self) -> &RefCell<LocalRegionCache> {
    &self.cache
  }

  /// Refreshes the local region cache from the cluster.
  pub fn refresh_cache(&self) {
    self.cluster.fill_cache(&mut self.cache.borrow_mut());
  }
}

impl KvIdentity for MockTiKvClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    &self.keyspace
  }

  fn cluster_id(&self) -> u64 {
    self.cluster.cluster_id()
  }
}

impl MockTiKvClient {
  /// Runs a read under an explicit routing mode.
  async fn get_mode(&self, req: &GetReq, mode: ReadMode) -> KvResult<ValueLi> {
    if let Some(kind) = req.budget.expired_kind(req.now) {
      return Err(KvError::Timeout(kind));
    }
    if mode != ReadMode::Leader && self.cluster.stale_not_ready(req.ts) {
      return Err(KvError::DataNotReady);
    }
    Ok(
      req
        .key_li
        .iter()
        .map(|key| {
          let physical = self.keyspace.pack_key(key);
          self.cluster.get_value(&physical, req.ts)
        })
        .collect(),
    )
  }

  /// Runs a scan under an explicit routing mode and direction.
  async fn scan_mode(&self, req: &ScanReq, mode: ReadMode, reverse: bool) -> KvResult<PairLi> {
    if let Some(kind) = req.budget.expired_kind(req.now) {
      return Err(KvError::Timeout(kind));
    }
    {
      let mut state = self.cluster.state.borrow_mut();
      state.scan_call_cnt = state.scan_call_cnt.saturating_add(1);
      if state.scan_limit_li.len() >= MOCK_LOG_CAP {
        state.scan_limit_li.drain(..MOCK_LOG_CAP / 2);
      }
      state.scan_limit_li.push(req.limit);
      if req.not_fill_cache && req.request_source.as_str() == "internal_ddl" {
        state.internal_ddl_scan_cnt = state.internal_ddl_scan_cnt.saturating_add(1);
      }
    }
    if mode != ReadMode::Leader && self.cluster.stale_not_ready(req.ts) {
      return Err(KvError::DataNotReady);
    }
    let range = self.keyspace.pack_range(&req.begin, &req.end);
    let pair_li = if reverse {
      self
        .cluster
        .scan_range_reverse(&range.start, &range.end, req.ts, req.limit)
    } else {
      self
        .cluster
        .scan_range(&range.start, &range.end, req.ts, req.limit)
    };
    let mut out = Vec::with_capacity(pair_li.len());
    for (physical, value) in pair_li {
      out.push((self.keyspace.strip_key(&physical)?.to_vec(), value));
    }
    Ok(out)
  }

  /// Records the lock table written by one prewrite round.
  ///
  /// Prewrite replaces the pessimistic lock of every mutated key and publishes
  /// lock-only and shared-lock mutations, so a concurrent request observes the
  /// same conflict surface as on a real TiKV.
  fn store_prewrite_lock_li(&self, req: &PrewriteReq, min_commit_ts: u64, async_commit: bool) {
    let primary = self.keyspace.pack_key(&req.primary);
    let secondary_li: Vec<Vec<u8>> = req
      .secondary_li
      .iter()
      .map(|key| self.keyspace.pack_key(key))
      .collect();
    let mut state = self.cluster.state.borrow_mut();
    for entry in &req.mutation_li {
      let physical = self.keyspace.pack_key(&entry.key);
      let value = match entry.op {
        MutOp::Put => Some(entry.value.clone()),
        MutOp::Delete | MutOp::Lock | MutOp::SharedLock => None,
      };
      insert_holder(
        state.lock.entry(physical).or_default(),
        MockLock {
          start_ts: req.start_ts,
          primary: primary.clone(),
          ttl_ms: req.lock_ttl,
          for_update_ts: req.for_update_ts,
          value,
          lock_type: mutation_lock_type(entry.op),
          min_commit_ts,
          use_async_commit: async_commit,
          secondary_li: secondary_li.clone(),
          txn_size: req.txn_size,
        },
      );
    }
  }
}

impl KvClient for MockTiKvClient {
  async fn tso(&self) -> KvResult<u64> {
    Ok(self.cluster.tso_one())
  }

  async fn get(&self, req: GetReq) -> KvResult<ValueLi> {
    match self.get_mode(&req, req.mode).await {
      Err(KvError::DataNotReady) => {
        self.cluster.record_stale_fallback();
        self.get_mode(&req, ReadMode::Leader).await
      }
      other => other,
    }
  }

  async fn scan(&self, req: ScanReq) -> KvResult<PairLi> {
    match self.scan_mode(&req, req.mode, false).await {
      Err(KvError::DataNotReady) => {
        self.cluster.record_stale_fallback();
        self.scan_mode(&req, ReadMode::Leader, false).await
      }
      other => other,
    }
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<PairLi> {
    match self.scan_mode(&req, req.mode, true).await {
      Err(KvError::DataNotReady) => {
        self.cluster.record_stale_fallback();
        self.scan_mode(&req, ReadMode::Leader, true).await
      }
      other => other,
    }
  }

  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    let one_pc = {
      let mut state = self.cluster.state.borrow_mut();
      state.prewrite_call_cnt = state.prewrite_call_cnt.saturating_add(1);
      if state.conflict_once {
        state.conflict_once = false;
        return Err(KvError::Conflict);
      }
      state.one_pc_enabled && req.try_one_pc
    };
    for entry in &req.mutation_li {
      let physical = self.keyspace.pack_key(&entry.key);
      match entry.assertion {
        Some(kvrpcpb::Assertion::Exist) => {
          if self.cluster.get_value(&physical, req.start_ts).is_none() {
            return Err(KvError::Conflict);
          }
        }
        Some(kvrpcpb::Assertion::NotExist) => {
          if self.cluster.get_value(&physical, req.start_ts).is_some() {
            return Err(KvError::Conflict);
          }
        }
        Some(kvrpcpb::Assertion::None) | None => {}
      }
      // A version committed after the effective check timestamp, or a lock
      // owned by another transaction, makes the prewrite fail exactly like
      // TiKV. A pessimistic transaction that force-locked the key checks at
      // `for_update_ts`, not at `start_ts`; shared lock mutations coexist with
      // other shared holders.
      let check_ts = if self.cluster.holds_lock(&physical, req.start_ts) {
        req.for_update_ts.max(req.start_ts)
      } else {
        req.start_ts
      };
      if self.cluster.has_conflict_kind(
        &physical,
        req.start_ts,
        check_ts,
        entry.op == MutOp::SharedLock,
      ) {
        return Err(KvError::Conflict);
      }
    }
    let write_li = mutation_write_li(&self.keyspace, &req.mutation_li);
    // A server-side commit timestamp comes from TSO, so it must be newer than
    // every start timestamp allocated before the prewrite. An explicit start
    // timestamp outside this cluster's clock keeps the local `start_ts + 1`
    // fallback instead of jumping to the simulator's wall clock.
    let tso_ts = self.cluster.tso_one();
    let same_clock = req.start_ts >> TSO_LOGICAL_BIT == tso_ts >> TSO_LOGICAL_BIT;
    let base_ts = if same_clock {
      tso_ts.max(req.start_ts.saturating_add(1))
    } else {
      req.start_ts.saturating_add(1)
    };
    if one_pc {
      let commit_ts = req.min_commit_ts.max(base_ts);
      self
        .cluster
        .commit_write(write_li, req.start_ts, commit_ts, req.txn_source);
      self.cluster.drop_txn(req.start_ts);
      return Ok(PrewriteResp {
        min_commit_ts: commit_ts,
        one_pc_commit_ts: commit_ts,
        already_committed_ts: 0,
        region_cnt: 1,
      });
    }
    // An async commit is decided once every prewrite succeeds. The response
    // timestamp is what a reader resolves the surviving locks with, so the
    // locks must carry it; when it exceeds the client's upper bound the client
    // falls back to 2PC and the locks stay ordinary locks.
    let min_commit_ts = req.min_commit_ts.max(base_ts);
    let async_commit =
      req.use_async_commit && min_commit_ts != 0 && min_commit_ts <= req.max_commit_ts;
    self
      .cluster
      .prewrite_store_with_source(req.start_ts, write_li, req.txn_source);
    self.store_prewrite_lock_li(&req, min_commit_ts, async_commit);
    Ok(PrewriteResp {
      min_commit_ts,
      one_pc_commit_ts: 0,
      already_committed_ts: 0,
      region_cnt: 1,
    })
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    let txn_source = {
      let mut state = self.cluster.state.borrow_mut();
      state.commit_call_cnt = state.commit_call_cnt.saturating_add(1);
      state
        .prewrite_txn_source
        .get(&req.start_ts)
        .copied()
        .unwrap_or(0)
    };
    let write_li = self.cluster.txn_write_li(req.start_ts);
    self
      .cluster
      .commit_write(write_li, req.start_ts, req.commit_ts, txn_source);
    self.cluster.drop_txn(req.start_ts);
    Ok(CommitResp {
      commit_ts: req.commit_ts,
    })
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.cluster.drop_txn(req.start_ts);
    Ok(())
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    let single = req.force_single && req.key_li.len() <= 1;
    let wait_on_active = req.wait_on_active;
    self
      .cluster
      .pessimistic_lock(req, single, wait_on_active, &self.keyspace)
      .await
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    for key in &req.key_li {
      let physical = self.keyspace.pack_key(key);
      self
        .cluster
        .release_lock(&physical, req.start_ts, req.for_update_ts);
    }
    Ok(())
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    if let Some(commit_ts) = self.cluster.commit_ts_for(req.start_ts) {
      return Ok(CheckSecondaryResp {
        lock_li: Vec::new(),
        commit_ts,
      });
    }
    let lock_li = self
      .cluster
      .txn_lock_li(req.start_ts)
      .into_iter()
      .filter(|lock| req.key_li.is_empty() || req.key_li.contains(&lock.key))
      .collect();
    Ok(CheckSecondaryResp {
      lock_li,
      commit_ts: 0,
    })
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    let primary = req.primary.clone();
    let (action, commit_ts, lock_ttl, lock) = self.cluster.check_txn_status(req.lock_ts, &primary);
    Ok(CheckTxnStatusResp {
      lock_ttl,
      commit_ts,
      action,
      lock,
    })
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    self.cluster.resolve_txn(req.start_ts, req.commit_ts);
    Ok(())
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    let primary = self.keyspace.pack_key(&req.primary);
    Ok(self.cluster.heartbeat_lock(&primary, req.start_ts, req.ttl))
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    for entry in &req.mutation_li {
      let physical = self.keyspace.pack_key(&entry.key);
      let value = match entry.op {
        MutOp::Put => Some(entry.value.clone()),
        MutOp::Delete => None,
        MutOp::Lock | MutOp::SharedLock => continue,
      };
      self
        .cluster
        .txn_buffer_insert(req.start_ts, physical, value);
    }
    Ok(())
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<ValueLi> {
    Ok(
      req
        .key_li
        .iter()
        .map(|key| {
          let physical = self.keyspace.pack_key(key);
          self
            .cluster
            .txn_buffer_get(req.start_ts, &physical)
            .flatten()
        })
        .collect(),
    )
  }

  async fn get_store_safe_ts(
    &self,
    _store_id: u64,
    _start: &[u8],
    _end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    if let Some(kind) = budget.expired_kind(now) {
      return Err(KvError::Timeout(kind));
    }
    let state = self.cluster.state.borrow();
    Ok(compose(state.physical_ms, state.logical))
  }

  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    if let Some(kind) = req.budget.expired_kind(req.now) {
      return Err(KvError::Timeout(kind));
    }
    let store_id = req.task_li.first().map_or(0, |task| task.store_id);
    {
      let mut state = self.cluster.state.borrow_mut();
      if state.copr_call_li.len() >= MOCK_LOG_CAP {
        state.copr_call_li.drain(..MOCK_LOG_CAP / 2);
      }
      state.copr_call_li.push(MockCoprCall {
        paging_size: req.paging_size,
        is_cache_enabled: req.is_cache_enabled,
        single_region: req.single_region,
        task_cnt: req.task_li.len(),
        store_id,
      });
    }
    let mut batch = self.cluster.run_plan(&req);
    if req.paging_size > 0
      && req.task_li.len() == 1
      && let Some(task) = req.task_li.first()
    {
      // One page at a time. Rows carry opaque logical handles; the covered
      // range ends at the packed handle of the page's last row so the next
      // request resumes strictly after it.
      let start = self
        .keyspace
        .strip_key(&task.range.start)
        .unwrap_or(&task.range.start);
      if let Some(index) = batch
        .row_li
        .iter()
        .position(|row| !row.handle.is_empty() && row.handle.as_slice() == start)
      {
        batch.row_li.drain(..=index);
      }
      let keep = usize::try_from(req.paging_size).unwrap_or(usize::MAX);
      if batch.row_li.len() > keep
        && let Some(last) = keep
          .checked_sub(1)
          .and_then(|index| batch.row_li.get(index))
          .map(|row| row.handle.clone())
        && !last.is_empty()
      {
        batch.row_li.truncate(keep);
        batch.next_range = Some(coprocessor::KeyRange {
          start: task.range.start.clone(),
          end: self.keyspace.pack_key(&last),
        });
      }
    }
    Ok(batch)
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    if let Some(kind) = req.budget().expired_kind(req.now()) {
      return Err(KvError::Timeout(kind));
    }
    self
      .keyspace
      .validate_unsafe_destroy_range(req.start(), req.end(), MIN_PHYSICAL_TABLE_ID)?;
    self
      .cluster
      .destroy_range(req.start().to_vec(), req.end().to_vec());
    Ok(())
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    if self.cache.borrow().is_empty() {
      self.refresh_cache();
    }
    self.cluster.route(start, end)
  }

  fn uses_encoded_plan(&self) -> bool {
    false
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

/// Extracts the scanned table identifier from a plan.
fn plan_table_id(plan: &DagPlan) -> Option<i64> {
  fn walk(node: &ExecNode) -> Option<i64> {
    match node {
      ExecNode::TableScan { table_id, .. } | ExecNode::IndexScan { table_id, .. } => {
        Some(*table_id)
      }
      ExecNode::Selection { child, .. }
      | ExecNode::Projection { child, .. }
      | ExecNode::Aggregation { child, .. }
      | ExecNode::TopN { child, .. }
      | ExecNode::Limit { child, .. } => walk(child),
    }
  }
  walk(&plan.root)
}

/// A grouping or partition key with no per-value formatting allocation.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum GroupAtom {
  /// SQL `NULL`.
  Null,
  /// Signed integer.
  Int(i64),
  /// Unsigned integer.
  Uint(u64),
  /// Raw `f64` bits; bit equality keeps the key hashable.
  Float(u64),
  /// UTF-8 text.
  Text(String),
  /// Binary bytes.
  Bytea(Vec<u8>),
  /// Raw `f32` bits of a vector.
  Vector(Vec<u32>),
  /// Canonical decimal text, folding equal scales.
  Decimal(String),
}

/// Canonical group key of one decimal, folding equal scales.
fn decimal_key(value: &SqlDecimal) -> String {
  value.to_big_decimal().map_or_else(
    || value.to_string(),
    |decimal| decimal.normalized().to_string(),
  )
}

impl GroupAtom {
  /// Projects one value onto its hashable key form.
  fn of(value: &CoprValue) -> Self {
    match value {
      CoprValue::Null => Self::Null,
      CoprValue::Int(value) => Self::Int(*value),
      CoprValue::Uint(value) => Self::Uint(*value),
      CoprValue::Float(value) => Self::Float(value.to_bits()),
      CoprValue::Text(value) => Self::Text(value.clone()),
      CoprValue::Bytea(value) => Self::Bytea(value.clone()),
      CoprValue::Vector(value) => Self::Vector(value.iter().map(|elem| elem.to_bits()).collect()),
      CoprValue::Decimal(value) => Self::Decimal(decimal_key(value)),
    }
  }
}

/// Typed key of one group or partition.
type GroupKey = SmallVec<[GroupAtom; 4]>;

/// Group-by output values and streaming accumulators of one group.
type GroupState = (Vec<CoprValue>, Vec<AggSlot>);

/// One evaluated row set: a borrowed input slice or rows built by an executor.
enum RowView<'a> {
  /// Borrowed from the seeded table or a child result.
  Slice(&'a [CoprRow]),
  /// Materialized by a transforming executor.
  Owned(Vec<CoprRow>),
}

impl RowView<'_> {
  /// Borrowed rows of this view.
  #[inline]
  fn as_slice(&self) -> &[CoprRow] {
    match self {
      Self::Slice(slice) => slice,
      Self::Owned(vec) => vec,
    }
  }

  /// Materializes the view, cloning a borrowed slice only once.
  fn into_vec(self) -> Vec<CoprRow> {
    match self {
      Self::Slice(slice) => slice.to_vec(),
      Self::Owned(vec) => vec,
    }
  }
}

/// Evaluates one executor node over a borrowed or owned input.
fn eval_node<'a>(node: &ExecNode, input: RowView<'a>) -> RowView<'a> {
  match node {
    ExecNode::TableScan { .. } | ExecNode::IndexScan { .. } => input,
    ExecNode::Selection {
      condition_li,
      child,
    } => {
      let row_view = eval_node(child, input);
      let slice = row_view.as_slice();
      let mut keep_li = Vec::with_capacity(slice.len());
      for (index, row) in slice.iter().enumerate() {
        if condition_li
          .iter()
          .all(|expr| eval_expr(expr, row).is_true())
        {
          keep_li.push(index);
        }
      }
      if keep_li.len() == slice.len() {
        return row_view;
      }
      RowView::Owned(
        keep_li
          .into_iter()
          .map(|index| slice[index].clone())
          .collect(),
      )
    }
    ExecNode::Projection { expr_li, child } => {
      let row_view = eval_node(child, input);
      RowView::Owned(
        row_view
          .as_slice()
          .iter()
          .map(|row| CoprRow {
            handle: row.handle.clone(),
            col_li: expr_li.iter().map(|expr| eval_expr(expr, row)).collect(),
          })
          .collect(),
      )
    }
    ExecNode::Aggregation {
      group_by_li,
      agg_func_li,
      child,
      ..
    } => RowView::Owned(aggregate(
      group_by_li,
      agg_func_li,
      eval_node(child, input).as_slice(),
    )),
    ExecNode::TopN {
      order_by_li,
      limit,
      partition_by_li,
      child,
    } => RowView::Owned(top_n(
      eval_node(child, input).as_slice(),
      order_by_li,
      *limit,
      partition_by_li,
    )),
    ExecNode::Limit {
      limit,
      partition_by_li,
      child,
    } => limit_row_li(eval_node(child, input), *limit, partition_by_li),
  }
}

/// One streaming aggregate accumulator.
enum AggSlot {
  /// Row count of `COUNT(*)`.
  Count(u64),
  /// Running sum and value count.
  Sum { sum: f64, cnt: u64 },
  /// Running sum, squared sum and value count.
  Variance { sum: f64, sum_sq: f64, cnt: u64 },
  /// Running minimum.
  Min(Option<f64>),
  /// Running maximum.
  Max(Option<f64>),
  /// Aggregate without a local implementation.
  Unsupported,
}

impl AggSlot {
  /// Builds the accumulator of one aggregate expression.
  fn of(expr: &tipb::Expr) -> Self {
    let tp = expr.tp;
    if tp == tipb::ExprType::Count as i32 {
      Self::Count(0)
    } else if tp == tipb::ExprType::Sum as i32 || tp == tipb::ExprType::Avg as i32 {
      Self::Sum { sum: 0.0, cnt: 0 }
    } else if tp == tipb::ExprType::Std as i32
      || tp == tipb::ExprType::Stddev as i32
      || tp == tipb::ExprType::Variance as i32
    {
      Self::Variance {
        sum: 0.0,
        sum_sq: 0.0,
        cnt: 0,
      }
    } else if tp == tipb::ExprType::Min as i32 {
      Self::Min(None)
    } else if tp == tipb::ExprType::Max as i32 {
      Self::Max(None)
    } else {
      Self::Unsupported
    }
  }

  /// Folds one input row into the accumulator.
  fn add(&mut self, expr: &tipb::Expr, row: &CoprRow) {
    if let Self::Count(cnt) = self {
      *cnt = cnt.saturating_add(1);
      return;
    }
    let Some(value) = expr
      .child_li
      .first()
      .and_then(|child| eval_expr(child, row).as_f64())
    else {
      return;
    };
    match self {
      Self::Sum { sum, cnt } => {
        *sum += value;
        *cnt = cnt.saturating_add(1);
      }
      Self::Variance { sum, sum_sq, cnt } => {
        *sum += value;
        *sum_sq += value * value;
        *cnt = cnt.saturating_add(1);
      }
      Self::Min(best) => {
        *best = Some(best.map_or(value, |best| best.min(value)));
      }
      Self::Max(best) => {
        *best = Some(best.map_or(value, |best| best.max(value)));
      }
      Self::Count(_) | Self::Unsupported => {}
    }
  }

  /// Produces the output columns of one aggregate expression.
  fn finish(&self, expr: &tipb::Expr) -> Vec<CoprValue> {
    let tp = expr.tp;
    match self {
      Self::Count(cnt) => vec![CoprValue::Int(i64::try_from(*cnt).unwrap_or(i64::MAX))],
      Self::Sum { sum, cnt } if tp == tipb::ExprType::Avg as i32 => {
        vec![
          CoprValue::Int(i64::try_from(*cnt).unwrap_or(i64::MAX)),
          CoprValue::Float(*sum),
        ]
      }
      Self::Sum { sum, .. } => vec![CoprValue::Float(*sum)],
      Self::Variance { sum, sum_sq, cnt } => {
        let var = if *cnt == 0 {
          0.0
        } else {
          let count = *cnt as f64;
          (sum_sq / count - (sum / count) * (sum / count)).max(0.0)
        };
        vec![
          CoprValue::Int(i64::try_from(*cnt).unwrap_or(i64::MAX)),
          CoprValue::Float(*sum),
          CoprValue::Float(var),
        ]
      }
      Self::Min(best) => vec![CoprValue::Float(best.unwrap_or(f64::INFINITY))],
      Self::Max(best) => vec![CoprValue::Float(best.unwrap_or(f64::NEG_INFINITY))],
      Self::Unsupported => vec![CoprValue::Null],
    }
  }
}

/// Builds one grouping key from the grouping expressions.
fn group_key(group_by_li: &[tipb::Expr], row: &CoprRow) -> GroupKey {
  group_by_li
    .iter()
    .map(|expr| GroupAtom::of(&eval_expr(expr, row)))
    .collect()
}

/// Builds one partition key from the partitioning items.
fn partition_key(partition_by_li: &[tipb::ByItem], row: &CoprRow) -> GroupKey {
  partition_by_li
    .iter()
    .filter_map(|item| item.expr.as_ref())
    .map(|expr| GroupAtom::of(&eval_expr(expr, row)))
    .collect()
}

/// Applies one aggregation with streaming accumulators.
fn aggregate(
  group_by_li: &[tipb::Expr],
  agg_func_li: &[tipb::Expr],
  input_li: &[CoprRow],
) -> Vec<CoprRow> {
  let mut group_map: HashMap<GroupKey, GroupState> = HashMap::new();
  let mut order: Vec<GroupKey> = Vec::new();
  for row in input_li {
    let key = group_key(group_by_li, row);
    if !group_map.contains_key(&key) {
      let value_li = group_by_li
        .iter()
        .map(|expr| eval_expr(expr, row))
        .collect();
      let slot_li = agg_func_li.iter().map(AggSlot::of).collect();
      order.push(key.clone());
      group_map.insert(key.clone(), (value_li, slot_li));
    }
    let Some((_, slot_li)) = group_map.get_mut(&key) else {
      continue;
    };
    for (slot, expr) in slot_li.iter_mut().zip(agg_func_li) {
      slot.add(expr, row);
    }
  }
  if group_map.is_empty() && group_by_li.is_empty() {
    let slot_li = agg_func_li.iter().map(AggSlot::of).collect();
    group_map.insert(SmallVec::new(), (Vec::new(), slot_li));
    order.push(SmallVec::new());
  }
  let mut out = Vec::with_capacity(order.len());
  for key in order {
    let Some((mut col_li, slot_li)) = group_map.remove(&key) else {
      continue;
    };
    for (slot, expr) in slot_li.iter().zip(agg_func_li) {
      col_li.extend(slot.finish(expr));
    }
    out.push(CoprRow::new(Vec::new(), col_li));
  }
  out
}

/// Evaluates every ordering key of one row exactly once.
fn order_key(order_by_li: &[tipb::ByItem], row: &CoprRow) -> Vec<CoprValue> {
  order_by_li
    .iter()
    .map(|item| {
      item
        .expr
        .as_ref()
        .map_or(CoprValue::Null, |expr| eval_expr(expr, row))
    })
    .collect()
}

/// Compares two pre-evaluated ordering keys.
fn cmp_key(order_by_li: &[tipb::ByItem], left: &[CoprValue], right: &[CoprValue]) -> Ordering {
  for (position, item) in order_by_li.iter().enumerate() {
    let ord = cmp_value(
      left.get(position).unwrap_or(&CoprValue::Null),
      right.get(position).unwrap_or(&CoprValue::Null),
    );
    if ord != Ordering::Equal {
      return if item.desc { ord.reverse() } else { ord };
    }
  }
  Ordering::Equal
}

/// One key reference inside a bounded top-k heap.
struct HeapRow<'a> {
  /// Pre-evaluated ordering key.
  key: &'a [CoprValue],
  /// Descending flag of every ordering item.
  desc_li: &'a [bool],
  /// Index into the input row slice.
  index: usize,
}

impl HeapRow<'_> {
  /// Compares two heap entries by their ordering keys, breaking ties by input index.
  fn cmp_entry(&self, other: &Self) -> Ordering {
    for (position, desc) in self.desc_li.iter().copied().enumerate() {
      let ord = cmp_value(
        self.key.get(position).unwrap_or(&CoprValue::Null),
        other.key.get(position).unwrap_or(&CoprValue::Null),
      );
      if ord != Ordering::Equal {
        return if desc { ord.reverse() } else { ord };
      }
    }
    self.index.cmp(&other.index)
  }
}

impl PartialEq for HeapRow<'_> {
  fn eq(&self, other: &Self) -> bool {
    self.cmp_entry(other) == Ordering::Equal
  }
}

impl Eq for HeapRow<'_> {}

impl PartialOrd for HeapRow<'_> {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for HeapRow<'_> {
  fn cmp(&self, other: &Self) -> Ordering {
    self.cmp_entry(other)
  }
}

/// Selects the smallest `limit` indices of one partition.
fn select_top(
  mut index_li: Vec<usize>,
  key_li: &[Vec<CoprValue>],
  order_by_li: &[tipb::ByItem],
  limit: usize,
) -> Vec<usize> {
  if index_li.len() > limit {
    let desc_li: Vec<bool> = order_by_li.iter().map(|item| item.desc).collect();
    let mut heap: BinaryHeap<HeapRow<'_>> = BinaryHeap::with_capacity(limit);
    for &index in &index_li {
      let entry = HeapRow {
        key: &key_li[index],
        desc_li: &desc_li,
        index,
      };
      if heap.len() < limit {
        heap.push(entry);
      } else if let Some(worst) = heap.peek()
        && entry.cmp_entry(worst) == Ordering::Less
      {
        heap.pop();
        heap.push(entry);
      }
    }
    index_li = heap.into_iter().map(|entry| entry.index).collect();
  }
  index_li.sort_by(|&left, &right| {
    cmp_key(order_by_li, &key_li[left], &key_li[right]).then_with(|| left.cmp(&right))
  });
  index_li
}

/// Applies a top-N with optional partitioning.
fn top_n(
  row_li: &[CoprRow],
  order_by_li: &[tipb::ByItem],
  limit: u64,
  partition_by_li: &[tipb::ByItem],
) -> Vec<CoprRow> {
  let limit = usize::try_from(limit).unwrap_or(usize::MAX);
  if limit == 0 || row_li.is_empty() {
    return Vec::new();
  }
  let key_li: Vec<Vec<CoprValue>> = row_li
    .iter()
    .map(|row| order_key(order_by_li, row))
    .collect();
  if partition_by_li.is_empty() {
    let index_li = select_top((0..row_li.len()).collect(), &key_li, order_by_li, limit);
    return index_li
      .into_iter()
      .map(|index| row_li[index].clone())
      .collect();
  }
  let (mut group_map, order) = partition_index_map(row_li, partition_by_li);
  let mut out = Vec::new();
  for key in order {
    let Some(index_li) = group_map.remove(&key) else {
      continue;
    };
    let selected = select_top(index_li, &key_li, order_by_li, limit);
    out.extend(selected.into_iter().map(|index| row_li[index].clone()));
  }
  out
}

/// Grouped input indices plus their first-seen partition key order.
type PartitionIndex = (HashMap<GroupKey, Vec<usize>>, Vec<GroupKey>);

/// Groups row indices by partition key while preserving first-seen partition order.
fn partition_index_map(row_li: &[CoprRow], partition_by_li: &[tipb::ByItem]) -> PartitionIndex {
  let mut group_map: HashMap<GroupKey, Vec<usize>> = HashMap::new();
  let mut order: Vec<GroupKey> = Vec::new();
  for (index, row) in row_li.iter().enumerate() {
    let key = partition_key(partition_by_li, row);
    match group_map.get_mut(&key) {
      Some(index_li) => index_li.push(index),
      None => {
        order.push(key.clone());
        group_map.insert(key, vec![index]);
      }
    }
  }
  (group_map, order)
}

/// Applies a limit with optional partitioning.
fn limit_row_li<'a>(
  input: RowView<'a>,
  limit: u64,
  partition_by_li: &[tipb::ByItem],
) -> RowView<'a> {
  let limit = usize::try_from(limit).unwrap_or(usize::MAX);
  if partition_by_li.is_empty() {
    let row_cnt = input.as_slice().len();
    if limit >= row_cnt {
      return input;
    }
    return RowView::Owned(input.as_slice().iter().take(limit).cloned().collect());
  }
  let slice = input.as_slice();
  let (mut group_map, order) = partition_index_map(slice, partition_by_li);
  let mut out = Vec::new();
  for key in order {
    let Some(index_li) = group_map.remove(&key) else {
      continue;
    };
    out.extend(
      index_li
        .into_iter()
        .take(limit)
        .map(|index| slice[index].clone()),
    );
  }
  RowView::Owned(out)
}

/// Lossless comparison between signed/unsigned 64-bit integer and `f64` preserving `Ord`.
fn cmp_i128_f64(int_val: i128, float_val: f64) -> Ordering {
  // Exact IEEE-754 bounds bracketing all `i64` (`-2^63`) and `u64` (`2^64`).
  const MIN_I64_F64: f64 = -9_223_372_036_854_775_808.0_f64;
  const MAX_U64_PLUS_1_F64: f64 = 18_446_744_073_709_551_616.0_f64;

  if float_val.is_nan() {
    return if float_val.is_sign_negative() {
      Ordering::Greater
    } else {
      Ordering::Less
    };
  }
  if float_val < MIN_I64_F64 {
    return Ordering::Greater;
  }
  if float_val >= MAX_U64_PLUS_1_F64 {
    return Ordering::Less;
  }
  let trunc = float_val.trunc() as i128;
  match int_val.cmp(&trunc) {
    Ordering::Equal => 0.0_f64
      .partial_cmp(&float_val.fract())
      .unwrap_or(Ordering::Equal),
    ord => ord,
  }
}

/// Compares two values with a strict total order.
fn cmp_value(left: &CoprValue, right: &CoprValue) -> Ordering {
  match (left, right) {
    (CoprValue::Null, CoprValue::Null) => Ordering::Equal,
    (CoprValue::Null, _) => Ordering::Less,
    (_, CoprValue::Null) => Ordering::Greater,
    (CoprValue::Int(l), CoprValue::Int(r)) => l.cmp(r),
    (CoprValue::Uint(l), CoprValue::Uint(r)) => l.cmp(r),
    (CoprValue::Int(l), CoprValue::Uint(r)) => i128::from(*l).cmp(&i128::from(*r)),
    (CoprValue::Uint(l), CoprValue::Int(r)) => i128::from(*l).cmp(&i128::from(*r)),
    (CoprValue::Int(l), CoprValue::Float(r)) => cmp_i128_f64(i128::from(*l), *r),
    (CoprValue::Uint(l), CoprValue::Float(r)) => cmp_i128_f64(i128::from(*l), *r),
    (CoprValue::Float(l), CoprValue::Int(r)) => cmp_i128_f64(i128::from(*r), *l).reverse(),
    (CoprValue::Float(l), CoprValue::Uint(r)) => cmp_i128_f64(i128::from(*r), *l).reverse(),
    (CoprValue::Float(l), CoprValue::Float(r)) => l.total_cmp(r),
    (CoprValue::Bytea(l), CoprValue::Bytea(r)) => l.cmp(r),
    (CoprValue::Text(l), CoprValue::Text(r)) => l.cmp(r),
    (CoprValue::Decimal(l), CoprValue::Decimal(r)) => l.cmp(r),
    (CoprValue::Vector(l), CoprValue::Vector(r)) => l
      .iter()
      .zip(r.iter())
      .find_map(|(a, b)| match a.total_cmp(b) {
        Ordering::Equal => None,
        ord => Some(ord),
      })
      .unwrap_or_else(|| l.len().cmp(&r.len())),
    _ => value_kind_rank(left).cmp(&value_kind_rank(right)),
  }
}

/// Deterministic variant rank for heterogeneous value comparisons.
const fn value_kind_rank(value: &CoprValue) -> u8 {
  match value {
    CoprValue::Null => 0,
    CoprValue::Int(_) | CoprValue::Uint(_) | CoprValue::Float(_) => 1,
    CoprValue::Decimal(_) => 2,
    CoprValue::Bytea(_) => 3,
    CoprValue::Text(_) => 4,
    CoprValue::Vector(_) => 5,
  }
}

/// Evaluates one TiPB expression against one row.
fn eval_expr(expr: &tipb::Expr, row: &CoprRow) -> CoprValue {
  use tipb::{ExprType, ScalarFuncSig};
  let tp = expr.tp;
  if tp == ExprType::ColumnRef as i32 {
    let slot = read_i64(&expr.val).unwrap_or(-1);
    return usize::try_from(slot)
      .ok()
      .and_then(|slot| row.col_li.get(slot).cloned())
      .unwrap_or(CoprValue::Null);
  }
  if tp == ExprType::Int64 as i32 {
    return read_i64(&expr.val).map_or(CoprValue::Null, CoprValue::Int);
  }
  if tp == ExprType::Uint64 as i32 {
    return read_u64(&expr.val).map_or(CoprValue::Null, CoprValue::Uint);
  }
  if tp == ExprType::Float64 as i32 {
    return read_u64(&expr.val).map_or(CoprValue::Null, |bits| {
      CoprValue::Float(anydb_tuple::decode_comparable_f64(bits))
    });
  }
  if tp == ExprType::TiDbvectorFloat32 as i32 {
    return CoprValue::Vector(decode_vector(&expr.val));
  }
  if tp == ExprType::String as i32 || tp == ExprType::Bytes as i32 {
    if let Some(field) = expr.field_type.as_ref() {
      if field.array {
        return CoprValue::Vector(decode_vector(&expr.val));
      }
      // A `BLOB`/`bytea` literal is binary; decoding it as text would corrupt
      // non-UTF-8 bytes.
      if tp == ExprType::Bytes as i32 && field.tp == TP_BLOB {
        return CoprValue::Bytea(expr.val.clone());
      }
    }
    return CoprValue::Text(String::from_utf8_lossy(&expr.val).into_owned());
  }
  if tp == ExprType::Null as i32 {
    return CoprValue::Null;
  }
  if tp != ExprType::ScalarFunc as i32 {
    return CoprValue::Null;
  }
  let arg_li: Vec<CoprValue> = expr
    .child_li
    .iter()
    .map(|child| eval_expr(child, row))
    .collect();
  let sig = ScalarFuncSig::try_from(expr.sig).unwrap_or(ScalarFuncSig::Unspecified);
  eval_scalar(sig, &arg_li)
}

/// Evaluates one scalar signature.
fn eval_scalar(sig: tipb::ScalarFuncSig, arg_li: &[CoprValue]) -> CoprValue {
  use tipb::ScalarFuncSig;
  let left = arg_li.first().cloned().unwrap_or(CoprValue::Null);
  let right = arg_li.get(1).cloned().unwrap_or(CoprValue::Null);
  match sig {
    ScalarFuncSig::LogicalAnd => CoprValue::Int(i64::from(left.is_true() && right.is_true())),
    ScalarFuncSig::LogicalOr => CoprValue::Int(i64::from(left.is_true() || right.is_true())),
    ScalarFuncSig::UnaryNotInt => CoprValue::Int(i64::from(!left.is_true())),
    ScalarFuncSig::UnaryMinusInt => left
      .as_i64()
      .map_or(CoprValue::Null, |value| CoprValue::Int(-value)),
    ScalarFuncSig::PlusInt => int_bin(&left, &right, |l, r| l + r),
    ScalarFuncSig::MinusInt => int_bin(&left, &right, |l, r| l - r),
    ScalarFuncSig::MultiplyInt => int_bin(&left, &right, |l, r| l * r),
    ScalarFuncSig::IntDivideInt => match (left.as_i64(), right.as_i64()) {
      (Some(_), Some(0)) | (None, _) | (_, None) => CoprValue::Null,
      (Some(l), Some(r)) => CoprValue::Int(l / r),
    },
    ScalarFuncSig::ModInt => match (left.as_i64(), right.as_i64()) {
      (Some(_), Some(0)) | (None, _) | (_, None) => CoprValue::Null,
      (Some(l), Some(r)) => CoprValue::Int(l % r),
    },
    ScalarFuncSig::Eqint => bool_bin(&left, &right, |ord| ord == Ordering::Equal),
    ScalarFuncSig::Neint => bool_bin(&left, &right, |ord| ord != Ordering::Equal),
    ScalarFuncSig::Ltint => bool_bin(&left, &right, |ord| ord == Ordering::Less),
    ScalarFuncSig::Leint => bool_bin(&left, &right, |ord| ord != Ordering::Greater),
    ScalarFuncSig::Gtint => bool_bin(&left, &right, |ord| ord == Ordering::Greater),
    ScalarFuncSig::Geint => bool_bin(&left, &right, |ord| ord != Ordering::Less),
    ScalarFuncSig::Eqstring => bool_text(&left, &right, |l, r| l == r),
    ScalarFuncSig::Concat => CoprValue::Text(format!("{}{}", text_of(&left), text_of(&right))),
    ScalarFuncSig::VecL2DistanceSig => vector_distance(&left, &right, vector_l2),
    ScalarFuncSig::VecCosineDistanceSig => vector_distance(&left, &right, vector_cosine),
    ScalarFuncSig::VecNegativeInnerProductSig => vector_distance(&left, &right, vector_negative_ip),
    _ => CoprValue::Null,
  }
}

/// Applies an integer binary operator.
fn int_bin(left: &CoprValue, right: &CoprValue, op: impl Fn(i64, i64) -> i64) -> CoprValue {
  match (left.as_i64(), right.as_i64()) {
    (Some(left), Some(right)) => CoprValue::Int(op(left, right)),
    _ => CoprValue::Null,
  }
}

/// Applies an ordered comparison.
fn bool_bin(left: &CoprValue, right: &CoprValue, pred: impl Fn(Ordering) -> bool) -> CoprValue {
  match (left.as_f64(), right.as_f64()) {
    (Some(left), Some(right)) => {
      let ord = left.partial_cmp(&right).unwrap_or(Ordering::Equal);
      CoprValue::Int(i64::from(pred(ord)))
    }
    _ => CoprValue::Null,
  }
}

/// Applies a text comparison.
fn bool_text(left: &CoprValue, right: &CoprValue, pred: impl Fn(&str, &str) -> bool) -> CoprValue {
  match (left, right) {
    (CoprValue::Text(left), CoprValue::Text(right)) => CoprValue::Int(i64::from(pred(left, right))),
    _ => CoprValue::Null,
  }
}

/// Renders one value as text.
fn text_of(value: &CoprValue) -> String {
  match value {
    CoprValue::Text(text) => text.clone(),
    CoprValue::Int(value) => value.to_string(),
    CoprValue::Uint(value) => value.to_string(),
    CoprValue::Float(value) => value.to_string(),
    CoprValue::Decimal(value) => value.to_string(),
    CoprValue::Null | CoprValue::Bytea(_) | CoprValue::Vector(_) => String::new(),
  }
}

/// Applies one vector distance kernel.
fn vector_distance(
  left: &CoprValue,
  right: &CoprValue,
  kernel: impl Fn(&[f32], &[f32]) -> Option<f64>,
) -> CoprValue {
  match (left, right) {
    (CoprValue::Vector(left), CoprValue::Vector(right)) => {
      kernel(left, right).map_or(CoprValue::Null, CoprValue::Float)
    }
    _ => CoprValue::Null,
  }
}

/// Squared Euclidean distance.
fn vector_l2(left: &[f32], right: &[f32]) -> Option<f64> {
  if left.len() != right.len() {
    return None;
  }
  let mut sum = 0.0_f64;
  for (l, r) in left.iter().zip(right) {
    let diff = f64::from(*l) - f64::from(*r);
    sum += diff * diff;
  }
  Some(sum)
}

/// Cosine distance.
fn vector_cosine(left: &[f32], right: &[f32]) -> Option<f64> {
  if left.len() != right.len() {
    return None;
  }
  let mut dot = 0.0_f64;
  let mut ln = 0.0_f64;
  let mut rn = 0.0_f64;
  for (l, r) in left.iter().zip(right) {
    dot += f64::from(*l) * f64::from(*r);
    ln += f64::from(*l) * f64::from(*l);
    rn += f64::from(*r) * f64::from(*r);
  }
  if ln == 0.0 || rn == 0.0 {
    return None;
  }
  Some(1.0 - dot / (ln.sqrt() * rn.sqrt()))
}

/// Negative inner product.
fn vector_negative_ip(left: &[f32], right: &[f32]) -> Option<f64> {
  if left.len() != right.len() {
    return None;
  }
  Some(
    -left
      .iter()
      .zip(right)
      .map(|(l, r)| f64::from(*l) * f64::from(*r))
      .sum::<f64>(),
  )
}

/// Decodes one `u32_le(dim) || f32_le[]` vector literal.
fn decode_vector(raw: &[u8]) -> Vec<f32> {
  let dim = raw
    .get(..4)
    .and_then(|cell| cell.try_into().ok())
    .map_or(0, u32::from_le_bytes) as usize;
  let body = raw.get(4..).unwrap_or(&[]);
  body
    .as_chunks::<4>()
    .0
    .iter()
    .take(dim)
    .map(|chunk| f32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]))
    .collect()
}

/// Reads one TiKV comparable signed integer.
fn read_i64(raw: &[u8]) -> Option<i64> {
  anydb_tuple::decode_i64(raw).ok()
}

/// Reads one big-endian unsigned integer.
fn read_u64(raw: &[u8]) -> Option<u64> {
  let cell: [u8; 8] = raw.get(..8)?.try_into().ok()?;
  Some(u64::from_be_bytes(cell))
}
