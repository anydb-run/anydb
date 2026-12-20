//! Ordered SSI interval registration without quadratic rescanning (`r19k7`).

use core::{alloc::Layout, cell::Cell, cmp::Ordering, ops::Bound};
use std::{
  alloc::{GlobalAlloc, System},
  collections::{BTreeMap, BTreeSet},
  error,
  rc::Rc,
  time::Instant,
};

use anydb_base::{AdaptiveWindow, ColId, OwnedDatum, ScopeId, TimeoutBudget};
use anydb_catalog::FIRST_NORMAL_TXID;
use anydb_index::Handle;
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvIdentity, KvResult, Route,
  ScanLockReq, ScanLockResp, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{IsolationLevel, SqlTxn, SqlTxnCfg, TableStore, ssi_range_bounds};
use hio::MockRuntime;
use smallvec::SmallVec;

mod support;

use support::{TestResult, begin, table_meta};

const PHYS_TABLE: i64 = 1024;
const DISCRETE_N: i64 = 4_096;
const DOMAIN_MAX: i64 = 128;

/// Thread-local live-byte tracker that records peak allocations above baseline.
struct PeakAlloc;

thread_local! {
  static ALLOC_CUR: Cell<usize> = const { Cell::new(0) };
  static ALLOC_BASE: Cell<usize> = const { Cell::new(0) };
  static ALLOC_PEAK: Cell<usize> = const { Cell::new(0) };
  static CMP_CNT: Cell<usize> = const { Cell::new(0) };
}

fn note_alloc(size: usize) {
  let _ = ALLOC_CUR.try_with(|cur| {
    let next = cur.get().saturating_add(size);
    cur.set(next);
    if let Ok(base) = ALLOC_BASE.try_with(Cell::get)
      && next > base
      && let Ok(peak) = ALLOC_PEAK.try_with(Cell::get)
      && next - base > peak
    {
      let _ = ALLOC_PEAK.try_with(|cell| cell.set(next - base));
    }
  });
}

fn note_dealloc(size: usize) {
  let _ = ALLOC_CUR.try_with(|cur| cur.set(cur.get().saturating_sub(size)));
}

// SAFETY: Every method delegates directly to the system allocator and updates
// thread-local allocation counters only.
unsafe impl GlobalAlloc for PeakAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    // SAFETY: Caller satisfies `GlobalAlloc::alloc` contract.
    let ptr = unsafe { System.alloc(layout) };
    if !ptr.is_null() {
      note_alloc(layout.size());
    }
    ptr
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    // SAFETY: Caller satisfies `GlobalAlloc::alloc_zeroed` contract.
    let ptr = unsafe { System.alloc_zeroed(layout) };
    if !ptr.is_null() {
      note_alloc(layout.size());
    }
    ptr
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    note_dealloc(layout.size());
    // SAFETY: Caller satisfies `GlobalAlloc::dealloc` contract.
    unsafe { System.dealloc(ptr, layout) };
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    // SAFETY: Caller satisfies `GlobalAlloc::realloc` contract.
    let next = unsafe { System.realloc(ptr, layout, new_size) };
    if !next.is_null() {
      note_dealloc(layout.size());
      note_alloc(new_size);
    }
    next
  }
}

#[global_allocator]
static PEAK_ALLOC: PeakAlloc = PeakAlloc;

fn reset_peak() {
  let cur = ALLOC_CUR.with(Cell::get);
  ALLOC_BASE.with(|cell| cell.set(cur));
  ALLOC_PEAK.with(|cell| cell.set(0));
}

fn peak_bytes() -> usize {
  ALLOC_PEAK.with(Cell::get)
}

#[derive(Debug, Default, Clone, Copy)]
struct RpcCounts {
  tso: usize,
  get: usize,
  scan: usize,
  scan_lock: usize,
  prewrite: usize,
  commit: usize,
}

#[derive(Clone)]
struct CountingClient {
  inner: MockTiKvClient,
  counts: Rc<Cell<RpcCounts>>,
}

impl CountingClient {
  fn new(inner: MockTiKvClient) -> Self {
    Self {
      inner,
      counts: Rc::new(Cell::new(RpcCounts::default())),
    }
  }

  fn counts(&self) -> RpcCounts {
    self.counts.get()
  }

  fn reset(&self) {
    self.counts.set(RpcCounts::default());
  }

  fn bump(&self, update: impl FnOnce(&mut RpcCounts)) {
    let mut current = self.counts.get();
    update(&mut current);
    self.counts.set(current);
  }
}

impl KvIdentity for CountingClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for CountingClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.bump(|c| c.prewrite += 1);
    self.inner.prewrite(req).await
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    self.bump(|c| c.commit += 1);
    self.inner.commit(req).await
  }

  async fn rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.rollback(req).await
  }

  async fn pessimistic_lock(&self, req: PessimisticReq) -> KvResult<PessimisticResp> {
    self.inner.pessimistic_lock(req).await
  }

  async fn pessimistic_rollback(&self, req: RollbackReq) -> KvResult<()> {
    self.inner.pessimistic_rollback(req).await
  }

  async fn check_secondary_lock(&self, req: CheckSecondaryReq) -> KvResult<CheckSecondaryResp> {
    self.inner.check_secondary_lock(req).await
  }

  async fn check_txn_status(&self, req: CheckTxnStatusReq) -> KvResult<CheckTxnStatusResp> {
    self.inner.check_txn_status(req).await
  }

  async fn resolve_lock(&self, req: ResolveLockReq) -> KvResult<()> {
    self.inner.resolve_lock(req).await
  }

  async fn heartbeat(&self, req: HeartbeatReq) -> KvResult<u64> {
    self.inner.heartbeat(req).await
  }

  async fn flush(&self, req: FlushReq) -> KvResult<()> {
    self.inner.flush(req).await
  }

  async fn buffer_get(&self, req: BufferGetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.buffer_get(req).await
  }
}

impl KvClient for CountingClient {
  async fn tso(&self) -> KvResult<u64> {
    self.bump(|c| c.tso += 1);
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.bump(|c| c.get += 1);
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.bump(|c| c.scan += 1);
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.bump(|c| c.scan += 1);
    self.inner.scan_reverse(req).await
  }

  async fn scan_lock(&self, req: ScanLockReq) -> KvResult<ScanLockResp> {
    self.bump(|c| c.scan_lock += 1);
    self.inner.scan_lock(req).await
  }

  async fn get_store_safe_ts(
    &self,
    store_id: u64,
    start: &[u8],
    end: &[u8],
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<u64> {
    self
      .inner
      .get_store_safe_ts(store_id, start, end, budget, now)
      .await
  }

  async fn coprocessor(&self, req: CoprReq) -> KvResult<CoprBatch> {
    self.inner.coprocessor(req).await
  }

  async fn destroy_range(&self, req: DestroyReq) -> KvResult<()> {
    self.inner.destroy_range(req).await
  }

  fn route(&self, start: &[u8], end: &[u8]) -> Vec<Route> {
    self.inner.route(start, end)
  }

  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.inner.window(store_id)
  }

  fn route_prefix(&self, start: &[u8], end: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_prefix(start, end, max_region)
  }

  fn route_suffix(&self, lower: &[u8], upper: &[u8], max_region: usize) -> Vec<Route> {
    self.inner.route_suffix(lower, upper, max_region)
  }

  async fn warm_prefix(
    &self,
    start: &[u8],
    end: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self.inner.warm_prefix(start, end, max_region, budget).await
  }

  async fn warm_suffix(
    &self,
    lower: &[u8],
    upper: &[u8],
    max_region: usize,
    budget: TimeoutBudget,
  ) -> KvResult<()> {
    self
      .inner
      .warm_suffix(lower, upper, max_region, budget)
      .await
  }

  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }

  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

/// Comparison-counting wrapper mirroring the ordered `BTreeMap` interval set.
#[derive(Clone, Debug)]
struct CountedKey(i64);

impl PartialEq for CountedKey {
  fn eq(&self, other: &Self) -> bool {
    self.cmp(other) == Ordering::Equal
  }
}

impl Eq for CountedKey {}

impl PartialOrd for CountedKey {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for CountedKey {
  fn cmp(&self, other: &Self) -> Ordering {
    CMP_CNT.with(|cell| cell.set(cell.get().saturating_add(1)));
    self.0.cmp(&other.0)
  }
}

/// Mirrors `RangeEpochSet::insert` so tests can verify exact comparison bounds.
fn insert_counted(interval_map: &mut BTreeMap<CountedKey, i64>, begin: i64, end: i64) {
  if begin >= end {
    return;
  }
  let begin_key = CountedKey(begin);
  let mut merge_prev = false;
  if let Some((_, prev_end)) = interval_map.range(..=&begin_key).next_back()
    && *prev_end >= begin
  {
    if *prev_end >= end {
      return;
    }
    merge_prev = true;
  }

  let mut merged_end = end;
  let end_key = CountedKey(merged_end);
  let mut remove_li: SmallVec<[CountedKey; 4]> = SmallVec::new();
  for (succ_begin, _) in interval_map.range((Bound::Excluded(&begin_key), Bound::Included(&end_key)))
  {
    remove_li.push(succ_begin.clone());
  }
  for key in remove_li {
    if let Some(removed_end) = interval_map.remove(&key)
      && removed_end > merged_end
    {
      merged_end = removed_end;
    }
  }
  if merge_prev {
    if let Some((_, prev_end)) = interval_map.range_mut(..=&begin_key).next_back() {
      *prev_end = merged_end;
    }
  } else {
    interval_map.insert(begin_key, merged_end);
  }
}

fn row(id: i64, name: &str) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(id)),
    (ColId::new(2), OwnedDatum::Text(name.into())),
  ]
}

fn serial_cfg() -> SqlTxnCfg {
  SqlTxnCfg::new()
    .optimistic()
    .with_isolation(IsolationLevel::Serializable)
}

type Pair = (Vec<u8>, Vec<u8>);

async fn begin_counted(
  cluster: &MockCluster,
  cfg: SqlTxnCfg,
) -> Result<(SqlTxn<CountingClient>, CountingClient), Box<dyn error::Error>> {
  let codec = cluster.codec("anydb")?;
  let client = CountingClient::new(MockTiKvClient::new(cluster.clone(), codec));
  let mut txn = SqlTxn::begin(client.clone(), cfg).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok((txn, client))
}

fn assert_canonical_and_matches_model(
  store: &TableStore,
  scope_id: Option<ScopeId>,
  actual_li: &[Pair],
  model_set: &BTreeSet<i64>,
) -> TestResult {
  // Canonical form: every interval is non-empty and strictly separated.
  for (begin, end) in actual_li {
    assert!(begin < end, "tracked interval must be non-empty");
  }
  for pair in actual_li.windows(2) {
    assert!(
      pair[0].1 < pair[1].0,
      "adjacent or overlapping intervals must be coalesced"
    );
  }

  let mut expected_li = Vec::new();
  let mut start: Option<i64> = None;
  let mut prev: Option<i64> = None;
  for &point in model_set {
    match (start, prev) {
      (None, _) => {
        start = Some(point);
        prev = Some(point);
      }
      (Some(_), Some(last)) if point == last + 1 => {
        prev = Some(point);
      }
      (Some(s), Some(last)) => {
        let lo = store.row_key(&Handle::Int(s));
        let hi = store.row_key(&Handle::Int(last + 1));
        expected_li.push(ssi_range_bounds(PHYS_TABLE, scope_id, &lo, &hi));
        start = Some(point);
        prev = Some(point);
      }
      (Some(_), None) => return Err("invalid model state".into()),
    }
  }
  if let (Some(s), Some(last)) = (start, prev) {
    let lo = store.row_key(&Handle::Int(s));
    let hi = store.row_key(&Handle::Int(last + 1));
    expected_li.push(ssi_range_bounds(PHYS_TABLE, scope_id, &lo, &hi));
  }

  assert_eq!(actual_li, expected_li.as_slice());

  // Point-by-point membership equivalence over the whole domain.
  for point in 0..DOMAIN_MAX {
    let probe = ssi_range_bounds(
      PHYS_TABLE,
      scope_id,
      &store.row_key(&Handle::Int(point)),
      &store.row_key(&Handle::Int(point + 1)),
    )
    .0;
    let in_actual = actual_li
      .iter()
      .any(|(begin, end)| begin.as_slice() <= probe.as_slice() && probe.as_slice() < end.as_slice());
    assert_eq!(in_actual, model_set.contains(&point), "mismatch at point {point}");
  }
  Ok(())
}

async fn run_case(
  cluster: &MockCluster,
  store: &TableStore,
  scope_id: Option<ScopeId>,
  input_li: &[(i64, i64)],
) -> TestResult {
  let mut txn = begin(cluster, serial_cfg()).await?;
  let mut model_set = BTreeSet::new();
  for &(lo, hi) in input_li {
    let lo_key = store.row_key(&Handle::Int(lo));
    let hi_key = store.row_key(&Handle::Int(hi));
    txn
      .track_range_epoch(PHYS_TABLE, scope_id, &lo_key, &hi_key)
      .await?;
    for point in lo..hi {
      model_set.insert(point);
    }
  }
  assert_canonical_and_matches_model(store, scope_id, txn.range_epoch_li(), &model_set)?;
  txn.rollback().await?;
  Ok(())
}

#[test]
fn range_epoch_matches_point_set_model_on_all_shapes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(None), ColId::new(1))?;
    let scoped_store = TableStore::new(table_meta(Some(7)), ColId::new(1))?;

    // Empty and inverted intervals.
    run_case(&cluster, &store, None, &[]).await?;
    run_case(&cluster, &store, None, &[(10, 10), (20, 15), (0, 0)]).await?;

    // Adjacent ascending, descending, and bridge merge.
    let adj_asc: Vec<(i64, i64)> = (0..32).map(|i| (i, i + 1)).collect();
    let adj_desc: Vec<(i64, i64)> = (0..32).rev().map(|i| (i, i + 1)).collect();
    run_case(&cluster, &store, None, &adj_asc).await?;
    run_case(&cluster, &store, None, &adj_desc).await?;
    run_case(
      &cluster,
      &store,
      None,
      &[(10, 15), (20, 25), (30, 35), (15, 20), (25, 30)],
    )
    .await?;

    // Contained, identical, boundary-touching, and outer covering merges.
    run_case(
      &cluster,
      &store,
      None,
      &[
        (10, 40),
        (10, 40),
        (15, 25),
        (10, 20),
        (30, 40),
        (5, 50),
      ],
    )
    .await?;
    run_case(
      &cluster,
      &store,
      None,
      &[(2, 4), (6, 8), (10, 12), (14, 16), (0, 18)],
    )
    .await?;

    // Discrete intervals with gaps must never be filled.
    let discrete: Vec<(i64, i64)> = (0..32).map(|i| (2 * i, 2 * i + 1)).collect();
    let discrete_rev: Vec<(i64, i64)> = discrete.iter().copied().rev().collect();
    run_case(&cluster, &store, None, &discrete).await?;
    run_case(&cluster, &store, None, &discrete_rev).await?;

    // Out-of-order pseudo-random mixture (deterministic LCG).
    let mut seed = 0x51a7_2b9d_u64;
    let mut shuffled = Vec::new();
    for _ in 0..80 {
      seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
      let lo = i64::try_from((seed >> 32) % 100)?;
      seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
      let width = i64::try_from((seed >> 32) % 6)?;
      shuffled.push((lo, lo + width));
    }
    run_case(&cluster, &store, None, &shuffled).await?;
    run_case(&cluster, &scoped_store, Some(ScopeId::new(7)), &shuffled).await?;
    Ok(())
  })
}

#[test]
fn discrete_4096_registration_is_nlogn_bounded_and_rpc_free() -> TestResult {
  // 1. Exact comparison count check on the ordered BTreeMap algorithm.
  let mut last_ratio = 0.0_f64;
  for n in [512_i64, 1_024, 2_048, DISCRETE_N] {
    let mut map = BTreeMap::new();
    CMP_CNT.with(|cell| cell.set(0));
    for i in 0..n {
      insert_counted(&mut map, 2 * i, 2 * i + 1);
    }
    let cmp_asc = CMP_CNT.with(Cell::get);
    assert_eq!(map.len(), usize::try_from(n)?);

    let mut rev_map = BTreeMap::new();
    CMP_CNT.with(|cell| cell.set(0));
    for i in (0..n).rev() {
      insert_counted(&mut rev_map, 2 * i, 2 * i + 1);
    }
    let cmp_rev = CMP_CNT.with(Cell::get);
    assert_eq!(rev_map.len(), usize::try_from(n)?);

    let mut adj_map = BTreeMap::new();
    CMP_CNT.with(|cell| cell.set(0));
    for i in 0..n {
      insert_counted(&mut adj_map, i, i + 1);
    }
    let cmp_adj = CMP_CNT.with(Cell::get);
    assert_eq!(adj_map.len(), 1);

    let n_f = n as f64;
    let bound = 24.0 * n_f * n_f.log2();
    let ratio = cmp_asc as f64 / (n_f * n_f.log2());
    last_ratio = ratio;
    assert!(
      (cmp_asc as f64) <= bound && (cmp_rev as f64) <= bound,
      "n={n}: cmp_asc={cmp_asc}, cmp_rev={cmp_rev}, bound={bound:.0}"
    );
    assert!(
      cmp_adj <= usize::try_from(n)? * 16,
      "n={n}: adjacent cmp={cmp_adj} must stay linear"
    );
    if n == DISCRETE_N {
      let old_merge_cmp = usize::try_from(n * (n - 1) / 2)?;
      assert!(
        cmp_asc < old_merge_cmp / 10,
        "cmp_asc={cmp_asc} must stay far below old merge count {old_merge_cmp}"
      );
    }
  }
  assert!(last_ratio < 24.0);

  // 2. End-to-end SqlTxn registration, peak heap bytes, and RPC counts.
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(None), ColId::new(1))?;
    let (mut txn, client) = begin_counted(&cluster, serial_cfg()).await?;
    let key_li: Vec<Pair> = (0..DISCRETE_N)
      .map(|i| {
        (
          store.row_key(&Handle::Int(2 * i)),
          store.row_key(&Handle::Int(2 * i + 1)),
        )
      })
      .collect();

    client.reset();
    reset_peak();
    for (lo, hi) in &key_li {
      txn.track_range_epoch(PHYS_TABLE, None, lo, hi).await?;
    }
    let reg_peak = peak_bytes();
    let reg_rpc = client.counts();
    assert_eq!(reg_rpc.tso, 0);
    assert_eq!(reg_rpc.get, 0);
    assert_eq!(reg_rpc.scan, 0);
    assert_eq!(reg_rpc.scan_lock, 0);
    assert_eq!(reg_rpc.prewrite, 0);
    assert_eq!(reg_rpc.commit, 0);

    let tracked_li = txn.range_epoch_li();
    assert_eq!(tracked_li.len(), usize::try_from(DISCRETE_N)?);
    for pair in tracked_li.windows(2) {
      assert!(pair[0].1 < pair[1].0);
    }
    assert!(
      reg_peak < 4 * 1024 * 1024,
      "registering {DISCRETE_N} discrete intervals used excessive peak heap: {reg_peak} bytes"
    );

    // Repeating an already-covered interval keeps peak allocation bounded.
    let (mut dup_txn, dup_client) = begin_counted(&cluster, serial_cfg()).await?;
    let (first_lo, first_hi) = &key_li[0];
    dup_txn
      .track_range_epoch(PHYS_TABLE, None, first_lo, first_hi)
      .await?;
    reset_peak();
    for _ in 0..DISCRETE_N {
      dup_txn
        .track_range_epoch(PHYS_TABLE, None, first_lo, first_hi)
        .await?;
    }
    let dup_peak = peak_bytes();
    assert_eq!(dup_txn.range_epoch_li().len(), 1);
    assert!(dup_peak < 16_384, "repeated contained insert leaked {dup_peak} bytes");
    assert_eq!(dup_client.counts().scan, 0);

    // Read-only commit remote call breakdown stays proportional to tracked intervals.
    client.reset();
    txn.commit().await?;
    let commit_rpc = client.counts();
    assert_eq!(commit_rpc.scan_lock, usize::try_from(DISCRETE_N)?);
    assert_eq!(commit_rpc.scan, usize::try_from(DISCRETE_N)? * 2);
    assert_eq!(commit_rpc.prewrite, 0);
    assert_eq!(commit_rpc.commit, 0);
    dup_txn.rollback().await?;
    Ok(())
  })
}

#[test]
fn discrete_gap_and_merged_interval_commit_semantics_unchanged() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(None), ColId::new(1))?;

    // Reader tracks discrete [0,1), [2,3), [4,5).
    // Writer inserts in gap key 1 -> must NOT conflict.
    let mut reader_gap = begin(&cluster, serial_cfg()).await?;
    for i in 0..3_i64 {
      reader_gap
        .track_range_epoch(
          PHYS_TABLE,
          None,
          &store.row_key(&Handle::Int(2 * i)),
          &store.row_key(&Handle::Int(2 * i + 1)),
        )
        .await?;
    }
    assert_eq!(reader_gap.range_epoch_li().len(), 3);

    let mut gap_writer = begin(&cluster, serial_cfg()).await?;
    store.insert(&mut gap_writer, &Handle::Int(1), &row(1, "gap"))?;
    gap_writer.commit().await?;
    reader_gap.commit().await?;

    // Writer inserts in tracked interval [2, 3) -> MUST conflict with 40001.
    let mut reader_hit = begin(&cluster, serial_cfg()).await?;
    for i in 0..3_i64 {
      reader_hit
        .track_range_epoch(
          PHYS_TABLE,
          None,
          &store.row_key(&Handle::Int(2 * i)),
          &store.row_key(&Handle::Int(2 * i + 1)),
        )
        .await?;
    }
    let mut hit_writer = begin(&cluster, serial_cfg()).await?;
    store.insert(&mut hit_writer, &Handle::Int(2), &row(2, "hit"))?;
    hit_writer.commit().await?;
    let err = reader_hit
      .commit()
      .await
      .err()
      .ok_or("expected serialization conflict in tracked discrete interval")?;
    assert_eq!(err.sqlstate(), "40001");

    // Adjacent ranges [10, 20) and [20, 30) coalesce into [10, 30).
    let mut reader_adj = begin(&cluster, serial_cfg()).await?;
    reader_adj
      .track_range_epoch(
        PHYS_TABLE,
        None,
        &store.row_key(&Handle::Int(10)),
        &store.row_key(&Handle::Int(20)),
      )
      .await?;
    reader_adj
      .track_range_epoch(
        PHYS_TABLE,
        None,
        &store.row_key(&Handle::Int(20)),
        &store.row_key(&Handle::Int(30)),
      )
      .await?;
    assert_eq!(reader_adj.range_epoch_li().len(), 1);
    assert_eq!(
      reader_adj.range_epoch_li()[0],
      ssi_range_bounds(
        PHYS_TABLE,
        None,
        &store.row_key(&Handle::Int(10)),
        &store.row_key(&Handle::Int(30)),
      )
    );
    let mut boundary_writer = begin(&cluster, serial_cfg()).await?;
    store.insert(&mut boundary_writer, &Handle::Int(20), &row(20, "mid"))?;
    boundary_writer.commit().await?;
    let err = reader_adj
      .commit()
      .await
      .err()
      .ok_or("expected serialization conflict at merged boundary")?;
    assert_eq!(err.sqlstate(), "40001");

    // Upper excluded bound 30 does not conflict with [10, 30).
    let mut reader_edge = begin(&cluster, serial_cfg()).await?;
    reader_edge
      .track_range_epoch(
        PHYS_TABLE,
        None,
        &store.row_key(&Handle::Int(10)),
        &store.row_key(&Handle::Int(30)),
      )
      .await?;
    let mut edge_writer = begin(&cluster, serial_cfg()).await?;
    store.insert(&mut edge_writer, &Handle::Int(30), &row(30, "edge"))?;
    edge_writer.commit().await?;
    reader_edge.commit().await?;
    Ok(())
  })
}
