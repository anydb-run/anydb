//! Streaming SSI predicate-epoch validation for fine-grained ranges (`r11k6`).

use core::{alloc::Layout, cell::Cell, future::pending};
use std::{
  alloc::{GlobalAlloc, System},
  error,
  rc::Rc,
  time::Instant,
};

use anydb_base::{AdaptiveWindow, ColId, OwnedDatum, TimeoutBudget};
use anydb_index::Handle;
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult,
  MutationEntry, Route, ScanLockReq, ScanLockResp, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{
  Error, IsolationLevel, SqlTxn, SqlTxnCfg, TableStore, TxnStateTag, ssi_write_key,
};
use hio::{Either, MockRuntime};

mod support;

use support::{TestResult, begin, gc_ssi_epoch_all, table_meta};

const PHYS_TABLE: i64 = 1024;
const EPOCH_BATCH: i64 = 128;
const PAGES: [i64; 2] = [2_048, 6_144];

type PairLi = Vec<(Vec<u8>, Vec<u8>)>;
type PendScan = Option<(u64, usize)>;

fn row(id: i64, name: &str) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(id)),
    (ColId::new(2), OwnedDatum::Text(name.into())),
  ]
}

fn serializable_cfg() -> SqlTxnCfg {
  SqlTxnCfg::new()
    .optimistic()
    .with_isolation(IsolationLevel::Serializable)
}

/// Thread-local live-byte tracker that records the peak above `reset_peak`.
struct PeakAlloc;

thread_local! {
  static ALLOC_CUR: Cell<usize> = const { Cell::new(0) };
  static ALLOC_BASE: Cell<usize> = const { Cell::new(0) };
  static ALLOC_PEAK: Cell<usize> = const { Cell::new(0) };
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

// SAFETY: Every method forwards to the system allocator unchanged and only
// updates thread-local counters.
unsafe impl GlobalAlloc for PeakAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    // SAFETY: Forwarded caller contract.
    let ptr = unsafe { System.alloc(layout) };
    if !ptr.is_null() {
      note_alloc(layout.size());
    }
    ptr
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    // SAFETY: Forwarded caller contract.
    let ptr = unsafe { System.alloc_zeroed(layout) };
    if !ptr.is_null() {
      note_alloc(layout.size());
    }
    ptr
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    note_dealloc(layout.size());
    // SAFETY: Forwarded caller contract.
    unsafe { System.dealloc(ptr, layout) }
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    // SAFETY: Forwarded caller contract.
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
  let _ = ALLOC_CUR.try_with(|cur| {
    let cur = cur.get();
    let _ = ALLOC_BASE.try_with(|base| base.set(cur));
    let _ = ALLOC_PEAK.try_with(|peak| peak.set(0));
  });
}

fn peak_bytes() -> usize {
  ALLOC_PEAK.try_with(Cell::get).unwrap_or(0)
}

fn scan_bounds() -> (Vec<u8>, Vec<u8>) {
  (
    Handle::Int(1).encode_handle(),
    Handle::Int(11).encode_handle(),
  )
}

async fn seed_rows(cluster: &MockCluster, store: &TableStore, cfg: &SqlTxnCfg) -> TestResult {
  let mut setup = begin(cluster, cfg.clone()).await?;
  store.insert(&mut setup, &Handle::Int(5), &row(5, "five"))?;
  store.insert(&mut setup, &Handle::Int(7), &row(7, "seven"))?;
  setup.commit().await?;
  Ok(())
}

/// Inserts two rows and `epoch_n` additional serializable write epochs.
async fn seed_epochs(
  cluster: &MockCluster,
  store: &TableStore,
  cfg: &SqlTxnCfg,
  epoch_n: i64,
) -> TestResult {
  seed_rows(cluster, store, cfg).await?;
  let last = 2 + epoch_n;
  let mut next = 3_i64;
  while next <= last {
    let mut txn = begin(cluster, cfg.clone()).await?;
    let batch_end = (next + EPOCH_BATCH - 1).min(last);
    for id in next..=batch_end {
      txn.note_table_write(PHYS_TABLE, None, &store.row_key(&Handle::Int(id)));
    }
    txn.put(b"seed-marker", &next.to_be_bytes())?;
    txn.commit().await?;
    next = batch_end + 1;
  }
  Ok(())
}

#[test]
fn r11k6_streaming_validation_peak_is_bounded_by_page_buffer() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut peak_li = Vec::new();
    for epoch_n in PAGES {
      let cluster = MockCluster::new();
      let store = TableStore::new(table_meta(None), ColId::new(1))?;
      let cfg = serializable_cfg();
      seed_epochs(&cluster, &store, &cfg, epoch_n).await?;

      let lo = Handle::Int(1).encode_handle();
      let hi = Handle::Int(epoch_n + 4).encode_handle();
      let mut reader = begin(&cluster, cfg).await?;
      reset_peak();
      let rows = store
        .scan_raw_dir(&mut reader, (Some(&lo), Some(&hi)), 16, false)
        .await?;
      assert_eq!(rows.len(), 2, "query input must stay two rows");
      reader.commit().await?;
      peak_li.push(peak_bytes());
    }
    let small = peak_li[0];
    let large = peak_li[1];
    assert!(
      large <= small + 16 * 1024,
      "validation peak grew with epoch count: small={small} large={large}"
    );
    Ok(())
  })
}

#[test]
fn r11k6_new_and_rewritten_epoch_keys_conflict() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    for (op, row_id) in [("new-epoch", 6_i64), ("rewrite-epoch", 5_i64)] {
      let cluster = MockCluster::new();
      let store = TableStore::new(table_meta(None), ColId::new(1))?;
      let cfg = serializable_cfg();
      seed_rows(&cluster, &store, &cfg).await?;

      let (lo, hi) = scan_bounds();
      let mut reader = begin(&cluster, cfg.clone()).await?;
      let _ = store
        .scan_raw_dir(&mut reader, (Some(&lo), Some(&hi)), 16, false)
        .await?;

      let mut writer = begin(&cluster, cfg.clone()).await?;
      writer.note_table_write(PHYS_TABLE, None, &store.row_key(&Handle::Int(row_id)));
      writer.put(b"writer-marker", b"changed")?;
      writer.commit().await?;

      let err = reader
        .commit()
        .await
        .err()
        .ok_or_else(|| format!("expected conflict for {op}"))?;
      assert_eq!(err.sqlstate(), "40001", "wrong conflict code for {op}");
      assert!(
        matches!(err, Error::Serialization(_)),
        "wrong error for {op}"
      );
      assert_eq!(reader.state_tag(), TxnStateTag::Failed);
    }
    Ok(())
  })
}

#[test]
fn r11k6_old_snapshot_only_reclaimed_epoch_commits() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(None), ColId::new(1))?;
    let cfg = serializable_cfg();
    seed_rows(&cluster, &store, &cfg).await?;

    let (lo, hi) = scan_bounds();
    let mut reader = begin(&cluster, cfg).await?;
    let _ = store
      .scan_raw_dir(&mut reader, (Some(&lo), Some(&hi)), 16, false)
      .await?;

    let mut gc = begin(&cluster, SqlTxnCfg::new()).await?;
    let deleted =
      gc_ssi_epoch_all(&gc, PHYS_TABLE, None, Some(reader.start_ts())).await?;
    assert!(deleted >= 2, "historical epoch keys must be reclaimed");
    gc.rollback().await?;

    reader.commit().await?;
    Ok(())
  })
}

async fn prewrite_lock_keys(
  client: &MockTiKvClient,
  key_li: &[Vec<u8>],
  start_ts: u64,
) -> TestResult {
  let primary = key_li.first().ok_or("missing prewrite key")?.clone();
  let mutation_li: Vec<MutationEntry> = key_li
    .iter()
    .map(|key| MutationEntry::put(key, &start_ts.to_be_bytes()))
    .collect();
  let _resp = client
    .prewrite(PrewriteReq {
      mutation_li: Rc::new(mutation_li),
      primary,
      secondary_li: Vec::new(),
      start_ts,
      lock_ttl: 3_000,
      txn_size: u64::try_from(key_li.len()).map_err(|_| "txn size overflow")?,
      min_commit_ts: start_ts.saturating_add(1),
      try_one_pc: false,
      use_async_commit: false,
      max_commit_ts: u64::MAX,
      for_update_ts: 0,
      txn_source: 0,
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
      request_source: None,
    })
    .await?;
  Ok(())
}

#[test]
fn r11k6_cross_page_lock_conflict_reports_40001() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let client = MockTiKvClient::new(cluster.clone(), codec);
    let store = TableStore::new(table_meta(None), ColId::new(1))?;
    let cfg = serializable_cfg();
    seed_rows(&cluster, &store, &cfg).await?;

    let lo = Handle::Int(1).encode_handle();
    let hi = Handle::Int(1_100).encode_handle();
    let mut reader = begin(&cluster, cfg).await?;
    let _ = store
      .scan_raw_dir(&mut reader, (Some(&lo), Some(&hi)), 16, false)
      .await?;

    let own_key_li: Vec<Vec<u8>> = (3..3 + 1_024)
      .map(|id| ssi_write_key(PHYS_TABLE, None, &store.row_key(&Handle::Int(id))))
      .collect();
    prewrite_lock_keys(&client, &own_key_li, reader.start_ts()).await?;
    let conflict_key = ssi_write_key(PHYS_TABLE, None, &store.row_key(&Handle::Int(3 + 1_024)));
    prewrite_lock_keys(&client, &[conflict_key], cluster.tso_one()).await?;

    cluster.clear_scan_lock_log();
    let err = reader
      .commit()
      .await
      .err()
      .ok_or("expected cross-page lock conflict")?;
    assert_eq!(err.sqlstate(), "40001");
    assert!(matches!(err, Error::Serialization(_)));
    assert!(
      cluster.scan_lock_call_cnt() >= 2,
      "conflicting lock must be found on the second scan_lock page"
    );
    Ok(())
  })
}

/// Mock client that can park or fail a scan at one snapshot timestamp.
#[derive(Clone)]
struct ScanGateClient {
  inner: MockTiKvClient,
  pend_scan: Rc<Cell<PendScan>>,
  entered: Rc<Cell<bool>>,
  fail_scan_ts: Rc<Cell<Option<u64>>>,
}

impl ScanGateClient {
  fn new(cluster: &MockCluster) -> Result<Self, Box<dyn error::Error>> {
    let codec = cluster.codec("anydb")?;
    Ok(Self {
      inner: MockTiKvClient::new(cluster.clone(), codec),
      pend_scan: Rc::new(Cell::new(None)),
      entered: Rc::new(Cell::new(false)),
      fail_scan_ts: Rc::new(Cell::new(None)),
    })
  }
}

impl KvIdentity for ScanGateClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for ScanGateClient {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    self.inner.prewrite(req).await
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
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

impl KvClient for ScanGateClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<PairLi> {
    if let Some((ts, skip)) = self.pend_scan.get()
      && req.ts == ts
    {
      if skip == 0 {
        self.entered.set(true);
        pending::<()>().await;
      } else {
        self.pend_scan.set(Some((ts, skip - 1)));
      }
    }
    if self.fail_scan_ts.get() == Some(req.ts) {
      return Err(KvError::RegionError("snapshot expired"));
    }
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<PairLi> {
    self.inner.scan_reverse(req).await
  }

  async fn scan_lock(&self, req: ScanLockReq) -> KvResult<ScanLockResp> {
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

async fn wait_flag(flag: Rc<Cell<bool>>) {
  while !flag.get() {
    hio::yield_now().await;
  }
}

#[test]
fn r11k6_expired_snapshot_failure_terminates_transaction() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(None), ColId::new(1))?;
    let cfg = serializable_cfg();
    seed_rows(&cluster, &store, &cfg).await?;

    let client = ScanGateClient::new(&cluster)?;
    let fail = Rc::clone(&client.fail_scan_ts);
    let mut reader = SqlTxn::begin(client, cfg).await?;
    let (lo, hi) = scan_bounds();
    let _ = store
      .scan_raw_dir(&mut reader, (Some(&lo), Some(&hi)), 16, false)
      .await?;

    fail.set(Some(reader.start_ts()));
    let err = reader
      .commit()
      .await
      .err()
      .ok_or("expected expired snapshot failure")?;
    assert!(
      matches!(err, Error::Kv(KvError::RegionError("snapshot expired"))),
      "unexpected err: {err:?}"
    );
    assert_eq!(reader.state_tag(), TxnStateTag::Failed);
    assert!(matches!(
      reader.commit().await,
      Err(Error::InFailedTransaction)
    ));
    reader.rollback().await?;
    assert_eq!(reader.state_tag(), TxnStateTag::Idle);
    Ok(())
  })
}

#[test]
fn r11k6_cancel_during_validation_rolls_back_locks() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let store = TableStore::new(table_meta(None), ColId::new(1))?;
    let mut cfg = serializable_cfg();
    cfg.kv.forbid_one_pc = true;
    cfg.kv.forbid_async_commit = true;

    let client = ScanGateClient::new(&cluster)?;
    let pend = Rc::clone(&client.pend_scan);
    let entered = Rc::clone(&client.entered);
    let mut txn = SqlTxn::begin(client, cfg).await?;
    let start_ts = txn.start_ts();
    let (lo, hi) = scan_bounds();
    let _ = store
      .scan_raw_dir(&mut txn, (Some(&lo), Some(&hi)), 16, false)
      .await?;
    txn.put(b"cancel-write", b"value")?;

    // Skip the staging validation scan and park inside the commit check scan.
    pend.set(Some((start_ts, 1)));
    let outcome = hio::select(txn.commit(), wait_flag(entered)).await;
    match outcome {
      Either::Left(Ok(_)) => panic!("commit finished instead of parking"),
      Either::Left(Err(err)) => panic!("commit failed instead of parking: {err:?}"),
      Either::Right(()) => {}
    }
    assert!(
      cluster.lock_cnt() > 0,
      "prewrite locks must exist before the cancelled validation"
    );

    txn.rollback().await?;
    assert_eq!(txn.state_tag(), TxnStateTag::Idle);
    assert_eq!(cluster.lock_cnt(), 0);
    assert!(matches!(txn.commit().await, Err(Error::NotActive)));
    Ok(())
  })
}
