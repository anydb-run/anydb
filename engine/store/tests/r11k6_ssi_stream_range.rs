//! Streaming SSI predicate-epoch validation for fine-grained ranges (`r11k6`).

use core::{alloc::Layout, cell::Cell, future::pending};
use std::{
  alloc::{GlobalAlloc, System},
  error,
  rc::Rc,
};

use anydb_base::{ColId, OwnedDatum, Tso};
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, DeadlineMs, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode,
  LockWaitPolicy, ScanStatus, ShardFence, VersionedVal, WriteCond, WriteItem,
};
use anydb_store::{Error, IsolationLevel, SqlTxn, SqlTxnCfg, TableStore, TxnStateTag};
use hio::{Either, MockRuntime};
use hlc_clock::HlcTs;

mod support;

use support::{TestResult, begin, table_meta};

const PHYS_TABLE: i64 = 4096;
const EPOCH_BATCH: i64 = 128;
const PAGES: [i64; 2] = [2_048, 6_144];

type PendScan = Option<(u64, usize)>;

fn hlc_to_raw(ts: HlcTs) -> u64 {
  Tso::compose(ts.physical_ms, u64::from(ts.logical))
    .map(Tso::get)
    .unwrap_or(0)
}

async fn gc_ssi_epoch_all<B: KvStore>(
  txn: &SqlTxn<B>,
  phys_table_id: i64,
  safe_watermark_ts: Option<u64>,
) -> Result<usize, Box<dyn error::Error>> {
  let mut deleted = 0_usize;
  let mut cursor = Vec::new();
  loop {
    let (page_deleted, next) = txn
      .gc_ssi_epoch_page(phys_table_id, safe_watermark_ts, &cursor)
      .await?;
    deleted += page_deleted;
    let Some(next) = next else {
      break;
    };
    cursor = next;
  }
  Ok(deleted)
}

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

async fn seed_rows(cluster: &MockKvCluster, store: &TableStore, cfg: &SqlTxnCfg) -> TestResult {
  let mut setup = begin(cluster, cfg.clone()).await?;
  store.insert(&mut setup, &Handle::Int(5), &row(5, "five"))?;
  store.insert(&mut setup, &Handle::Int(7), &row(7, "seven"))?;
  setup.commit().await?;
  Ok(())
}

/// Inserts two rows and `epoch_n` additional serializable write epochs.
async fn seed_epochs(
  cluster: &MockKvCluster,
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
      txn.note_table_write(PHYS_TABLE, &store.row_key(&Handle::Int(id)));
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
      let cluster = MockKvCluster::new();
      let store = TableStore::new(table_meta(), ColId::new(1))?;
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
      let cluster = MockKvCluster::new();
      let store = TableStore::new(table_meta(), ColId::new(1))?;
      let cfg = serializable_cfg();
      seed_rows(&cluster, &store, &cfg).await?;

      let (lo, hi) = scan_bounds();
      let mut reader = begin(&cluster, cfg.clone()).await?;
      let _ = store
        .scan_raw_dir(&mut reader, (Some(&lo), Some(&hi)), 16, false)
        .await?;

      let mut writer = begin(&cluster, cfg.clone()).await?;
      writer.note_table_write(PHYS_TABLE, &store.row_key(&Handle::Int(row_id)));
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
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let cfg = serializable_cfg();
    seed_rows(&cluster, &store, &cfg).await?;

    let (lo, hi) = scan_bounds();
    let mut reader = begin(&cluster, cfg).await?;
    let _ = store
      .scan_raw_dir(&mut reader, (Some(&lo), Some(&hi)), 16, false)
      .await?;

    let mut gc = begin(&cluster, SqlTxnCfg::new()).await?;
    let deleted =
      gc_ssi_epoch_all(&gc, PHYS_TABLE, Some(reader.start_ts())).await?;
    assert!(deleted >= 2, "historical epoch keys must be reclaimed");
    gc.rollback().await?;

    reader.commit().await?;
    Ok(())
  })
}

async fn seed_conflict_page(
  cluster: &MockKvCluster,
  store: &TableStore,
  cfg: &SqlTxnCfg,
) -> TestResult {
  let mut writer = begin(cluster, cfg.clone()).await?;
  writer.note_table_write(PHYS_TABLE, &store.row_key(&Handle::Int(3 + 1_024)));
  writer.put(b"conflict-marker", b"x")?;
  writer.commit().await?;
  Ok(())
}

#[test]
fn r11k6_cross_page_lock_conflict_reports_40001() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let cfg = serializable_cfg();
    seed_epochs(&cluster, &store, &cfg, 1_024).await?;

    let lo = Handle::Int(1).encode_handle();
    let hi = Handle::Int(1_100).encode_handle();
    let gate = ScanGateStore::new(&cluster)?;
    let scan_cnt = Rc::clone(&gate.scan_cnt);
    let mut reader = SqlTxn::begin(gate, cfg.clone()).await?;
    let _ = store
      .scan_raw_dir(&mut reader, (Some(&lo), Some(&hi)), 16, false)
      .await?;

    seed_conflict_page(&cluster, &store, &cfg).await?;

    scan_cnt.set(0);
    let err = reader
      .commit()
      .await
      .err()
      .ok_or("expected cross-page conflict")?;
    assert_eq!(err.sqlstate(), "40001");
    assert!(matches!(err, Error::Serialization(_)));
    assert!(
      scan_cnt.get() >= 2,
      "conflicting epoch must be reached across paged validation scans"
    );
    Ok(())
  })
}

/// Mock store wrapper that can park, count, or fail a scan at one snapshot timestamp.
#[derive(Clone)]
struct ScanGateStore {
  inner: ScopedMemKvStore,
  pend_scan: Rc<Cell<PendScan>>,
  entered: Rc<Cell<bool>>,
  fail_scan_ts: Rc<Cell<Option<u64>>>,
  scan_cnt: Rc<Cell<usize>>,
}

struct ScanGateTxn {
  inner: ScopedMemKvTxn,
}

impl ScanGateStore {
  fn new(cluster: &MockKvCluster) -> Result<Self, Box<dyn error::Error>> {
    let codec = cluster.codec("anydb")?;
    Ok(Self {
      inner: cluster.scoped(codec),
      pend_scan: Rc::new(Cell::new(None)),
      entered: Rc::new(Cell::new(false)),
      fail_scan_ts: Rc::new(Cell::new(None)),
      scan_cnt: Rc::new(Cell::new(0)),
    })
  }
}

impl KvTxn for ScanGateTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, deadline).await
  }

  async fn scan(&self, range: &KeyRange, deadline: Option<DeadlineMs>) -> KvResult<Vec<KvPair>> {
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.put_cond(key, val, cond)
  }

  fn delete(&mut self, key: Vec<u8>) -> KvResult<()> {
    self.inner.delete(key)
  }

  fn delete_cond(&mut self, key: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    self.inner.delete_cond(key, cond)
  }

  async fn lock_keys(
    &mut self,
    key_li: &[&[u8]],
    mode: LockMode,
    wait: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self.inner.lock_keys(key_li, mode, wait, deadline).await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(self, deadline: Option<DeadlineMs>) -> KvResult<CommitRes> {
    self.inner.commit(deadline).await
  }

  async fn commit_fenced(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.inner.commit_fenced(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for ScanGateStore {
  type Txn = ScanGateTxn;

  fn epoch(&self) -> anydb_spi_type::Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<VersionedVal>> {
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self.scan_cnt.set(self.scan_cnt.get().saturating_add(1));
    let raw_ts = read_ts.map(hlc_to_raw);
    if let Some((ts, skip)) = self.pend_scan.get()
      && raw_ts == Some(ts)
    {
      if skip == 0 {
        self.entered.set(true);
        pending::<()>().await;
      } else {
        self.pend_scan.set(Some((ts, skip - 1)));
      }
    }
    if self.fail_scan_ts.get().is_some() && self.fail_scan_ts.get() == raw_ts {
      return Err(KvErr::StaleEpoch { expected: anydb_spi_type::Epoch::new(2), actual: anydb_spi_type::Epoch::new(1) });
    }
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.scan_cnt.set(self.scan_cnt.get().saturating_add(1));
    let raw_ts = read_ts.map(hlc_to_raw);
    if let Some((ts, skip)) = self.pend_scan.get()
      && raw_ts == Some(ts)
    {
      if skip == 0 {
        self.entered.set(true);
        pending::<()>().await;
      } else {
        self.pend_scan.set(Some((ts, skip - 1)));
      }
    }
    if self.fail_scan_ts.get().is_some() && self.fail_scan_ts.get() == raw_ts {
      return Err(KvErr::StaleEpoch { expected: anydb_spi_type::Epoch::new(2), actual: anydb_spi_type::Epoch::new(1) });
    }
    self.inner.scan_into(range, read_ts, out, deadline).await
  }

  async fn write_batch(&self, batch: &[WriteItem], deadline: Option<DeadlineMs>) -> KvResult<HlcTs> {
    self.inner.write_batch(batch, deadline).await
  }

  async fn write_batch_fenced(
    &self,
    fence_li: &[ShardFence],
    batch: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch_fenced(fence_li, batch, deadline).await
  }

  async fn delete_range(
    &self,
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self.inner.delete_range(start, end, deadline).await
  }

  async fn delete_range_fenced(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range_fenced(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(ScanGateTxn {
      inner: self.inner.begin(deadline).await?,
    })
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
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let cfg = serializable_cfg();
    seed_rows(&cluster, &store, &cfg).await?;

    let gate = ScanGateStore::new(&cluster)?;
    let fail = Rc::clone(&gate.fail_scan_ts);
    let mut reader = SqlTxn::begin(gate, cfg).await?;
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
      matches!(err, Error::Kv(KvErr::StaleEpoch { .. })),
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
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let mut cfg = serializable_cfg();
    cfg.forbid_one_pc = true;
    cfg.forbid_async_commit = true;

    let gate = ScanGateStore::new(&cluster)?;
    let pend = Rc::clone(&gate.pend_scan);
    let entered = Rc::clone(&gate.entered);
    let mut txn = SqlTxn::begin(gate, cfg).await?;
    let start_ts = txn.start_ts();
    let _ = txn.get(b"cancel-read").await?;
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
      cluster.store().active_lock_cnt() > 0,
      "read-set locks must exist before the cancelled validation"
    );

    txn.rollback().await?;
    assert_eq!(txn.state_tag(), TxnStateTag::Idle);
    assert_eq!(cluster.store().active_lock_cnt(), 0);
    assert!(matches!(txn.commit().await, Err(Error::NotActive)));
    Ok(())
  })
}
