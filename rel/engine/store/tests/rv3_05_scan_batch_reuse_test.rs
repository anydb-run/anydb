//! Regression tests for RV3_05: reusable `KvBatch` buffers in SSI scan/GC paths and
//! six boundary groups across `scan_into` consumers without per-row allocations.

use core::{cell::RefCell, future::Future};
use std::{error::Error as StdError, rc::Rc};

use anydb_base::{ColId, OwnedDatum};
use anydb_catalog::FIRST_NORMAL_TXID;
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, ScanStop, ShardFence, VersionedVal, WriteCond, WriteItem, WriteOp,
};
use anydb_spi_rel::{
  ColumnMeta, Handle as RelHandle, HandleLayout, PutMode, RelErr, RelScan, RelTxn, RowBatch,
  RowBytes, RowRange, ShardKey, TableKind, TableMeta,
};
use anydb_spi_type::{
  ColId as SpiColId, DatabaseId, DeadlineMs, Epoch, OrgId, OwnedDatum as SpiDatum, SchemaId,
  SchemaVer, SqlType, TableId, TenantId,
};
use anydb_store::{
  Error, IsolationLevel, KvRelEngine, SqlTxn, SqlTxnCfg, TableStore, encode_spi_row,
};
use hio::MockRuntime;
use hlc_clock::HlcTs;

mod support;

use support::{TestResult, begin, table_meta};

const PHYS_TABLE: i64 = 4096;
const TBL_ID: TableId = TableId::new(5030);
const DB_ID: DatabaseId = DatabaseId::new(10);
const SCHEMA_ID: SchemaId = SchemaId::new(100);

#[derive(Default)]
struct SpyState {
  store_scan_cnt: usize,
  store_scan_into_cnt: usize,
  txn_scan_cnt: usize,
  txn_scan_into_cnt: usize,
  page_cap: Option<usize>,
  batch_max_byte: Option<usize>,
  force_empty_more: bool,
  fail_commit_once: bool,
  store_cap_li: Vec<(usize, usize)>,
  txn_cap_li: Vec<(usize, usize)>,
}

#[derive(Clone)]
struct SpyStore {
  inner: ScopedMemKvStore,
  state: Rc<RefCell<SpyState>>,
}

impl SpyStore {
  fn new(cluster: &MockKvCluster) -> Result<Self, Box<dyn StdError>> {
    Ok(Self {
      inner: cluster.scoped_by_name("anydb")?,
      state: Rc::new(RefCell::new(SpyState::default())),
    })
  }

  fn reset_counts(&self) {
    let mut st = self.state.borrow_mut();
    st.store_scan_cnt = 0;
    st.store_scan_into_cnt = 0;
    st.txn_scan_cnt = 0;
    st.txn_scan_into_cnt = 0;
    st.store_cap_li.clear();
    st.txn_cap_li.clear();
  }
}

struct SpyTxn {
  inner: ScopedMemKvTxn,
  state: Rc<RefCell<SpyState>>,
}

fn cap_scan_range(range: &KeyRange, page_cap: Option<usize>) -> KeyRange {
  match page_cap {
    Some(cap) if range.limit > cap => {
      let mut capped = range.clone();
      capped.limit = cap;
      capped
    }
    _ => range.clone(),
  }
}

fn adjust_capped_status(
  range_limit: usize,
  out_len: usize,
  inner_status: ScanStatus,
) -> ScanStatus {
  if out_len >= range_limit {
    return inner_status;
  }
  match inner_status {
    ScanStatus::More(_) => ScanStatus::More(ScanStop::BatchFull),
    ScanStatus::Exhausted => ScanStatus::Exhausted,
  }
}

fn prepare_spy_scan_into(
  state: &Rc<RefCell<SpyState>>,
  is_store: bool,
  range: &KeyRange,
  out: &mut KvBatch,
) -> Result<KeyRange, ScanStatus> {
  let (page_cap, batch_max_byte, force_empty_more) = {
    let mut st = state.borrow_mut();
    if is_store {
      st.store_scan_into_cnt += 1;
      st.store_cap_li
        .push((out.arena_capacity(), out.entry_capacity()));
    } else {
      st.txn_scan_into_cnt += 1;
      st.txn_cap_li
        .push((out.arena_capacity(), out.entry_capacity()));
    }
    (st.page_cap, st.batch_max_byte, st.force_empty_more)
  };
  if force_empty_more {
    out.clear();
    return Err(ScanStatus::More(ScanStop::BatchFull));
  }
  if range.limit == 0 {
    out.clear();
    return Err(ScanStatus::Exhausted);
  }
  if let Some(max_byte) = batch_max_byte {
    out.set_max_byte(max_byte);
  }
  Ok(cap_scan_range(range, page_cap))
}

impl KvTxn for SpyTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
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
    self.state.borrow_mut().txn_scan_cnt += 1;
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    let effective = match prepare_spy_scan_into(&self.state, false, range, out) {
      Ok(r) => r,
      Err(status) => return Ok(status),
    };
    let status = self.inner.scan_into(&effective, out, deadline).await?;
    Ok(adjust_capped_status(range.limit, out.len(), status))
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

  fn set_txn_source(&mut self, txn_source: u64) {
    self.inner.set_txn_source(txn_source);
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

  async fn commit(
    self,
    fence_li: &[ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    let fail = {
      let mut st = self.state.borrow_mut();
      let prev = st.fail_commit_once;
      st.fail_commit_once = false;
      prev
    };
    if fail {
      let _ = self.inner.rollback().await;
      return Err(KvErr::Conflict);
    }
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for SpyStore {
  type Txn = SpyTxn;

  fn epoch(&self) -> Epoch {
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
    self.state.borrow_mut().store_scan_cnt += 1;
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    let effective = match prepare_spy_scan_into(&self.state, true, range, out) {
      Ok(r) => r,
      Err(status) => return Ok(status),
    };
    let status = self
      .inner
      .scan_into(&effective, read_ts, out, deadline)
      .await?;
    Ok(adjust_capped_status(range.limit, out.len(), status))
  }

  async fn write_batch(
    &self,
    fence_li: &[ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[ShardFence],
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<u64> {
    self
      .inner
      .delete_range(fence_li, start, end, deadline)
      .await
  }

  async fn begin(&self, deadline: Option<DeadlineMs>) -> KvResult<Self::Txn> {
    Ok(SpyTxn {
      inner: self.inner.begin(deadline).await?,
      state: Rc::clone(&self.state),
    })
  }
}

fn run_rt<F: Future<Output = TestResult>>(f: F) -> TestResult {
  MockRuntime::new()?.block_on(Box::pin(f))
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

async fn begin_spy(spy: &SpyStore, cfg: SqlTxnCfg) -> Result<SqlTxn<SpyStore>, Box<dyn StdError>> {
  let cfg = cfg.with_keyspace_id(spy.inner.codec().id());
  let mut txn = SqlTxn::begin(spy.clone(), cfg).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
}

async fn seed_epoch_keys(
  cluster: &MockKvCluster,
  store: &TableStore,
  cfg: &SqlTxnCfg,
  row_cnt: i64,
) -> TestResult {
  let mut next = 1_i64;
  while next <= row_cnt {
    let batch_end = (next + 99).min(row_cnt);
    let mut txn = begin(cluster, cfg.clone()).await?;
    for id in next..=batch_end {
      txn.note_table_write(PHYS_TABLE, &store.row_key(&Handle::Int(id)));
    }
    txn.put(b"seed", &next.to_be_bytes())?;
    txn.commit().await?;
    next = batch_end + 1;
  }
  Ok(())
}

fn rel_table_meta() -> TableMeta {
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DB_ID,
    schema_id: SCHEMA_ID,
    table_id: TBL_ID,
    name: "items".into(),
    kind: TableKind::User,
    version: SchemaVer::new(1),
    handle: HandleLayout::IntPk(SpiColId::new(1)),
    shard_by: vec![SpiColId::new(1)],
    column_li: vec![
      ColumnMeta::new(SpiColId::new(1), "id", SqlType::Int8),
      ColumnMeta::new(SpiColId::new(2), "tag", SqlType::Text),
    ],
    index_li: Vec::new(),
    partition: None,
    rls: false,
    force_rls: false,
  }
}

#[test]
fn rv3_05_ssi_validation_uses_scan_into_and_reuses_batch_across_pages_and_intervals() -> TestResult
{
  run_rt(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let cfg = serializable_cfg();
    seed_epoch_keys(&cluster, &store, &cfg, 180).await?;

    let spy = SpyStore::new(&cluster)?;
    // Cap each scan_into page at 16 rows (and later byte budget) to span multiple pages.
    spy.state.borrow_mut().page_cap = Some(16);

    let (lo_a, hi_a) = (
      store.row_key(&Handle::Int(1)),
      store.row_key(&Handle::Int(81)),
    );
    let (lo_b, hi_b) = (
      store.row_key(&Handle::Int(100)),
      store.row_key(&Handle::Int(181)),
    );

    let mut reader = begin_spy(&spy, cfg.clone()).await?;
    reader.track_range_epoch(PHYS_TABLE, &lo_a, &hi_a).await?;
    reader.track_range_epoch(PHYS_TABLE, &lo_b, &hi_b).await?;
    // Empty interval must be ignored without disturbing subsequent intervals.
    reader.track_range_epoch(PHYS_TABLE, &hi_b, &lo_b).await?;

    spy.reset_counts();
    reader.commit().await?;

    {
      let st = spy.state.borrow();
      assert_eq!(st.store_scan_cnt, 0, "SSI validation must not call scan()");
      assert!(st.store_scan_into_cnt >= 10);
      // The two PageScan instances reuse their KvBatch arenas across pages and intervals.
      assert!(st.store_cap_li.iter().any(|&(a, e)| a > 0 && e > 0));
    }

    // Byte-bounded BatchFull across two pages must still detect a conflict on the later page.
    let mut conflict_reader = begin_spy(&spy, cfg.clone()).await?;
    conflict_reader
      .track_range_epoch(PHYS_TABLE, &lo_a, &hi_a)
      .await?;
    let mut writer = begin(&cluster, cfg).await?;
    writer.note_table_write(PHYS_TABLE, &store.row_key(&Handle::Int(75)));
    writer.put(b"bump", b"1")?;
    writer.commit().await?;

    spy.state.borrow_mut().page_cap = None;
    spy.state.borrow_mut().batch_max_byte = Some(256);
    spy.reset_counts();
    let err = conflict_reader.commit().await.unwrap_err();
    assert_eq!(err.sqlstate(), "40001");
    assert_eq!(spy.state.borrow().store_scan_cnt, 0);
    assert!(spy.state.borrow().store_scan_into_cnt >= 4);
    Ok(())
  })
}

#[test]
fn rv3_05_ssi_validation_and_gc_reject_oversized_or_empty_more_without_spinning() -> TestResult {
  run_rt(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let cfg = serializable_cfg();
    seed_epoch_keys(&cluster, &store, &cfg, 10).await?;

    let spy = SpyStore::new(&cluster)?;
    let (lo, hi) = (
      store.row_key(&Handle::Int(1)),
      store.row_key(&Handle::Int(11)),
    );

    // Case 1: first epoch key exceeds KvBatch max_byte -> RowTooLarge without spinning.
    let mut reader = begin_spy(&spy, cfg.clone()).await?;
    reader.track_range_epoch(PHYS_TABLE, &lo, &hi).await?;
    spy.state.borrow_mut().batch_max_byte = Some(8);
    spy.reset_counts();
    let err = reader.commit().await.unwrap_err();
    assert!(matches!(err, Error::Kv(KvErr::RowTooLarge)));
    assert_eq!(spy.state.borrow().store_scan_into_cnt, 1);

    // Case 2: backend returning More(BatchFull) with empty batch fails immediately instead of looping.
    let mut r2 = begin_spy(&spy, cfg).await?;
    r2.track_range_epoch(PHYS_TABLE, &lo, &hi).await?;
    spy.state.borrow_mut().batch_max_byte = None;
    spy.state.borrow_mut().force_empty_more = true;
    spy.reset_counts();
    let err2 = r2.commit().await.unwrap_err();
    assert!(matches!(err2, Error::Kv(KvErr::RowTooLarge)));
    assert_eq!(spy.state.borrow().store_scan_into_cnt, 1);

    // Case 3: gc_ssi_epoch_page also fails closed without spinning on empty More(BatchFull).
    let probe = begin(&cluster, SqlTxnCfg::new()).await?;
    let safe_ts = probe.start_ts();
    drop(probe);
    let gc = begin_spy(&spy, SqlTxnCfg::new()).await?;
    spy.reset_counts();
    let err3 = gc
      .gc_ssi_epoch_page(PHYS_TABLE, Some(safe_ts), &[])
      .await
      .unwrap_err();
    assert!(matches!(err3, Error::Kv(KvErr::RowTooLarge)));
    assert_eq!(spy.state.borrow().txn_scan_into_cnt, 1);
    Ok(())
  })
}

#[test]
fn rv3_05_ssi_gc_uses_scan_into_and_reuses_batch_across_cas_retries() -> TestResult {
  run_rt(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let cfg = serializable_cfg();
    let row_cnt = 260_i64;
    seed_epoch_keys(&cluster, &store, &cfg, row_cnt).await?;

    let spy = SpyStore::new(&cluster)?;
    let probe = begin(&cluster, SqlTxnCfg::new()).await?;
    let safe_ts = probe.start_ts();
    drop(probe);

    let gc = begin_spy(&spy, SqlTxnCfg::new()).await?;
    spy.state.borrow_mut().fail_commit_once = true;
    spy.reset_counts();

    let (first_del, next) = gc.gc_ssi_epoch_page(PHYS_TABLE, Some(safe_ts), &[]).await?;
    assert_eq!(first_del, 256);
    let cursor = next.ok_or("exact 256-row page must emit continuation cursor")?;

    {
      let st = spy.state.borrow();
      assert_eq!(st.txn_scan_cnt, 0, "SSI GC must not call KvTxn::scan()");
      assert_eq!(st.txn_scan_into_cnt, 2, "one initial + one CAS retry");
      assert_eq!(st.txn_cap_li[0], (0, 0));
      assert!(
        st.txn_cap_li[1].0 > 0 && st.txn_cap_li[1].1 >= 256,
        "CAS retry must reuse warmed KvBatch capacities: {:?}",
        st.txn_cap_li
      );
    }

    let (second_del, next) = gc
      .gc_ssi_epoch_page(PHYS_TABLE, Some(safe_ts), &cursor)
      .await?;
    assert_eq!(second_del, 4);
    assert!(next.is_none());
    Ok(())
  })
}

fn enc_rel(id: i64, name: &str) -> Result<Vec<u8>, Box<dyn StdError>> {
  Ok(encode_spi_row(&[
    (SpiColId::new(1), SpiDatum::Int8(id)),
    (SpiColId::new(2), SpiDatum::Text(name.into())),
  ])?)
}

fn rel_fwd(shard: &ShardKey, limit: usize) -> RowRange {
  RowRange::forward(shard.clone(), Vec::new(), Vec::new(), limit)
}

#[test]
fn rv3_05_scan_into_six_boundary_groups_and_same_snapshot_reuse() -> TestResult {
  run_rt(async {
    let cluster = MockKvCluster::new();
    let spy = SpyStore::new(&cluster)?;
    let engine = KvRelEngine::new(spy.clone());
    engine.register_table(rel_table_meta());
    let shard = ShardKey::from_u64(1);

    let mut w = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TBL_ID)
      .await?;
    let mut expected_fwd = Vec::with_capacity(9);
    for id in 1..=9_i64 {
      let handle = RelHandle::from_i64(id);
      let raw = enc_rel(id, &format!("row-{id}"))?;
      let bytes = RowBytes::new(handle.as_slice(), &raw);
      w.put(TBL_ID, &shard, bytes, PutMode::Insert).await?;
      expected_fwd.push(handle.to_vec());
    }
    w.commit().await?;
    let expected_rev: Vec<Vec<u8>> = expected_fwd.iter().cloned().rev().collect();

    // Force two-page boundaries at 4 rows per scan_into page.
    spy.state.borrow_mut().page_cap = Some(4);
    let rtxn = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TBL_ID)
      .await?;
    let mut out_batch = RowBatch::new();

    // 1. Zero limit issues zero scan_into calls and yields zero rows.
    spy.reset_counts();
    let mut zero_scan = rtxn.scan(TBL_ID, &rel_fwd(&shard, 0)).await?;
    assert_eq!(zero_scan.next_batch(&mut out_batch, 8).await?, 0);
    assert_eq!(spy.state.borrow().txn_scan_into_cnt, 0);

    // 2. Empty range yields zero rows without error.
    let empty_bound = RelHandle::from_i64(99).to_vec();
    let empty_rng = RowRange::forward(shard.clone(), empty_bound.clone(), empty_bound, 8);
    let mut empty_scan = rtxn.scan(TBL_ID, &empty_rng).await?;
    assert_eq!(empty_scan.next_batch(&mut out_batch, 8).await?, 0);

    // 3 & 4. Forward and reverse across multi-page boundaries using KvBatch reuse.
    for (reverse, expected) in [(false, &expected_fwd), (true, &expected_rev)] {
      spy.reset_counts();
      let range = if reverse {
        RowRange::reverse(shard.clone(), Vec::new(), Vec::new(), 9)
      } else {
        rel_fwd(&shard, 9)
      };
      let mut scan = rtxn.scan(TBL_ID, &range).await?;
      let mut got = Vec::new();
      while scan.next_batch(&mut out_batch, 3).await? > 0 {
        got.extend(out_batch.iter().map(|r| r.handle.to_vec()));
      }
      assert_eq!(&got, expected);
      let st = spy.state.borrow();
      assert_eq!(st.txn_scan_cnt, 0);
      assert!(st.txn_scan_into_cnt >= 3);
      assert_eq!(st.txn_cap_li[0], (0, 0));
      let warmed = st.txn_cap_li[1];
      assert!(warmed.0 > 0 && warmed.1 >= 4);
      assert!(st.txn_cap_li[2..].iter().all(|cap| *cap == warmed));
    }

    // 5. Same-snapshot consistency across concurrent commits after page 1.
    let mut snap_scan = rtxn.scan(TBL_ID, &rel_fwd(&shard, 9)).await?;
    assert_eq!(snap_scan.next_batch(&mut out_batch, 4).await?, 4);
    let mut snap_got: Vec<Vec<u8>> = out_batch.iter().map(|r| r.handle.to_vec()).collect();

    let mut mut_txn = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TBL_ID)
      .await?;
    let late_handle = RelHandle::from_i64(10);
    let late_raw = enc_rel(10, "late")?;
    let late_bytes = RowBytes::new(late_handle.as_slice(), &late_raw);
    mut_txn
      .put(TBL_ID, &shard, late_bytes, PutMode::Insert)
      .await?;
    mut_txn
      .delete(TBL_ID, &shard, &RelHandle::from_i64(8))
      .await?;
    mut_txn.commit().await?;

    while snap_scan.next_batch(&mut out_batch, 4).await? > 0 {
      snap_got.extend(out_batch.iter().map(|r| r.handle.to_vec()));
    }
    assert_eq!(snap_got, expected_fwd);
    rtxn.rollback().await?;

    // 6. Oversized first row exceeding KvBatch max_byte fails with RowTooLarge without spinning.
    spy.state.borrow_mut().page_cap = None;
    spy.state.borrow_mut().batch_max_byte = Some(8);
    let tiny_txn = engine
      .begin(TenantId::ROOT, DB_ID, SCHEMA_ID, TBL_ID)
      .await?;
    spy.reset_counts();
    let mut tiny_scan = tiny_txn.scan(TBL_ID, &rel_fwd(&shard, 4)).await?;
    let err = tiny_scan.next_batch(&mut out_batch, 4).await.unwrap_err();
    assert_eq!(err, RelErr::RowTooLarge);
    assert_eq!(spy.state.borrow().txn_scan_into_cnt, 1);
    tiny_txn.rollback().await?;
    Ok(())
  })
}

async fn assert_ssi_commit(spy: &SpyStore, mut reader: SqlTxn<SpyStore>) -> TestResult {
  spy.reset_counts();
  reader.commit().await?;
  let st = spy.state.borrow();
  assert_eq!(st.store_scan_cnt, 0);
  assert!(st.store_scan_into_cnt >= 2);
  Ok(())
}

#[test]
fn rv3_05_sql_txn_ssi_scan_scoped_preserves_reverse_zero_limit_and_same_snapshot() -> TestResult {
  run_rt(async {
    let cluster = MockKvCluster::new();
    let store = TableStore::new(table_meta(), ColId::new(1))?;
    let cfg = serializable_cfg();

    let mut w = begin(&cluster, cfg.clone()).await?;
    for id in 1..=5_i64 {
      store.insert(&mut w, &Handle::Int(id), &row(id, &format!("v{id}")))?;
    }
    w.commit().await?;

    let spy = SpyStore::new(&cluster)?;
    let (lo, hi) = (
      Handle::Int(1).encode_handle(),
      Handle::Int(6).encode_handle(),
    );

    let mut unbounded = begin_spy(&spy, cfg.clone()).await?;
    let all = store
      .scan_raw_dir(&mut unbounded, (Some(&lo), Some(&hi)), 0, false)
      .await?;
    assert_eq!(all.len(), 5);
    assert_ssi_commit(&spy, unbounded).await?;

    let mut reader = begin_spy(&spy, cfg.clone()).await?;
    assert!(
      store
        .scan_raw_dir(&mut reader, (Some(&hi), Some(&lo)), 3, false)
        .await?
        .is_empty()
    );
    assert_eq!(
      store
        .scan_raw_dir(&mut reader, (Some(&lo), Some(&hi)), 3, true)
        .await?
        .len(),
      3
    );

    // Disjoint write below the reverse window [3, 6) commits cleanly alongside reader.
    let mut disjoint = begin(&cluster, cfg.clone()).await?;
    store
      .update(&mut disjoint, &Handle::Int(2), &row(2, "updated"))
      .await?;
    disjoint.commit().await?;
    assert_ssi_commit(&spy, reader).await?;

    // Intersecting write inside the reverse window [3, 6) triggers 40001 via scan_into.
    let mut overlap_reader = begin_spy(&spy, cfg.clone()).await?;
    let rev = store
      .scan_raw_dir(&mut overlap_reader, (Some(&lo), Some(&hi)), 3, true)
      .await?;
    assert_eq!(rev.len(), 3);
    let mut overlap_writer = begin(&cluster, cfg).await?;
    store
      .update(&mut overlap_writer, &Handle::Int(4), &row(4, "conflict"))
      .await?;
    overlap_writer.commit().await?;

    spy.reset_counts();
    let err = overlap_reader
      .commit()
      .await
      .err()
      .ok_or("expected 40001 conflict")?;
    assert_eq!(err.sqlstate(), "40001");
    assert_eq!(spy.state.borrow().store_scan_cnt, 0);
    assert!(spy.state.borrow().store_scan_into_cnt >= 2);
    Ok(())
  })
}

#[test]
fn rv3_05_mem_kv_store_scan_delegates_to_scan_into_and_reuses_batch() -> TestResult {
  run_rt(async {
    let cluster = MockKvCluster::new();
    let store = cluster.scoped_by_name("anydb")?;
    let fence = [store.shard_fence(b"k0")?];
    let items: Vec<WriteItem> = (1..=6_u8)
      .map(|i| WriteItem {
        key: format!("k{i:02}").into_bytes(),
        op: WriteOp::Put(vec![b'a' + i; 24]),
        cond: WriteCond::None,
      })
      .collect();
    let ts1 = store.write_batch(&fence, &items, None).await?;
    let del = WriteItem {
      key: b"k04".to_vec(),
      op: WriteOp::Delete,
      cond: WriteCond::None,
    };
    let _ = store.write_batch(&fence, &[del], None).await?;

    // Forward/reverse scan() delegates to scan_into and returns identical snapshot pairs.
    let fwd_range = KeyRange::forward(b"k01", b"k99", 16);
    let rev_range = KeyRange::reverse(b"k01", b"k99", 16);
    let fwd = store.scan(&fwd_range, Some(ts1), None).await?;
    let rev = store.scan(&rev_range, Some(ts1), None).await?;
    assert_eq!(fwd.len(), 6);
    assert!(fwd.iter().eq(rev.iter().rev()));

    // Pre-sized KvBatch suffers zero capacity growth across repeated ByteFull pages.
    let mut batch = KvBatch::with_capacity(256, 8);
    batch.set_max_byte(64);
    let base_cap = (batch.arena_capacity(), batch.entry_capacity());
    let status = store
      .scan_into(&fwd_range, Some(ts1), &mut batch, None)
      .await?;
    assert_eq!(status, ScanStatus::More(ScanStop::BatchFull));
    assert_eq!(batch.len(), 2);
    assert_eq!((batch.arena_capacity(), batch.entry_capacity()), base_cap);

    // Undersized batch (< first row) reports RowTooLarge immediately.
    batch.set_max_byte(8);
    let err = store
      .scan_into(&fwd_range, Some(ts1), &mut batch, None)
      .await
      .expect_err("oversized first row must fail closed");
    assert!(matches!(err, KvErr::RowTooLarge));
    Ok(())
  })
}
