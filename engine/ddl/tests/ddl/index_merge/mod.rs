//! Concurrent scan, local merge sort and bulk import tests for online
//! `CREATE INDEX`.

mod resume;

use std::{
  cell::{Cell, RefCell},
  rc::Rc,
};

use anydb_base::{ColId, IndexId, OwnedDatum, TimeoutBudget};
use anydb_catalog::{FIRST_USER_OID, IndexMeta, IndexState, TableMeta};
use anydb_ddl::{
  DEFAULT_DDL_SHARD_CNT, DdlExecutor, DdlJob, DdlJobState, DdlKind, Error as DdlError,
  JobCheckpoint, load_table,
};
use anydb_index::{Handle, Maintainer, Row};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use anydb_store::{TableStore, index_range};
use hio::{MockRuntime, yield_now};
use hio_sync::AbortSource;
use hlc_clock::HlcTs;

use super::common::{
  DB_ID, RecordingSafePoint, SCHEMA_ID, TestCluster, TestResult, TestStore, TestTxn, abort_token,
  backend, begin, call, safe_point_req, seed_parent, table_meta,
};

type RowFieldLi = Vec<(ColId, OwnedDatum)>;
type RowSpec = (i64, RowFieldLi);
type KeyBounds = (Vec<u8>, Vec<u8>);

/// Mutable observations collected by one test backend.
struct ObserveState {
  row_prefix: Vec<u8>,
  index_begin: Vec<u8>,
  index_end: Vec<u8>,
  yield_scan: bool,
  abort_after_scan: Option<(usize, Rc<AbortSource>)>,
  conflict_at_commit: Option<usize>,
  inject_scan_timeout_once: bool,
  reject_deadline_scan: bool,
  get_index_cnt: usize,
  commit_index_cnt: usize,
  backfill_scan_cnt: usize,
  scanned_row_cnt: usize,
  active_scan_cnt: usize,
  peak_scan_cnt: usize,
  row_scan_limit_li: Vec<usize>,
}

/// Backend wrapper that counts index probes, observes concurrent scans and can
/// abort the caller after a fixed number of backfill scan requests.
#[derive(Clone)]
struct ObserveBackend {
  inner: TestStore,
  state: Rc<RefCell<ObserveState>>,
}

/// Transaction wrapper counting index probes/writes and injecting conflicts.
struct ObserveTxn {
  inner: TestTxn,
  state: Rc<RefCell<ObserveState>>,
  wrote_index: bool,
}

impl ObserveBackend {
  fn new(
    inner: TestStore,
    row_prefix: Vec<u8>,
    index_range: (Vec<u8>, Vec<u8>),
    yield_scan: bool,
  ) -> Self {
    Self {
      inner,
      state: Rc::new(RefCell::new(ObserveState {
        row_prefix,
        index_begin: index_range.0,
        index_end: index_range.1,
        yield_scan,
        abort_after_scan: None,
        conflict_at_commit: None,
        inject_scan_timeout_once: false,
        reject_deadline_scan: false,
        get_index_cnt: 0,
        commit_index_cnt: 0,
        backfill_scan_cnt: 0,
        scanned_row_cnt: 0,
        active_scan_cnt: 0,
        peak_scan_cnt: 0,
        row_scan_limit_li: Vec::new(),
      })),
    }
  }

  fn abort_after_scan(&self, scan_cnt: usize, source: Rc<AbortSource>) {
    self.state.borrow_mut().abort_after_scan = Some((scan_cnt, source));
  }

  fn clear_abort(&self) {
    self.state.borrow_mut().abort_after_scan = None;
  }

  fn inject_conflict_on_index_commit(&self) {
    self.inject_conflict_at_commit(1);
  }

  fn inject_conflict_at_commit(&self, ordinal: usize) {
    self.state.borrow_mut().conflict_at_commit = Some(ordinal);
  }

  fn inject_scan_timeout_once(&self) {
    self.state.borrow_mut().inject_scan_timeout_once = true;
  }

  fn reject_row_scan_with_deadline(&self) {
    self.state.borrow_mut().reject_deadline_scan = true;
  }

  fn reset_counters(&self) {
    let mut state = self.state.borrow_mut();
    state.get_index_cnt = 0;
    state.commit_index_cnt = 0;
    state.backfill_scan_cnt = 0;
    state.scanned_row_cnt = 0;
    state.active_scan_cnt = 0;
    state.peak_scan_cnt = 0;
    state.row_scan_limit_li.clear();
  }

  fn get_index_cnt(&self) -> usize {
    self.state.borrow().get_index_cnt
  }

  fn commit_index_cnt(&self) -> usize {
    self.state.borrow().commit_index_cnt
  }

  fn backfill_scan_cnt(&self) -> usize {
    self.state.borrow().backfill_scan_cnt
  }

  fn scanned_row_cnt(&self) -> usize {
    self.state.borrow().scanned_row_cnt
  }

  fn peak_scan_cnt(&self) -> usize {
    self.state.borrow().peak_scan_cnt
  }

  fn row_scan_limit_li(&self) -> Vec<usize> {
    self.state.borrow().row_scan_limit_li.clone()
  }
}

fn index_contains(state: &ObserveState, key: &[u8]) -> bool {
  !state.index_begin.is_empty()
    && key >= state.index_begin.as_slice()
    && (state.index_end.is_empty() || key < state.index_end.as_slice())
}

impl KvTxn for ObserveTxn {
  fn start_ts(&self) -> HlcTs {
    self.inner.start_ts()
  }

  async fn get(&self, key: &[u8], deadline: Option<DeadlineMs>) -> KvResult<Option<Vec<u8>>> {
    {
      let mut state = self.state.borrow_mut();
      if index_contains(&state, key) {
        state.get_index_cnt = state.get_index_cnt.saturating_add(1);
      }
    }
    self.inner.get(key, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    {
      let mut state = self.state.borrow_mut();
      if key_li.iter().any(|key| index_contains(&state, key)) {
        state.get_index_cnt = state.get_index_cnt.saturating_add(1);
      }
    }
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
    if index_contains(&self.state.borrow(), &key) {
      self.wrote_index = true;
    }
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    if index_contains(&self.state.borrow(), &key) {
      self.wrote_index = true;
    }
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
    fence_li: &[anydb_spi_kv::ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    if self.wrote_index {
      let inject = {
        let mut state = self.state.borrow_mut();
        state.commit_index_cnt = state.commit_index_cnt.saturating_add(1);
        if state.conflict_at_commit == Some(state.commit_index_cnt) {
          state.conflict_at_commit = None;
          true
        } else {
          false
        }
      };
      if inject {
        let _ = self.inner.rollback().await;
        return Err(KvErr::Conflict);
      }
    }
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for ObserveBackend {
  type Txn = ObserveTxn;

  fn epoch(&self) -> Epoch {
    self.inner.epoch()
  }

  fn shard_fence(&self, key: &[u8]) -> KvResult<anydb_spi_kv::ShardFence> {
    self.inner.shard_fence(key)
  }

  async fn get(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<Vec<u8>>> {
    {
      let mut state = self.state.borrow_mut();
      if index_contains(&state, key) {
        state.get_index_cnt = state.get_index_cnt.saturating_add(1);
      }
    }
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<anydb_spi_kv::VersionedVal>> {
    {
      let mut state = self.state.borrow_mut();
      if index_contains(&state, key) {
        state.get_index_cnt = state.get_index_cnt.saturating_add(1);
      }
    }
    self.inner.get_versioned(key, read_ts, deadline).await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    {
      let mut state = self.state.borrow_mut();
      if key_li.iter().any(|key| index_contains(&state, key)) {
        state.get_index_cnt = state.get_index_cnt.saturating_add(1);
      }
    }
    self.inner.batch_get(key_li, read_ts, deadline).await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    let (watch, yield_scan, abort_source, timeout) = {
      let mut state = self.state.borrow_mut();
      if state.row_prefix.is_empty() || !range.start.starts_with(&state.row_prefix) {
        (false, false, None, false)
      } else if state.reject_deadline_scan && deadline.is_some() {
        (false, false, None, true)
      } else if state.inject_scan_timeout_once {
        state.inject_scan_timeout_once = false;
        (false, false, None, true)
      } else {
        state.backfill_scan_cnt = state.backfill_scan_cnt.saturating_add(1);
        state.active_scan_cnt = state.active_scan_cnt.saturating_add(1);
        state.row_scan_limit_li.push(range.limit);
        if state.active_scan_cnt > state.peak_scan_cnt {
          state.peak_scan_cnt = state.active_scan_cnt;
        }
        let scan_cnt = state.backfill_scan_cnt;
        let abort_source = state
          .abort_after_scan
          .as_ref()
          .filter(|(target, _)| *target == scan_cnt)
          .map(|(_, source)| Rc::clone(source));
        (true, state.yield_scan, abort_source, false)
      }
    };
    if timeout {
      return Err(KvErr::LockTimeout);
    }
    if let Some(source) = abort_source {
      source.abort();
    }
    if watch && yield_scan {
      yield_now().await;
    }
    let result = self.inner.scan(range, read_ts, deadline).await;
    if watch {
      let pair_len = result.as_ref().map_or(0, Vec::len);
      let mut state = self.state.borrow_mut();
      state.active_scan_cnt = state.active_scan_cnt.saturating_sub(1);
      state.scanned_row_cnt = state.scanned_row_cnt.saturating_add(pair_len);
    }
    result
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    let (watch, yield_scan, abort_source, timeout) = {
      let mut state = self.state.borrow_mut();
      if state.row_prefix.is_empty() || !range.start.starts_with(&state.row_prefix) {
        (false, false, None, false)
      } else if state.reject_deadline_scan && deadline.is_some() {
        (false, false, None, true)
      } else if state.inject_scan_timeout_once {
        state.inject_scan_timeout_once = false;
        (false, false, None, true)
      } else {
        state.backfill_scan_cnt = state.backfill_scan_cnt.saturating_add(1);
        state.active_scan_cnt = state.active_scan_cnt.saturating_add(1);
        state.row_scan_limit_li.push(range.limit);
        if state.active_scan_cnt > state.peak_scan_cnt {
          state.peak_scan_cnt = state.active_scan_cnt;
        }
        let scan_cnt = state.backfill_scan_cnt;
        let abort_source = state
          .abort_after_scan
          .as_ref()
          .filter(|(target, _)| *target == scan_cnt)
          .map(|(_, source)| Rc::clone(source));
        (true, state.yield_scan, abort_source, false)
      }
    };
    if timeout {
      return Err(KvErr::LockTimeout);
    }
    if let Some(source) = abort_source {
      source.abort();
    }
    if watch && yield_scan {
      yield_now().await;
    }
    let result = self.inner.scan_into(range, read_ts, out, deadline).await;
    if watch {
      let pair_len = if result.is_ok() { out.len() } else { 0 };
      let mut state = self.state.borrow_mut();
      state.active_scan_cnt = state.active_scan_cnt.saturating_sub(1);
      state.scanned_row_cnt = state.scanned_row_cnt.saturating_add(pair_len);
    }
    result
  }

  async fn write_batch(
    &self,
    fence_li: &[anydb_spi_kv::ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    self.inner.write_batch(fence_li, item_li, deadline).await
  }

  async fn delete_range(
    &self,
    fence_li: &[anydb_spi_kv::ShardFence],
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
    let inner = self.inner.begin(deadline).await?;
    Ok(ObserveTxn {
      inner,
      state: Rc::clone(&self.state),
      wrote_index: false,
    })
  }
}

fn index_bounds(meta: &TableMeta, index: &IndexMeta) -> TestResult<KeyBounds> {
  let index_id = i64::try_from(index.index_id.get()).map_err(|_| "index id overflows")?;
  Ok(index_range(meta.phys_table_id, index_id).to_kv_bounds())
}

fn unique_row(handle: i64) -> RowFieldLi {
  vec![
    (ColId::new(1), OwnedDatum::Int8(handle)),
    (
      ColId::new(2),
      OwnedDatum::Text(format!("val-{handle:03}").into()),
    ),
  ]
}

fn named_row(handle: i64, name: &'static str) -> RowFieldLi {
  vec![
    (ColId::new(1), OwnedDatum::Int8(handle)),
    (ColId::new(2), OwnedDatum::Text(name.into())),
  ]
}

fn text_row(handle: i64, name: String) -> RowFieldLi {
  vec![
    (ColId::new(1), OwnedDatum::Int8(handle)),
    (ColId::new(2), OwnedDatum::Text(name.into())),
  ]
}

async fn insert_row_li(cluster: &TestCluster, meta: &TableMeta, row_li: &[RowSpec]) -> TestResult {
  let store = TableStore::new(meta.clone(), ColId::new(1))?;
  let mut txn = begin(cluster).await?;
  for (handle, row) in row_li {
    store.insert(&mut txn, &Handle::Int(*handle), row)?;
  }
  txn.commit().await?;
  Ok(())
}

async fn submit_index_job<B: KvStore>(
  executor: &DdlExecutor<B>,
  table_id: u64,
  index: &IndexMeta,
  cursor: Vec<u8>,
  applied_n: u64,
) -> TestResult {
  let budget = TimeoutBudget::empty();
  let shard = executor.queue().shard_of(1);
  let lease = executor
    .queue()
    .try_lease(shard, budget)
    .await?
    .ok_or("shard busy")?;
  let mut job = DdlJob::new(1, 1, DB_ID, SCHEMA_ID, table_id, DdlKind::CreateIndex);
  job.set_checkpoint(&JobCheckpoint {
    object_id: index.index_id.get(),
    cursor,
    applied_n,
    index: Some(index.clone()),
  })?;
  job.state = DdlJobState::Running;
  executor.queue().submit(&job, &lease, budget).await?;
  executor.queue().release(&lease, budget).await?;
  drop(lease);
  Ok(())
}

#[test]
fn unique_backfill_sorts_locally_without_get_probe() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = TestCluster::new();
    let safe_point = RecordingSafePoint::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 90, 92_160);
    let row_li: Vec<_> = (1..=40_i64)
      .map(|handle| (handle, unique_row(handle)))
      .collect();
    insert_row_li(&cluster, &meta, &row_li).await?;
    let index_id = IndexId::new(90);
    let mut index = IndexMeta::new(
      index_id,
      "idx_unique",
      FIRST_USER_OID + 90,
      vec![ColId::new(2)],
    );
    index.unique = true;
    let bounds = index_bounds(&meta, &index)?;
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let observe = ObserveBackend::new(backend(&cluster)?, store.row_prefix(), bounds, true);
    let executor = DdlExecutor::new(observe.clone(), DEFAULT_DDL_SHARD_CNT, 1)?
      .with_backfill_concurrency(4)
      .with_backfill_sort_byte(128);
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let abort = abort_token();
    let report = executor
      .create_index(
        &meta,
        index,
        ColId::new(1),
        4,
        safe_point_req(&safe_point, call(&abort)),
      )
      .await?;
    assert_eq!(report.backfilled_n, 40);
    assert_eq!(
      report.meta.index(index_id).map(|index| index.state),
      Some(IndexState::Public)
    );
    assert_eq!(
      observe.get_index_cnt(),
      0,
      "unique backfill must not probe every batch with Get"
    );
    assert!(
      observe.commit_index_cnt() >= 1 && observe.commit_index_cnt() < observe.backfill_scan_cnt(),
      "bulk import must commit fewer transactions than scan pages"
    );
    let read_store = TableStore::new(report.meta.clone(), ColId::new(1))?;
    let index_meta = report
      .meta
      .index(index_id)
      .ok_or("index is missing")?
      .clone();
    let mut reader = begin(&cluster).await?;
    let entry_li = read_store
      .scan_index(&mut reader, &index_meta, (None, None), 100, false)
      .await?;
    assert_eq!(entry_li.len(), 40);
    reader.rollback().await?;
    Ok(())
  })
}

#[test]
fn backfill_scans_respect_configured_concurrency_cap() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = TestCluster::new();
    let safe_point = RecordingSafePoint::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 91, 93_184);
    let row_li: Vec<_> = (1..=12_i64)
      .map(|handle| (handle, unique_row(handle)))
      .collect();
    insert_row_li(&cluster, &meta, &row_li).await?;
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let index_id = IndexId::new(91);
    let index = IndexMeta::new(
      index_id,
      "idx_async",
      FIRST_USER_OID + 91,
      vec![ColId::new(2)],
    );
    let bounds = index_bounds(&meta, &index)?;
    let observe = ObserveBackend::new(backend(&cluster)?, store.row_prefix(), bounds, true);
    let executor = DdlExecutor::new(observe.clone(), DEFAULT_DDL_SHARD_CNT, 1)?
      .with_backfill_concurrency(2)
      .with_backfill_sort_byte(64);
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let abort = abort_token();
    let report = executor
      .create_index(
        &meta,
        index,
        ColId::new(1),
        4,
        safe_point_req(&safe_point, call(&abort)),
      )
      .await?;
    assert_eq!(report.backfilled_n, 12);
    assert!(
      observe.peak_scan_cnt() >= 1 && observe.peak_scan_cnt() <= 2,
      "simultaneous scans must stay within configured concurrency cap"
    );

    let second_id = IndexId::new(92);
    let second = IndexMeta::new(
      second_id,
      "idx_serial",
      FIRST_USER_OID + 92,
      vec![ColId::new(2)],
    );
    let bounds = index_bounds(&meta, &second)?;
    let serial = ObserveBackend::new(backend(&cluster)?, store.row_prefix(), bounds, true);
    let executor = DdlExecutor::new(serial.clone(), DEFAULT_DDL_SHARD_CNT, 1)?
      .with_backfill_concurrency(1)
      .with_backfill_sort_byte(64);
    let report = executor
      .create_index(
        &report.meta,
        second,
        ColId::new(1),
        4,
        safe_point_req(&safe_point, call(&abort)),
      )
      .await?;
    assert_eq!(report.backfilled_n, 12);
    assert_eq!(serial.peak_scan_cnt(), 1);
    Ok(())
  })
}

#[test]
fn unique_backfill_reports_a_local_duplicate_without_probe() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = TestCluster::new();
    let safe_point = RecordingSafePoint::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 92, 94_208);
    let mut row_li = Vec::new();
    for handle in 1..=10_i64 {
      let name = if handle == 1 || handle == 10 {
        String::from("dup")
      } else {
        format!("u{handle}")
      };
      row_li.push((handle, text_row(handle, name)));
    }
    insert_row_li(&cluster, &meta, &row_li).await?;
    let index_id = IndexId::new(93);
    let mut index = IndexMeta::new(
      index_id,
      "idx_dup",
      FIRST_USER_OID + 93,
      vec![ColId::new(2)],
    );
    index.unique = true;
    let bounds = index_bounds(&meta, &index)?;
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let observe = ObserveBackend::new(backend(&cluster)?, store.row_prefix(), bounds, false);
    let executor = DdlExecutor::new(observe.clone(), DEFAULT_DDL_SHARD_CNT, 1)?
      .with_backfill_concurrency(1)
      .with_backfill_sort_byte(64);
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let abort = abort_token();
    let err = executor
      .create_index(
        &meta,
        index,
        ColId::new(1),
        2,
        safe_point_req(&safe_point, call(&abort)),
      )
      .await
      .err()
      .ok_or("duplicate unique build accepted")?;
    assert!(matches!(err, DdlError::UniqueViolation(_)));
    assert_eq!(observe.get_index_cnt(), 0);
    assert_eq!(observe.commit_index_cnt(), 0);
    let loaded = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      92,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?;
    assert!(loaded.index(index_id).is_none());
    assert_eq!(
      executor.gc_pending_li(TimeoutBudget::empty()).await?.len(),
      1
    );
    Ok(())
  })
}

#[test]
fn unique_backfill_reports_duplicates_across_pages() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = TestCluster::new();
    let safe_point = RecordingSafePoint::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 93, 95_232);
    let mut row_li = Vec::new();
    for handle in 1..=6_i64 {
      let name = if handle == 1 || handle == 6 {
        String::from("dup")
      } else {
        format!("u{handle}")
      };
      row_li.push((handle, text_row(handle, name)));
    }
    insert_row_li(&cluster, &meta, &row_li).await?;
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let index_id = IndexId::new(94);
    let mut index = IndexMeta::new(
      index_id,
      "idx_cross_dup",
      FIRST_USER_OID + 94,
      vec![ColId::new(2)],
    );
    index.unique = true;
    let bounds = index_bounds(&meta, &index)?;
    let observe = ObserveBackend::new(backend(&cluster)?, store.row_prefix(), bounds, false);
    let executor = DdlExecutor::new(observe.clone(), DEFAULT_DDL_SHARD_CNT, 1)?
      .with_backfill_concurrency(1)
      .with_backfill_sort_byte(1024);
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let abort = abort_token();
    let err = executor
      .create_index(
        &meta,
        index,
        ColId::new(1),
        2,
        safe_point_req(&safe_point, call(&abort)),
      )
      .await
      .err()
      .ok_or("cross-page duplicate unique build accepted")?;
    assert!(matches!(err, DdlError::UniqueViolation(_)));
    let loaded = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      93,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?;
    assert!(loaded.index(index_id).is_none());
    Ok(())
  })
}

#[test]
fn backfill_tolerates_an_entry_written_by_concurrent_dml() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = TestCluster::new();
    let safe_point = RecordingSafePoint::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let mut meta = table_meta(1, 94, 96_256);
    let index_id = IndexId::new(95);
    let mut index = IndexMeta::new(
      index_id,
      "idx_existing",
      FIRST_USER_OID + 95,
      vec![ColId::new(2)],
    );
    index.unique = true;
    index.state = IndexState::WriteReorg;
    meta.index_li.push(index.clone());
    let seed_meta = table_meta(1, 94, 96_256);
    let row_li = vec![(1_i64, named_row(1, "a")), (2, named_row(2, "b"))];
    insert_row_li(&cluster, &seed_meta, &row_li).await?;
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let spec = store.prepare_backfill(&index)?;
    let row = Row::from_field_li(named_row(1, "a"));
    let write = Maintainer::with_state(&spec, IndexState::WriteReorg)
      .backfill(&row, &Handle::Int(1))?
      .ok_or("missing backfill entry")?;
    let value = write.value.ok_or("missing backfill value")?;
    let mut seed_txn = begin(&cluster).await?;
    seed_txn.put(&write.key, &value)?;
    seed_txn.commit().await?;
    let bounds = index_bounds(&meta, &index)?;
    let observe = ObserveBackend::new(backend(&cluster)?, store.row_prefix(), bounds, false);
    let executor = DdlExecutor::new(observe.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let abort = abort_token();
    let report = executor
      .create_index(
        &meta,
        index.clone(),
        ColId::new(1),
        8,
        safe_point_req(&safe_point, call(&abort)),
      )
      .await?;
    assert_eq!(report.backfilled_n, 2);
    assert_eq!(observe.get_index_cnt(), 1);
    let read_store = TableStore::new(report.meta.clone(), ColId::new(1))?;
    let mut reader = begin(&cluster).await?;
    assert_eq!(
      read_store
        .scan_index(&mut reader, &index, (None, None), 100, false)
        .await?
        .len(),
      2
    );
    reader.rollback().await?;
    Ok(())
  })
}

#[test]
fn multi_round_spill_keeps_peer_tasks_responsive_and_verifies_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = TestCluster::new();
    let safe_point = RecordingSafePoint::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 95, 97_280);
    let row_li: Vec<_> = (1..=48_i64)
      .map(|handle| {
        let rev = 49 - handle;
        (handle, text_row(handle, format!("key-{rev:04}")))
      })
      .collect();
    insert_row_li(&cluster, &meta, &row_li).await?;
    let index_id = IndexId::new(96);
    let mut index = IndexMeta::new(
      index_id,
      "idx_multi_spill",
      FIRST_USER_OID + 96,
      vec![ColId::new(2)],
    );
    index.unique = true;
    let bounds = index_bounds(&meta, &index)?;
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let observe = ObserveBackend::new(backend(&cluster)?, store.row_prefix(), bounds, true);
    let executor = DdlExecutor::new(observe, DEFAULT_DDL_SHARD_CNT, 1)?
      .with_backfill_concurrency(2)
      .with_backfill_sort_byte(32);
    executor.create_table(&meta, TimeoutBudget::empty()).await?;

    let ticks = Rc::new(Cell::new(0_u32));
    let ticks_bg = Rc::clone(&ticks);
    let peer = rt.spawn(async move {
      for _ in 0..8 {
        ticks_bg.set(ticks_bg.get() + 1);
        yield_now().await;
      }
    });

    let abort = abort_token();
    let report = executor
      .create_index(
        &meta,
        index.clone(),
        ColId::new(1),
        4,
        safe_point_req(&safe_point, call(&abort)),
      )
      .await?;
    peer.await.map_err(|err| format!("peer failed: {err}"))?;
    assert_eq!(ticks.get(), 8);
    assert_eq!(report.backfilled_n, 48);
    assert_eq!(
      report.meta.index(index_id).map(|idx| idx.state),
      Some(IndexState::Public)
    );

    let read_store = TableStore::new(report.meta.clone(), ColId::new(1))?;
    let index_meta = report
      .meta
      .index(index_id)
      .ok_or("index is missing")?
      .clone();
    let mut reader = begin(&cluster).await?;
    let entry_li = read_store
      .scan_index(&mut reader, &index_meta, (None, None), 100, false)
      .await?;
    assert_eq!(entry_li.len(), 48);
    assert!(entry_li.windows(2).all(|w| w[0].0 < w[1].0));
    reader.rollback().await?;
    Ok(())
  })
}
