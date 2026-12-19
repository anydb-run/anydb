//! Concurrent scan, local merge sort and bulk import tests for online
//! `CREATE INDEX`.

use std::{
  cell::RefCell,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{AdaptiveWindow, ColId, IndexId, OwnedDatum, TimeoutBudget, TimeoutKind};
use anydb_catalog::{FIRST_USER_OID, IndexMeta, IndexState, TableMeta};
use anydb_ddl::{
  DEFAULT_DDL_SHARD_CNT, DdlExecutor, DdlJob, DdlJobState, DdlKind, Error as DdlError,
  JobCheckpoint, load_table,
};
use anydb_index::{Handle, Maintainer, Row};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvError, KvIdentity, KvResult,
  Route, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{TableStore, index_scope_range};
use hio::{MockRuntime, yield_now};
use hio_sync::AbortSource;

use super::common::{
  DB_ID, RecordingPd, SCHEMA_ID, TestResult, abort_token, backend, begin, call, pd_req,
  seed_parent, table_meta,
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
  conflict_at_prewrite: Option<usize>,
  inject_scan_timeout_once: bool,
  reject_deadline_scan: bool,
  get_index_cnt: usize,
  prewrite_index_cnt: usize,
  backfill_scan_cnt: usize,
  scanned_row_cnt: usize,
  active_scan_cnt: usize,
  peak_scan_cnt: usize,
  row_scan_limit_li: Vec<u32>,
}

/// Backend wrapper that counts index probes, observes concurrent scans and can
/// abort the caller after a fixed number of backfill scan requests.
#[derive(Clone)]
struct ObserveBackend {
  inner: MockTiKvClient,
  state: Rc<RefCell<ObserveState>>,
}

impl ObserveBackend {
  fn new(
    inner: MockTiKvClient,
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
        conflict_at_prewrite: None,
        inject_scan_timeout_once: false,
        reject_deadline_scan: false,
        get_index_cnt: 0,
        prewrite_index_cnt: 0,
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

  fn inject_conflict_on_index_prewrite(&self) {
    self.inject_conflict_at_prewrite(1);
  }

  fn inject_conflict_at_prewrite(&self, ordinal: usize) {
    self.state.borrow_mut().conflict_at_prewrite = Some(ordinal);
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
    state.prewrite_index_cnt = 0;
    state.backfill_scan_cnt = 0;
    state.scanned_row_cnt = 0;
    state.active_scan_cnt = 0;
    state.peak_scan_cnt = 0;
    state.row_scan_limit_li.clear();
  }

  fn get_index_cnt(&self) -> usize {
    self.state.borrow().get_index_cnt
  }

  fn prewrite_index_cnt(&self) -> usize {
    self.state.borrow().prewrite_index_cnt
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

  fn row_scan_limit_li(&self) -> Vec<u32> {
    self.state.borrow().row_scan_limit_li.clone()
  }

  fn index_contains(&self, key: &[u8]) -> bool {
    let state = self.state.borrow();
    !state.index_begin.is_empty()
      && key >= state.index_begin.as_slice()
      && (state.index_end.is_empty() || key < state.index_end.as_slice())
  }
}

impl KvIdentity for ObserveBackend {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for ObserveBackend {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    let hit = req
      .mutation_li
      .iter()
      .any(|entry| self.index_contains(&entry.key));
    if hit {
      let inject = {
        let mut state = self.state.borrow_mut();
        state.prewrite_index_cnt = state.prewrite_index_cnt.saturating_add(1);
        if state.conflict_at_prewrite == Some(state.prewrite_index_cnt) {
          state.conflict_at_prewrite = None;
          true
        } else {
          false
        }
      };
      if inject {
        self.inner.cluster().inject_prewrite_conflict();
      }
    }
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

impl KvClient for ObserveBackend {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    if req.key_li.iter().any(|key| self.index_contains(key)) {
      let mut state = self.state.borrow_mut();
      state.get_index_cnt = state.get_index_cnt.saturating_add(1);
    }
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    let (watch, yield_scan, abort_source, timeout) = {
      let mut state = self.state.borrow_mut();
      if state.row_prefix.is_empty() || !req.begin.starts_with(&state.row_prefix) {
        (false, false, None, false)
      } else if state.reject_deadline_scan && req.budget.effective_deadline().is_some() {
        (false, false, None, true)
      } else if state.inject_scan_timeout_once {
        state.inject_scan_timeout_once = false;
        (false, false, None, true)
      } else {
        state.backfill_scan_cnt = state.backfill_scan_cnt.saturating_add(1);
        state.active_scan_cnt = state.active_scan_cnt.saturating_add(1);
        state.row_scan_limit_li.push(req.limit);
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
      return Err(KvError::Timeout(TimeoutKind::Statement));
    }
    if let Some(source) = abort_source {
      source.abort();
    }
    if watch && yield_scan {
      yield_now().await;
    }
    let result = self.inner.scan(req).await;
    if watch {
      let pair_len = result.as_ref().map_or(0, Vec::len);
      let mut state = self.state.borrow_mut();
      state.active_scan_cnt = state.active_scan_cnt.saturating_sub(1);
      state.scanned_row_cnt = state.scanned_row_cnt.saturating_add(pair_len);
    }
    result
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan_reverse(req).await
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

fn index_bounds(meta: &TableMeta, index: &IndexMeta) -> TestResult<KeyBounds> {
  let index_id = i64::try_from(index.index_id.get()).map_err(|_| "index id overflows")?;
  Ok(index_scope_range(meta.phys_table_id, index_id, meta.scope_id).to_kv_bounds())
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

async fn insert_row_li(cluster: &MockCluster, meta: &TableMeta, row_li: &[RowSpec]) -> TestResult {
  let store = TableStore::new(meta.clone(), ColId::new(1))?;
  let mut txn = begin(cluster).await?;
  for (handle, row) in row_li {
    store.insert(&mut txn, &Handle::Int(*handle), row)?;
  }
  txn.commit().await?;
  Ok(())
}

async fn submit_index_job<B: KvClient>(
  executor: &DdlExecutor<B>,
  table_id: u64,
  index: &IndexMeta,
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
    cursor: Vec::new(),
    applied_n: 0,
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
    let cluster = MockCluster::new();
    let pd = RecordingPd::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 90, 92_160, None);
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
    let codec = cluster.codec("anydb")?;
    let split_key = codec.pack_key(&store.row_key(&Handle::Int(10)));
    assert!(cluster.split_region(&split_key).is_some());
    let observe = ObserveBackend::new(backend(&cluster)?, store.row_prefix(), bounds, true);
    let executor = DdlExecutor::new(observe.clone(), DEFAULT_DDL_SHARD_CNT, 1)?
      .with_backfill_concurrency(4)
      .with_backfill_sort_byte(128);
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let abort = abort_token();
    let report = executor
      .create_index(&meta, index, ColId::new(1), 4, pd_req(&pd, call(&abort)))
      .await?;
    assert_eq!(report.backfilled_n, 40);
    assert_eq!(
      report.meta.index(index_id).map(|index| index.state),
      Some(IndexState::Public)
    );
    assert_eq!(
      observe.get_index_cnt(),
      0,
      "unique backfill must not probe every batch with GetReq"
    );
    assert!(
      observe.prewrite_index_cnt() >= 1
        && observe.prewrite_index_cnt() < observe.backfill_scan_cnt(),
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
fn backfill_scans_regions_concurrently_with_configured_cap() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let pd = RecordingPd::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 91, 93_184, None);
    let row_li: Vec<_> = (1..=12_i64)
      .map(|handle| (handle, unique_row(handle)))
      .collect();
    insert_row_li(&cluster, &meta, &row_li).await?;
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let codec = cluster.codec("anydb")?;
    for handle in [3_i64, 6, 9] {
      let split_key = codec.pack_key(&store.row_key(&Handle::Int(handle)));
      assert!(cluster.split_region(&split_key).is_some());
    }
    assert_eq!(cluster.region_li().len(), 4);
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
      .create_index(&meta, index, ColId::new(1), 4, pd_req(&pd, call(&abort)))
      .await?;
    assert_eq!(report.backfilled_n, 12);
    assert_eq!(
      observe.peak_scan_cnt(),
      2,
      "the configured concurrency cap must bound simultaneous scans"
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
        pd_req(&pd, call(&abort)),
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
    let cluster = MockCluster::new();
    let pd = RecordingPd::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 92, 94_208, None);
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
      .create_index(&meta, index, ColId::new(1), 2, pd_req(&pd, call(&abort)))
      .await
      .err()
      .ok_or("duplicate unique build accepted")?;
    assert!(matches!(err, DdlError::UniqueViolation(_)));
    assert_eq!(observe.get_index_cnt(), 0);
    assert_eq!(observe.prewrite_index_cnt(), 0);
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
fn unique_backfill_reports_duplicates_across_scan_groups() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let pd = RecordingPd::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 93, 95_232, None);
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
    let codec = cluster.codec("anydb")?;
    let split_key = codec.pack_key(&store.row_key(&Handle::Int(4)));
    assert!(cluster.split_region(&split_key).is_some());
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
      .create_index(&meta, index, ColId::new(1), 2, pd_req(&pd, call(&abort)))
      .await
      .err()
      .ok_or("cross-group duplicate unique build accepted")?;
    assert!(matches!(err, DdlError::UniqueViolation(_)));
    assert_eq!(
      observe.get_index_cnt(),
      1,
      "the assertion fallback checks the existing conflicting value once"
    );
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
    let cluster = MockCluster::new();
    let pd = RecordingPd::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let mut meta = table_meta(1, 94, 96_256, None);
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
    let seed_meta = table_meta(1, 94, 96_256, None);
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
        pd_req(&pd, call(&abort)),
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
fn backfill_rejects_a_conflicting_existing_unique_entry() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let pd = RecordingPd::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let mut meta = table_meta(1, 95, 97_280, None);
    let index_id = IndexId::new(96);
    let mut index = IndexMeta::new(
      index_id,
      "idx_conflict",
      FIRST_USER_OID + 96,
      vec![ColId::new(2)],
    );
    index.unique = true;
    index.state = IndexState::WriteReorg;
    meta.index_li.push(index.clone());
    let seed_meta = table_meta(1, 95, 97_280, None);
    let row_li = vec![(1_i64, named_row(1, "a")), (2, named_row(2, "b"))];
    insert_row_li(&cluster, &seed_meta, &row_li).await?;
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let spec = store.prepare_backfill(&index)?;
    let other_row = Row::from_field_li(named_row(99, "a"));
    let write = Maintainer::with_state(&spec, IndexState::WriteReorg)
      .backfill(&other_row, &Handle::Int(99))?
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
    let err = executor
      .create_index(&meta, index, ColId::new(1), 8, pd_req(&pd, call(&abort)))
      .await
      .err()
      .ok_or("conflicting existing unique entry accepted")?;
    assert!(matches!(err, DdlError::UniqueViolation(_)));
    assert_eq!(observe.get_index_cnt(), 1);
    let loaded = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      95,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?;
    assert!(loaded.index(index_id).is_none());
    Ok(())
  })
}

#[test]
fn backfill_resumes_from_its_durable_group_checkpoint() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let pd = RecordingPd::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let mut meta = table_meta(1, 96, 98_304, None);
    let index_id = IndexId::new(97);
    let mut index = IndexMeta::new(
      index_id,
      "idx_resume",
      FIRST_USER_OID + 97,
      vec![ColId::new(2)],
    );
    index.unique = true;
    index.state = IndexState::WriteReorg;
    meta.index_li.push(index.clone());
    let seed_meta = table_meta(1, 96, 98_304, None);
    let row_li: Vec<_> = (1..=6_i64)
      .map(|handle| (handle, unique_row(handle)))
      .collect();
    insert_row_li(&cluster, &seed_meta, &row_li).await?;
    let store = TableStore::new(seed_meta, ColId::new(1))?;
    let codec = cluster.codec("anydb")?;
    for handle in [3_i64, 5] {
      let split_key = codec.pack_key(&store.row_key(&Handle::Int(handle)));
      assert!(cluster.split_region(&split_key).is_some());
    }
    assert_eq!(cluster.region_li().len(), 3);
    let bounds = index_bounds(&meta, &index)?;
    let observe = ObserveBackend::new(backend(&cluster)?, store.row_prefix(), bounds, false);
    let executor = DdlExecutor::new(observe.clone(), DEFAULT_DDL_SHARD_CNT, 1)?
      .with_backfill_concurrency(1)
      .with_backfill_sort_byte(1024);
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    submit_index_job(&executor, 96, &index).await?;

    let source = Rc::new(AbortSource::new());
    let token = source.token();
    observe.abort_after_scan(3, Rc::clone(&source));
    let started = executor
      .recover_index_jobs(&pd, TimeoutBudget::empty(), &token, 1)
      .await?;
    assert_eq!(started, 0, "the cancelled recovery must not be counted");
    let shard = executor.queue().shard_of(1);
    let page = executor
      .queue()
      .active_page(shard, None, 64 * 1024, TimeoutBudget::empty())
      .await?;
    let active = page.job_li.first().ok_or("active job disappeared")?;
    let checkpoint = active.checkpoint()?;
    assert_eq!(checkpoint.applied_n, 4);
    assert!(!checkpoint.cursor.is_empty());
    let loaded = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      96,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?;
    assert_eq!(
      loaded.index(index_id).map(|index| index.state),
      Some(IndexState::WriteReorg)
    );

    observe.clear_abort();
    observe.reset_counters();
    let resume_abort = abort_token();
    let started = executor
      .recover_index_jobs(&pd, TimeoutBudget::empty(), &resume_abort, 1)
      .await?;
    assert_eq!(started, 1);
    assert_eq!(observe.scanned_row_cnt(), 2);
    assert_eq!(observe.get_index_cnt(), 0);
    let loaded = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      96,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?;
    assert_eq!(
      loaded.index(index_id).map(|index| index.state),
      Some(IndexState::Public)
    );
    let read_store = TableStore::new(loaded, ColId::new(1))?;
    let mut reader = begin(&cluster).await?;
    assert_eq!(
      read_store
        .scan_index(&mut reader, &index, (None, None), 100, false)
        .await?
        .len(),
      6
    );
    reader.rollback().await?;
    Ok(())
  })
}

#[test]
fn cancelled_create_index_rolls_back_and_queues_gc() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let pd = RecordingPd::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 97, 99_328, None);
    let row_li: Vec<_> = (1..=6_i64)
      .map(|handle| (handle, unique_row(handle)))
      .collect();
    insert_row_li(&cluster, &meta, &row_li).await?;
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let codec = cluster.codec("anydb")?;
    let split_key = codec.pack_key(&store.row_key(&Handle::Int(4)));
    assert!(cluster.split_region(&split_key).is_some());
    let index_id = IndexId::new(98);
    let mut index = IndexMeta::new(
      index_id,
      "idx_cancel",
      FIRST_USER_OID + 98,
      vec![ColId::new(2)],
    );
    index.unique = true;
    let bounds = index_bounds(&meta, &index)?;
    let observe = ObserveBackend::new(backend(&cluster)?, store.row_prefix(), bounds, false);
    let executor = DdlExecutor::new(observe.clone(), DEFAULT_DDL_SHARD_CNT, 1)?
      .with_backfill_concurrency(1)
      .with_backfill_sort_byte(1024);
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let source = Rc::new(AbortSource::new());
    let token = source.token();
    observe.abort_after_scan(3, Rc::clone(&source));
    let err = executor
      .create_index(&meta, index, ColId::new(1), 2, pd_req(&pd, call(&token)))
      .await
      .err()
      .ok_or("cancelled index build completed")?;
    assert!(matches!(err, DdlError::Timeout(TimeoutKind::Statement)));
    let loaded = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      97,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?;
    assert!(loaded.index(index_id).is_none());
    assert_eq!(
      executor.gc_pending_li(TimeoutBudget::empty()).await?.len(),
      1
    );
    let shard = executor.queue().shard_of(1);
    let history = executor
      .queue()
      .history(shard, TimeoutBudget::empty())
      .await?;
    assert!(
      history
        .iter()
        .any(|job| job.kind == DdlKind::CreateIndex && job.state == DdlJobState::Failed)
    );
    Ok(())
  })
}

#[test]
fn backfill_retries_a_write_conflict_on_the_same_scan_batch() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let pd = RecordingPd::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let mut meta = table_meta(1, 100, 101_376, None);
    let index_id = IndexId::new(100);
    let mut index = IndexMeta::new(
      index_id,
      "idx_retry",
      FIRST_USER_OID + 101,
      vec![ColId::new(2)],
    );
    index.unique = true;
    index.state = IndexState::WriteReorg;
    meta.index_li.push(index.clone());
    let seed_meta = table_meta(1, 100, 101_376, None);
    let row_li: Vec<_> = (1..=6_i64)
      .map(|handle| (handle, unique_row(handle)))
      .collect();
    insert_row_li(&cluster, &seed_meta, &row_li).await?;
    let store = TableStore::new(seed_meta, ColId::new(1))?;
    let bounds = index_bounds(&meta, &index)?;
    let observe = ObserveBackend::new(backend(&cluster)?, store.row_prefix(), bounds, false);
    let executor = DdlExecutor::new(observe.clone(), DEFAULT_DDL_SHARD_CNT, 1)?
      .with_backfill_concurrency(1)
      .with_backfill_sort_byte(1024);
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    observe.inject_conflict_on_index_prewrite();
    let abort = abort_token();
    let report = executor
      .create_index(&meta, index, ColId::new(1), 4, pd_req(&pd, call(&abort)))
      .await?;
    assert_eq!(report.backfilled_n, 6);
    assert_eq!(observe.get_index_cnt(), 0);
    assert!(observe.prewrite_index_cnt() >= 2);
    let limit_li = observe.row_scan_limit_li();
    assert!(limit_li.contains(&4));
    assert!(
      limit_li.iter().all(|limit| *limit == 4),
      "a conflicting chunk must not shrink the scan page width: {limit_li:?}"
    );
    let read_store = TableStore::new(report.meta, ColId::new(1))?;
    let index_meta = read_store
      .meta()
      .index(index_id)
      .ok_or("index is missing")?
      .clone();
    let mut reader = begin(&cluster).await?;
    assert_eq!(
      read_store
        .scan_index(&mut reader, &index_meta, (None, None), 100, false)
        .await?
        .len(),
      6
    );
    reader.rollback().await?;
    Ok(())
  })
}

#[test]
fn partition_scoped_tables_backfill_without_cross_talk() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let pd = RecordingPd::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let phys_table_id = 100_352;
    let left_meta = table_meta(1, 98, phys_table_id, Some(11));
    let mut right_meta = table_meta(1, 99, phys_table_id, Some(12));
    right_meta.name = "t_right".into();
    let left_row_li = vec![
      (1_i64, named_row(1, "a")),
      (2, named_row(2, "b")),
      (3, named_row(3, "c")),
    ];
    let right_row_li = vec![
      (1_i64, named_row(1, "a")),
      (2, named_row(2, "b")),
      (3, named_row(3, "c")),
      (4, named_row(4, "d")),
      (5, named_row(5, "e")),
    ];
    insert_row_li(&cluster, &left_meta, &left_row_li).await?;
    insert_row_li(&cluster, &right_meta, &right_row_li).await?;
    let right_store = TableStore::new(right_meta.clone(), ColId::new(1))?;
    let codec = cluster.codec("anydb")?;
    let split_key = codec.pack_key(&right_store.row_key(&Handle::Int(3)));
    assert!(cluster.split_region(&split_key).is_some());
    let index_id = IndexId::new(99);
    let mut left_index = IndexMeta::new(
      index_id,
      "idx_part",
      FIRST_USER_OID + 99,
      vec![ColId::new(2)],
    );
    left_index.unique = true;
    let mut right_index = IndexMeta::new(
      index_id,
      "idx_part",
      FIRST_USER_OID + 100,
      vec![ColId::new(2)],
    );
    right_index.unique = true;
    let executor =
      DdlExecutor::new(backend(&cluster)?, DEFAULT_DDL_SHARD_CNT, 1)?.with_backfill_concurrency(2);
    executor
      .create_table(&left_meta, TimeoutBudget::empty())
      .await?;
    executor
      .create_table(&right_meta, TimeoutBudget::empty())
      .await?;
    let abort = abort_token();
    let left_report = executor
      .create_index(
        &left_meta,
        left_index,
        ColId::new(1),
        2,
        pd_req(&pd, call(&abort)),
      )
      .await?;
    let right_report = executor
      .create_index(
        &right_meta,
        right_index,
        ColId::new(1),
        2,
        pd_req(&pd, call(&abort)),
      )
      .await?;
    assert_eq!(left_report.backfilled_n, 3);
    assert_eq!(right_report.backfilled_n, 5);
    let left_meta_read = left_report
      .meta
      .index(index_id)
      .ok_or("left index is missing")?
      .clone();
    let right_meta_read = right_report
      .meta
      .index(index_id)
      .ok_or("right index is missing")?
      .clone();
    let left_store = TableStore::new(left_report.meta, ColId::new(1))?;
    let right_store_read = TableStore::new(right_report.meta, ColId::new(1))?;
    let mut reader = begin(&cluster).await?;
    assert_eq!(
      left_store
        .scan_index(&mut reader, &left_meta_read, (None, None), 100, false)
        .await?
        .len(),
      3
    );
    assert_eq!(
      right_store_read
        .scan_index(&mut reader, &right_meta_read, (None, None), 100, false)
        .await?
        .len(),
      5
    );
    reader.rollback().await?;
    Ok(())
  })
}

#[test]
fn recovery_preserves_index_after_a_transient_scan_timeout() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let pd = RecordingPd::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let mut meta = table_meta(1, 110, 103_424, None);
    let index_id = IndexId::new(110);
    let mut index = IndexMeta::new(
      index_id,
      "idx_recover_timeout",
      FIRST_USER_OID + 110,
      vec![ColId::new(2)],
    );
    index.unique = true;
    index.state = IndexState::WriteReorg;
    meta.index_li.push(index.clone());
    let seed_meta = table_meta(1, 110, 103_424, None);
    let row_li: Vec<_> = (1..=6_i64)
      .map(|handle| (handle, unique_row(handle)))
      .collect();
    insert_row_li(&cluster, &seed_meta, &row_li).await?;
    let store = TableStore::new(seed_meta, ColId::new(1))?;
    let bounds = index_bounds(&meta, &index)?;
    let observe = ObserveBackend::new(backend(&cluster)?, store.row_prefix(), bounds, false);
    let executor = DdlExecutor::new(observe.clone(), DEFAULT_DDL_SHARD_CNT, 1)?
      .with_backfill_concurrency(1)
      .with_backfill_sort_byte(1024);
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    submit_index_job(&executor, 110, &index).await?;
    observe.inject_scan_timeout_once();
    let token = abort_token();
    let started = executor
      .recover_index_jobs(&pd, TimeoutBudget::empty(), &token, 1)
      .await?;
    assert_eq!(
      started, 0,
      "the timed-out recovery must not count as started"
    );
    let loaded = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      110,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?;
    assert_eq!(
      loaded.index(index_id).map(|index| index.state),
      Some(IndexState::WriteReorg),
      "a transient recovery timeout must keep the index resumable"
    );
    assert!(
      executor
        .gc_pending_li(TimeoutBudget::empty())
        .await?
        .is_empty(),
      "a transient recovery timeout must not queue the index for GC"
    );
    let shard = executor.queue().shard_of(1);
    let pending = executor
      .queue()
      .pending(shard, TimeoutBudget::empty())
      .await?;
    assert!(
      pending.iter().any(|job| job.kind == DdlKind::CreateIndex
        && job
          .checkpoint()
          .is_ok_and(|c| c.object_id == index_id.get())),
      "a transient recovery timeout must leave the active job row"
    );
    assert!(pd.armed(), "recovery must arm a PD GC barrier");
    assert!(
      pd.released(),
      "a failed recovery attempt must release its PD barrier"
    );

    let resume_token = abort_token();
    let started = executor
      .recover_index_jobs(&pd, TimeoutBudget::empty(), &resume_token, 1)
      .await?;
    assert_eq!(started, 1);
    let loaded = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      110,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?;
    assert_eq!(
      loaded.index(index_id).map(|index| index.state),
      Some(IndexState::Public)
    );
    Ok(())
  })
}

#[test]
fn recovery_execution_ignores_the_scan_budget_deadline() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let pd = RecordingPd::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let mut meta = table_meta(1, 111, 104_448, None);
    let index_id = IndexId::new(111);
    let mut index = IndexMeta::new(
      index_id,
      "idx_recover_budget",
      FIRST_USER_OID + 111,
      vec![ColId::new(2)],
    );
    index.unique = true;
    index.state = IndexState::WriteReorg;
    meta.index_li.push(index.clone());
    let seed_meta = table_meta(1, 111, 104_448, None);
    let row_li: Vec<_> = (1..=4_i64)
      .map(|handle| (handle, unique_row(handle)))
      .collect();
    insert_row_li(&cluster, &seed_meta, &row_li).await?;
    let store = TableStore::new(seed_meta, ColId::new(1))?;
    let bounds = index_bounds(&meta, &index)?;
    let observe = ObserveBackend::new(backend(&cluster)?, store.row_prefix(), bounds, false);
    observe.reject_row_scan_with_deadline();
    let executor = DdlExecutor::new(observe.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    submit_index_job(&executor, 111, &index).await?;
    let token = abort_token();
    let scan_budget = TimeoutBudget::new(Some(Instant::now() + Duration::from_secs(5)), None, None);
    let started = executor
      .recover_index_jobs(&pd, scan_budget, &token, 1)
      .await?;
    assert_eq!(started, 1);
    let loaded = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      111,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?;
    assert_eq!(
      loaded.index(index_id).map(|index| index.state),
      Some(IndexState::Public),
      "the scan budget must not cap the recovered job execution"
    );
    assert!(pd.armed(), "recovery must arm a PD GC barrier");
    assert!(pd.released(), "recovery must release its PD GC barrier");
    Ok(())
  })
}

#[test]
fn backfill_retries_only_the_conflicting_chunk_without_shrinking_pages() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let pd = RecordingPd::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 112, 105_472, None);
    let row_li: Vec<_> = (1..=4_100_i64)
      .map(|handle| (handle, unique_row(handle)))
      .collect();
    insert_row_li(&cluster, &meta, &row_li).await?;
    let index_id = IndexId::new(112);
    let index = IndexMeta::new(
      index_id,
      "idx_chunk_retry",
      FIRST_USER_OID + 112,
      vec![ColId::new(2)],
    );
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let bounds = index_bounds(&meta, &index)?;
    let observe = ObserveBackend::new(backend(&cluster)?, store.row_prefix(), bounds, false);
    let executor =
      DdlExecutor::new(observe.clone(), DEFAULT_DDL_SHARD_CNT, 1)?.with_backfill_concurrency(1);
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    observe.inject_conflict_at_prewrite(2);
    let abort = abort_token();
    let report = executor
      .create_index(
        &meta,
        index,
        ColId::new(1),
        1_024,
        pd_req(&pd, call(&abort)),
      )
      .await?;
    assert_eq!(report.backfilled_n, 4_100);
    assert_eq!(
      report.meta.index(index_id).map(|index| index.state),
      Some(IndexState::Public)
    );
    let limit_li = observe.row_scan_limit_li();
    assert!(limit_li.len() >= 5, "expected one scan per region page");
    assert!(
      limit_li.iter().all(|limit| *limit == 1_024),
      "a write conflict must not shrink the scan page width: {limit_li:?}"
    );
    assert!(
      observe.prewrite_index_cnt() >= 3,
      "the conflicting second chunk must commit once more after reconciling"
    );
    Ok(())
  })
}
