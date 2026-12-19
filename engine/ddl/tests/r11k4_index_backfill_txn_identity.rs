//! r11k4: every online index backfill chunk must use its own transaction start
//! timestamp, revalidate its main rows at that snapshot, and never replay a
//! rolled-back transaction identity.

use std::{cell::RefCell, error::Error as StdError, rc::Rc, time::Instant};

use anydb_base::{
  AdaptiveWindow, ColId, DatabaseId, IndexId, OrgId, OwnedDatum, RoleId, SchemaId, TierPolicy,
  TimeoutBudget,
};
use anydb_catalog::{
  Catalog, ColumnMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, IndexMeta, IndexState, ReplicaIdentity,
  TableMeta, db_key, schema_key,
};
use anydb_ddl::{
  DEFAULT_DDL_SHARD_CNT, DdlCall, DdlExecutor, DdlJob, DdlJobState, DdlKind, JobCheckpoint,
  SafePointReq, load_table,
};
use anydb_index::{Handle, Row};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GcBarrier, GcPd, GcState, GetReq, KeyspaceCodec, KvClient,
  KvError, KvIdentity, KvResult, Route, ScanReq, TxnSafePointAdvance,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore, index_scope_range};
use hio::MockRuntime;
use hio_sync::AbortSource;

type KeyPair = (Vec<u8>, Vec<u8>);
type KeyBounds = KeyPair;
type RowFieldLi = Vec<(ColId, OwnedDatum)>;
type RowSpec = (i64, RowFieldLi);
type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

const DB_ID: u64 = 2;
const SCHEMA_ID: u64 = 3;

fn abort_token() -> hio_sync::AbortToken {
  AbortSource::new().token()
}

fn call(abort: &hio_sync::AbortToken) -> DdlCall<'_> {
  DdlCall {
    budget: TimeoutBudget::empty(),
    abort,
  }
}

fn pd_req<'a, 'c, R>(pd: &'a RecordingPd<'c>, req: R) -> SafePointReq<'a, R, RecordingPd<'c>> {
  SafePointReq { pd, req }
}

fn backend(cluster: &MockCluster) -> TestResult<MockTiKvClient> {
  Ok(MockTiKvClient::new(
    cluster.clone(),
    cluster.codec("anydb")?,
  ))
}

async fn begin(cluster: &MockCluster) -> TestResult<SqlTxn<MockTiKvClient>> {
  let mut txn = SqlTxn::begin(backend(cluster)?, SqlTxnCfg::new()).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
}

async fn seed_parent(cluster: &MockCluster, org: u64) -> TestResult {
  let catalog = Catalog::new(backend(cluster)?)?;
  let budget = TimeoutBudget::empty();
  catalog.put_raw(&db_key(org, DB_ID), b"db", budget).await?;
  catalog
    .put_raw(&schema_key(org, DB_ID, SCHEMA_ID), b"schema", budget)
    .await?;
  Ok(())
}

fn table_meta(org: u64, table_id: u64, phys_table_id: i64) -> TableMeta {
  TableMeta {
    org_id: OrgId::new(org),
    db_id: DatabaseId::new(DB_ID),
    schema_id: SchemaId::new(SCHEMA_ID),
    table_id: anydb_base::TableId::new(table_id),
    name: "t".into(),
    pg_oid: FIRST_USER_OID + u32::try_from(table_id).unwrap_or(u32::MAX),
    phys_table_id,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li: vec![
      ColumnMeta::new(ColId::new(1), "id", anydb_base::SqlType::Int8),
      ColumnMeta::new(ColId::new(2), "name", anydb_base::SqlType::Text),
    ],
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

fn row_n(handle: i64, name: &'static str) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(handle)),
    (ColId::new(2), OwnedDatum::Text(name.into())),
  ]
}

struct RecordingPd<'a> {
  inner: &'a MockCluster,
}

impl<'a> RecordingPd<'a> {
  fn new(inner: &'a MockCluster) -> Self {
    Self { inner }
  }
}

impl GcPd for RecordingPd<'_> {
  async fn get_gc_state(&self, keyspace_id: u32) -> KvResult<GcState> {
    self.inner.get_gc_state(keyspace_id).await
  }

  async fn advance_txn_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
  ) -> KvResult<TxnSafePointAdvance> {
    self.inner.advance_txn_safe_point(keyspace_id, target).await
  }

  async fn set_gc_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_second: i64,
  ) -> KvResult<GcBarrier> {
    self
      .inner
      .set_gc_barrier(keyspace_id, barrier_id, barrier_ts, ttl_second)
      .await
  }

  async fn delete_gc_barrier(&self, keyspace_id: u32, barrier_id: &str) -> KvResult<()> {
    self.inner.delete_gc_barrier(keyspace_id, barrier_id).await
  }
}

struct RecordState {
  row_prefix: Vec<u8>,
  index_begin: Vec<u8>,
  index_end: Vec<u8>,
  scan_ts_li: Vec<u64>,
  prewrite_ts_li: Vec<u64>,
  commit_li: Vec<(u64, u64)>,
  prewrite_index_cnt: usize,
  inject_undetermined: bool,
  hook_meta: Option<TableMeta>,
  hook_done: bool,
  hook_err: Option<String>,
  abort_after_scan: Option<(usize, Rc<AbortSource>)>,
  scan_cnt: usize,
}

/// Backend wrapper that records backfill transaction timestamps and can inject
/// one concurrent DML change, one undetermined commit, or an abort after a
/// fixed number of row scans.
#[derive(Clone)]
struct RecordBackend {
  inner: MockTiKvClient,
  cluster: MockCluster,
  state: Rc<RefCell<RecordState>>,
}

impl RecordBackend {
  fn new(
    inner: MockTiKvClient,
    cluster: MockCluster,
    row_prefix: Vec<u8>,
    bounds: KeyBounds,
  ) -> Self {
    Self {
      inner,
      cluster,
      state: Rc::new(RefCell::new(RecordState {
        row_prefix,
        index_begin: bounds.0,
        index_end: bounds.1,
        scan_ts_li: Vec::new(),
        prewrite_ts_li: Vec::new(),
        commit_li: Vec::new(),
        prewrite_index_cnt: 0,
        inject_undetermined: false,
        hook_meta: None,
        hook_done: false,
        hook_err: None,
        abort_after_scan: None,
        scan_cnt: 0,
      })),
    }
  }

  fn inject_undetermined_once(&self) {
    self.state.borrow_mut().inject_undetermined = true;
  }

  fn hook_once(&self, meta: TableMeta) {
    self.state.borrow_mut().hook_meta = Some(meta);
  }

  fn abort_after_scan(&self, scan_cnt: usize, source: Rc<AbortSource>) {
    self.state.borrow_mut().abort_after_scan = Some((scan_cnt, source));
  }

  fn clear_abort(&self) {
    self.state.borrow_mut().abort_after_scan = None;
  }

  fn index_contains(&self, key: &[u8]) -> bool {
    let state = self.state.borrow();
    !state.index_begin.is_empty()
      && key >= state.index_begin.as_slice()
      && (state.index_end.is_empty() || key < state.index_end.as_slice())
  }
}

fn index_bounds(meta: &TableMeta, index: &IndexMeta) -> TestResult<KeyBounds> {
  let index_id = i64::try_from(index.index_id.get()).map_err(|_| "index id overflows")?;
  Ok(index_scope_range(meta.phys_table_id, index_id, meta.scope_id).to_kv_bounds())
}

impl KvIdentity for RecordBackend {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for RecordBackend {
  async fn prewrite(&self, req: PrewriteReq) -> KvResult<PrewriteResp> {
    let hit = req
      .mutation_li
      .iter()
      .any(|entry| self.index_contains(&entry.key));
    if hit {
      let inject = {
        let mut state = self.state.borrow_mut();
        state.prewrite_index_cnt = state.prewrite_index_cnt.saturating_add(1);
        state.prewrite_ts_li.push(req.start_ts);
        let inject = state.inject_undetermined;
        state.inject_undetermined = false;
        inject
      };
      if inject {
        self.cluster.inject_commit_reply_loss(KvError::Undetermined);
        self
          .cluster
          .inject_check_txn_status_error(KvError::Undetermined);
      }
    }
    self.inner.prewrite(req).await
  }

  async fn commit(&self, req: CommitReq) -> KvResult<CommitResp> {
    if req.key_li.iter().any(|key| self.index_contains(key)) {
      self
        .state
        .borrow_mut()
        .commit_li
        .push((req.start_ts, req.commit_ts));
    }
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

impl KvClient for RecordBackend {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    let scan_ts = req.ts;
    let watch = !self.state.borrow().row_prefix.is_empty()
      && req.begin.starts_with(&self.state.borrow().row_prefix);
    let result = self.inner.scan(req).await;
    if watch && result.is_ok() {
      let (abort_source, hook_meta) = {
        let mut state = self.state.borrow_mut();
        state.scan_cnt = state.scan_cnt.saturating_add(1);
        state.scan_ts_li.push(scan_ts);
        let abort_source = state
          .abort_after_scan
          .as_ref()
          .filter(|(target, _)| *target == state.scan_cnt)
          .map(|(_, source)| Rc::clone(source));
        let hook_meta = if state.hook_done {
          None
        } else {
          state.hook_done = true;
          state.hook_meta.take()
        };
        (abort_source, hook_meta)
      };
      if let Some(source) = abort_source {
        source.abort();
      }
      if let Some(meta) = hook_meta
        && let Err(err) = run_hook(&self.cluster, meta).await
      {
        self.state.borrow_mut().hook_err = Some(err.to_string());
      }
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

async fn run_hook(cluster: &MockCluster, meta: TableMeta) -> TestResult {
  let store = TableStore::new(meta, ColId::new(1))?;
  let mut txn = begin(cluster).await?;
  store
    .update(&mut txn, &Handle::Int(1), &row_n(1, "a2"))
    .await?;
  let _ = store.delete(&mut txn, &Handle::Int(2)).await?;
  txn.commit().await?;
  Ok(())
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

fn row_named(handle: i64, name: String) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(handle)),
    (ColId::new(2), OwnedDatum::Text(name.into())),
  ]
}

fn assert_distinct_ts(ts_li: &[u64]) {
  for (idx, ts) in ts_li.iter().enumerate() {
    for earlier in &ts_li[..idx] {
      assert_ne!(
        *ts, *earlier,
        "transaction start timestamps must be unique: {ts_li:?}"
      );
    }
  }
}

#[test]
fn r11k4_each_backfill_chunk_commits_with_its_own_start_ts() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    cluster.set_one_pc(false);
    let pd = RecordingPd::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 300, 200_000);
    let row_li: Vec<_> = (1..=4_100_i64)
      .map(|handle| (handle, row_named(handle, format!("v{handle:05}"))))
      .collect();
    insert_row_li(&cluster, &meta, &row_li).await?;
    let index_id = IndexId::new(300);
    let index = IndexMeta::new(
      index_id,
      "idx_r11k4",
      FIRST_USER_OID + 300,
      vec![ColId::new(2)],
    );
    let bounds = index_bounds(&meta, &index)?;
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let record = RecordBackend::new(
      backend(&cluster)?,
      cluster.clone(),
      store.row_prefix(),
      bounds,
    );
    let executor =
      DdlExecutor::new(record.clone(), DEFAULT_DDL_SHARD_CNT, 1)?.with_backfill_concurrency(1);
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let abort = abort_token();
    let report = executor
      .create_index(
        &meta,
        index.clone(),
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
    {
      let state = record.state.borrow();
      assert!(state.hook_err.is_none(), "{:?}", state.hook_err);
      assert!(state.scan_ts_li.len() > 1, "expected multiple scan pages");
      let scan_ts = state.scan_ts_li[0];
      assert!(
        state.scan_ts_li.iter().all(|ts| *ts == scan_ts),
        "every scan page must share the snapshot timestamp: {:?}",
        state.scan_ts_li
      );
      assert!(
        state.prewrite_ts_li.len() >= 2,
        "expected at least two backfill chunks: {:?}",
        state.prewrite_ts_li
      );
      assert_distinct_ts(&state.prewrite_ts_li);
      assert!(
        state.prewrite_ts_li.iter().all(|ts| *ts > scan_ts),
        "a chunk must not commit under the shared scan snapshot: {:?} vs {scan_ts}",
        state.prewrite_ts_li
      );
      assert_eq!(state.commit_li.len(), state.prewrite_ts_li.len());
      for (idx, (start_ts, commit_ts)) in state.commit_li.iter().enumerate() {
        assert_eq!(*start_ts, state.prewrite_ts_li[idx]);
        assert!(*commit_ts > *start_ts);
      }
    }

    let read_store = TableStore::new(report.meta.clone(), ColId::new(1))?;
    let index_meta = report.meta.index(index_id).ok_or("missing index")?.clone();
    let spec = read_store.prepare_backfill(&index_meta)?;
    let mut expected = Vec::with_capacity(row_li.len());
    for (handle, row) in &row_li {
      let row = Row::from_field_li(row.clone());
      if let Some(entry) = spec.entry(&row, &Handle::Int(*handle))? {
        expected.push((entry.key, entry.value));
      }
    }
    expected.sort();
    let mut reader = begin(&cluster).await?;
    let mut actual = read_store
      .scan_index(&mut reader, &index_meta, (None, None), 8_192, false)
      .await?;
    reader.rollback().await?;
    actual.sort();
    assert_eq!(actual, expected);
    Ok(())
  })
}

#[test]
fn r11k4_backfill_verifies_an_undetermined_commit_before_replaying() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    cluster.set_one_pc(false);
    let pd = RecordingPd::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 301, 201_024);
    let row_li: Vec<_> = (1..=2_i64)
      .map(|handle| (handle, row_named(handle, format!("u{handle}"))))
      .collect();
    insert_row_li(&cluster, &meta, &row_li).await?;
    let index_id = IndexId::new(301);
    let index = IndexMeta::new(
      index_id,
      "idx_r11k4_undetermined",
      FIRST_USER_OID + 301,
      vec![ColId::new(2)],
    );
    let bounds = index_bounds(&meta, &index)?;
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let record = RecordBackend::new(
      backend(&cluster)?,
      cluster.clone(),
      store.row_prefix(),
      bounds,
    );
    let executor =
      DdlExecutor::new(record.clone(), DEFAULT_DDL_SHARD_CNT, 1)?.with_backfill_concurrency(1);
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    record.inject_undetermined_once();
    let abort = abort_token();
    let report = executor
      .create_index(&meta, index, ColId::new(1), 8, pd_req(&pd, call(&abort)))
      .await?;
    assert_eq!(report.backfilled_n, 2);
    {
      let state = record.state.borrow();
      assert_eq!(
        state.prewrite_index_cnt, 1,
        "a landed undetermined commit must be verified instead of replayed"
      );
      assert_eq!(state.commit_li.len(), 1);
    }
    let read_store = TableStore::new(report.meta, ColId::new(1))?;
    let index_meta = read_store
      .meta()
      .index(index_id)
      .ok_or("missing index")?
      .clone();
    let mut reader = begin(&cluster).await?;
    assert_eq!(
      read_store
        .scan_index(&mut reader, &index_meta, (None, None), 100, false)
        .await?
        .len(),
      2
    );
    reader.rollback().await?;
    Ok(())
  })
}

#[test]
fn r11k4_backfill_revalidates_changes_and_resumes_with_fresh_txns() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    cluster.set_one_pc(false);
    let pd = RecordingPd::new(&cluster);
    seed_parent(&cluster, 1).await?;
    let mut meta = table_meta(1, 302, 202_048);
    let index_id = IndexId::new(302);
    let mut index = IndexMeta::new(
      index_id,
      "idx_r11k4_resume",
      FIRST_USER_OID + 302,
      vec![ColId::new(2)],
    );
    index.unique = true;
    index.state = IndexState::WriteReorg;
    meta.index_li.push(index.clone());
    let seed_meta = table_meta(1, 302, 202_048);
    let row_li = vec![
      (1_i64, row_n(1, "a")),
      (2, row_n(2, "b")),
      (3, row_n(3, "c")),
      (4, row_n(4, "d")),
      (5, row_n(5, "e")),
      (6, row_n(6, "f")),
    ];
    insert_row_li(&cluster, &seed_meta, &row_li).await?;
    let store = TableStore::new(seed_meta, ColId::new(1))?;
    let codec = cluster.codec("anydb")?;
    for handle in [3_i64, 5] {
      let split_key = codec.pack_key(&store.row_key(&Handle::Int(handle)));
      assert!(cluster.split_region(&split_key).is_some());
    }
    let bounds = index_bounds(&meta, &index)?;
    let record = RecordBackend::new(
      backend(&cluster)?,
      cluster.clone(),
      store.row_prefix(),
      bounds,
    );
    record.hook_once(meta.clone());
    let executor = DdlExecutor::new(record.clone(), DEFAULT_DDL_SHARD_CNT, 1)?
      .with_backfill_concurrency(1)
      .with_backfill_sort_byte(1_024);
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    submit_index_job(&executor, 302, &index).await?;

    let source = Rc::new(AbortSource::new());
    let token = source.token();
    record.abort_after_scan(3, Rc::clone(&source));
    let started = executor
      .recover_index_jobs(&pd, TimeoutBudget::empty(), &token, 1)
      .await?;
    assert_eq!(started, 0, "the cancelled recovery must not be counted");
    let loaded = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      302,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?;
    assert_eq!(
      loaded.index(index_id).map(|index| index.state),
      Some(IndexState::WriteReorg)
    );

    record.clear_abort();
    let resume_abort = abort_token();
    let started = executor
      .recover_index_jobs(&pd, TimeoutBudget::empty(), &resume_abort, 1)
      .await?;
    assert_eq!(started, 1);
    let loaded = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      302,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?;
    assert_eq!(
      loaded.index(index_id).map(|index| index.state),
      Some(IndexState::Public)
    );
    {
      let state = record.state.borrow();
      assert!(state.hook_err.is_none(), "{:?}", state.hook_err);
      assert!(
        state.prewrite_ts_li.len() >= 2,
        "expected backfill writes across the first run and resume: {:?}",
        state.prewrite_ts_li
      );
      assert_distinct_ts(&state.prewrite_ts_li);
      for ts in &state.prewrite_ts_li {
        assert!(
          !state.scan_ts_li.contains(ts),
          "a transaction must not reuse a scan snapshot: {ts} in {:?}",
          state.scan_ts_li
        );
      }
    }

    let read_store = TableStore::new(loaded, ColId::new(1))?;
    let mut expected = Vec::new();
    for (handle, name) in [(1_i64, "a2"), (3, "c"), (4, "d"), (5, "e"), (6, "f")] {
      let row = Row::from_field_li(row_n(handle, name));
      if let Some(entry) = store_entry(&read_store, &index, &row, handle)? {
        expected.push(entry);
      }
    }
    expected.sort();
    let mut reader = begin(&cluster).await?;
    let mut actual = read_store
      .scan_index(&mut reader, &index, (None, None), 100, false)
      .await?;
    reader.rollback().await?;
    actual.sort();
    assert_eq!(actual, expected);
    Ok(())
  })
}

fn store_entry(
  store: &TableStore,
  index: &IndexMeta,
  row: &Row,
  handle: i64,
) -> TestResult<Option<KeyPair>> {
  let spec = store.prepare_backfill(index)?;
  Ok(
    spec
      .entry(row, &Handle::Int(handle))?
      .map(|entry| (entry.key, entry.value)),
  )
}
