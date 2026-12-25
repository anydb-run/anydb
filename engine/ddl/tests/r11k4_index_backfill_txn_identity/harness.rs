//! Shared fixture store, clock offset, and transaction recording for `r11k4`.

use std::{cell::RefCell, error::Error as StdError, rc::Rc, time::Instant};

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, TierPolicy, TimeoutBudget,
};
use anydb_catalog::{
  Catalog, ColumnMeta, FIRST_NORMAL_TXID, FIRST_USER_OID, IndexMeta, ReplicaIdentity, TableMeta,
  db_key, schema_key,
};
use anydb_cdc::hlc_to_tso;
use anydb_ddl::{
  DdlCall, DdlExecutor, DdlJob, DdlJobState, DdlKind, GcBound, JobCheckpoint, SafePointPlane,
  SafePointReq, SafePointSet,
};
use anydb_index::Handle;
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch};
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore, index_range};
use hio_sync::AbortSource;
use hlc_clock::HlcTs;

pub type KeyPair = (Vec<u8>, Vec<u8>);
pub type KeyBounds = KeyPair;
pub type RowFieldLi = Vec<(ColId, OwnedDatum)>;
pub type RowSpec = (i64, RowFieldLi);
pub type TestResult<T = ()> = Result<T, Box<dyn StdError>>;

pub const DB_ID: u64 = 2;
pub const SCHEMA_ID: u64 = 3;
const BASE_CLOCK_MS: u64 = 1_000_000;

pub fn abort_token() -> hio_sync::AbortToken {
  AbortSource::new().token()
}

pub fn call(abort: &hio_sync::AbortToken) -> DdlCall<'_> {
  DdlCall {
    budget: TimeoutBudget::empty(),
    abort,
  }
}

pub fn safe_point_req<'a, R>(
  safe_point: &'a SafePointCluster,
  req: R,
) -> SafePointReq<'a, R, SafePointCluster> {
  SafePointReq { safe_point, req }
}

#[derive(Clone)]
pub struct SafePointCluster {
  inner: MockKvCluster,
  safe_points: Rc<SafePointSet>,
}

impl SafePointCluster {
  pub fn new() -> Self {
    let inner = MockKvCluster::new();
    let safe_points = Rc::new(SafePointSet::new());
    safe_points.register(1);
    Self { inner, safe_points }
  }
}

impl SafePointPlane for SafePointCluster {
  fn gc_bound(&self, keyspace_id: u32) -> anydb_ddl::Result<GcBound> {
    self.safe_points.gc_bound(keyspace_id)
  }

  fn advance_txn_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
    now: Instant,
  ) -> anydb_ddl::Result<u64> {
    self
      .safe_points
      .advance_txn_safe_point(keyspace_id, target, now)
  }

  fn advance_gc_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
    now: Instant,
  ) -> anydb_ddl::Result<u64> {
    self
      .safe_points
      .advance_gc_safe_point(keyspace_id, target, now)
  }

  fn set_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_s: i64,
    now: Instant,
  ) -> anydb_ddl::Result<u64> {
    self
      .safe_points
      .set_barrier(keyspace_id, barrier_id, barrier_ts, ttl_s, now)
  }

  fn delete_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    now: Instant,
  ) -> anydb_ddl::Result<Option<u64>> {
    self
      .safe_points
      .delete_barrier(keyspace_id, barrier_id, now)
  }
}

fn shift_hlc(ts: HlcTs) -> HlcTs {
  HlcTs::new(ts.physical_ms.saturating_add(BASE_CLOCK_MS), ts.logical)
}

fn map_ts(ts: HlcTs) -> Option<HlcTs> {
  if ts.physical_ms < BASE_CLOCK_MS {
    None
  } else {
    Some(HlcTs::new(1, ts.logical))
  }
}

fn tso_u64(ts: HlcTs) -> KvResult<u64> {
  hlc_to_tso(ts)
    .map(|t| t.get())
    .map_err(|err| KvErr::Internal(err.to_string().into()))
}

#[derive(Clone)]
pub struct LocalStore {
  inner: ScopedMemKvStore,
}

pub struct LocalTxn {
  inner: ScopedMemKvTxn,
}

impl KvTxn for LocalTxn {
  fn start_ts(&self) -> HlcTs {
    shift_hlc(self.inner.start_ts())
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
    let mut res = self.inner.commit(fence_li, deadline).await?;
    res.commit_ts = shift_hlc(res.commit_ts);
    Ok(res)
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for LocalStore {
  type Txn = LocalTxn;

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
    self
      .inner
      .get(key, read_ts.and_then(map_ts), deadline)
      .await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<anydb_spi_kv::VersionedVal>> {
    self
      .inner
      .get_versioned(key, read_ts.and_then(map_ts), deadline)
      .await
  }

  async fn batch_get(
    &self,
    key_li: &[&[u8]],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<Option<Vec<u8>>>> {
    self
      .inner
      .batch_get(key_li, read_ts.and_then(map_ts), deadline)
      .await
  }

  async fn scan(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Vec<KvPair>> {
    self
      .inner
      .scan(range, read_ts.and_then(map_ts), deadline)
      .await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self
      .inner
      .scan_into(range, read_ts.and_then(map_ts), out, deadline)
      .await
  }

  async fn write_batch(
    &self,
    fence_li: &[anydb_spi_kv::ShardFence],
    item_li: &[WriteItem],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<HlcTs> {
    Ok(shift_hlc(
      self.inner.write_batch(fence_li, item_li, deadline).await?,
    ))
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
    Ok(LocalTxn {
      inner: self.inner.begin(deadline).await?,
    })
  }
}

pub fn backend(cluster: &SafePointCluster) -> TestResult<LocalStore> {
  Ok(LocalStore {
    inner: cluster.inner.scoped(cluster.inner.codec("anydb")?),
  })
}

pub async fn begin(cluster: &SafePointCluster) -> TestResult<SqlTxn<LocalStore>> {
  let mut txn = SqlTxn::begin(backend(cluster)?, SqlTxnCfg::new()).await?;
  txn.set_write_xid(FIRST_NORMAL_TXID)?;
  Ok(txn)
}

pub async fn seed_parent(cluster: &SafePointCluster, org: u64) -> TestResult {
  let catalog = Catalog::new(backend(cluster)?)?;
  let budget = TimeoutBudget::empty();
  catalog.put_raw(&db_key(org, DB_ID), b"db", budget).await?;
  catalog
    .put_raw(&schema_key(org, DB_ID, SCHEMA_ID), b"schema", budget)
    .await?;
  Ok(())
}

pub fn table_meta(org: u64, table_id: u64, phys_table_id: i64) -> TableMeta {
  TableMeta {
    org_id: OrgId::new(org),
    db_id: DatabaseId::new(DB_ID),
    schema_id: SchemaId::new(SCHEMA_ID),
    table_id: anydb_base::TableId::new(table_id),
    name: "t".into(),
    pg_oid: FIRST_USER_OID + u32::try_from(table_id).unwrap_or(u32::MAX),
    phys_table_id,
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

pub fn row_n(handle: i64, name: &'static str) -> Vec<(ColId, OwnedDatum)> {
  vec![
    (ColId::new(1), OwnedDatum::Int8(handle)),
    (ColId::new(2), OwnedDatum::Text(name.into())),
  ]
}

pub struct RecordState {
  row_prefix: Vec<u8>,
  index_begin: Vec<u8>,
  index_end: Vec<u8>,
  pub scan_ts_li: Vec<u64>,
  pub write_ts_li: Vec<u64>,
  pub commit_li: Vec<(u64, u64)>,
  pub commit_index_cnt: usize,
  inject_undetermined: bool,
  hook_meta: Option<TableMeta>,
  hook_done: bool,
  pub hook_err: Option<String>,
  abort_after_scan: Option<(usize, Rc<AbortSource>)>,
  scan_cnt: usize,
}

/// Backend wrapper that records backfill transaction timestamps and can inject
/// one concurrent DML change, one undetermined commit, or an abort after a
/// fixed number of row scans.
#[derive(Clone)]
pub struct RecordBackend {
  inner: LocalStore,
  cluster: SafePointCluster,
  pub state: Rc<RefCell<RecordState>>,
}

pub struct RecordTxn {
  inner: LocalTxn,
  state: Rc<RefCell<RecordState>>,
  wrote_index: bool,
}

impl RecordBackend {
  pub fn new(
    inner: LocalStore,
    cluster: SafePointCluster,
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
        write_ts_li: Vec::new(),
        commit_li: Vec::new(),
        commit_index_cnt: 0,
        inject_undetermined: false,
        hook_meta: None,
        hook_done: false,
        hook_err: None,
        abort_after_scan: None,
        scan_cnt: 0,
      })),
    }
  }

  pub fn inject_undetermined_once(&self) {
    self.state.borrow_mut().inject_undetermined = true;
  }

  pub fn hook_once(&self, meta: TableMeta) {
    self.state.borrow_mut().hook_meta = Some(meta);
  }

  pub fn abort_after_scan(&self, scan_cnt: usize, source: Rc<AbortSource>) {
    self.state.borrow_mut().abort_after_scan = Some((scan_cnt, source));
  }

  pub fn clear_abort(&self) {
    self.state.borrow_mut().abort_after_scan = None;
  }
}

fn index_contains(state: &RecordState, key: &[u8]) -> bool {
  !state.index_begin.is_empty()
    && key >= state.index_begin.as_slice()
    && (state.index_end.is_empty() || key < state.index_end.as_slice())
}

pub fn index_bounds(meta: &TableMeta, index: &IndexMeta) -> TestResult<KeyBounds> {
  let index_id = i64::try_from(index.index_id.get()).map_err(|_| "index id overflows")?;
  Ok(index_range(meta.phys_table_id, index_id).to_kv_bounds())
}

impl KvTxn for RecordTxn {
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
    let start_ts = tso_u64(self.inner.start_ts())?;
    let mut inject = false;
    if self.wrote_index {
      let mut state = self.state.borrow_mut();
      state.commit_index_cnt = state.commit_index_cnt.saturating_add(1);
      state.write_ts_li.push(start_ts);
      inject = state.inject_undetermined;
      state.inject_undetermined = false;
    }
    let res = self.inner.commit(fence_li, deadline).await?;
    if self.wrote_index {
      let commit_ts = tso_u64(res.commit_ts)?;
      self
        .state
        .borrow_mut()
        .commit_li
        .push((start_ts, commit_ts));
      if inject {
        return Err(KvErr::LockTimeout);
      }
    }
    Ok(res)
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for RecordBackend {
  type Txn = RecordTxn;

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
    self.inner.get(key, read_ts, deadline).await
  }

  async fn get_versioned(
    &self,
    key: &[u8],
    read_ts: Option<HlcTs>,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<Option<anydb_spi_kv::VersionedVal>> {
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
    let watch = !self.state.borrow().row_prefix.is_empty()
      && range.start.starts_with(&self.state.borrow().row_prefix);
    let result = self.inner.scan(range, read_ts, deadline).await;
    if watch && result.is_ok() {
      let scan_ts = read_ts.map(tso_u64).transpose()?.unwrap_or(0);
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

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    let watch = !self.state.borrow().row_prefix.is_empty()
      && range.start.starts_with(&self.state.borrow().row_prefix);
    let result = self.inner.scan_into(range, read_ts, out, deadline).await;
    if watch && result.is_ok() {
      let scan_ts = read_ts.map(tso_u64).transpose()?.unwrap_or(0);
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
    Ok(RecordTxn {
      inner,
      state: Rc::clone(&self.state),
      wrote_index: false,
    })
  }
}

async fn run_hook(cluster: &SafePointCluster, meta: TableMeta) -> TestResult {
  let store = TableStore::new(meta, ColId::new(1))?;
  let mut txn = begin(cluster).await?;
  store
    .update(&mut txn, &Handle::Int(1), &row_n(1, "a2"))
    .await?;
  let _ = store.delete(&mut txn, &Handle::Int(2)).await?;
  txn.commit().await?;
  Ok(())
}

pub async fn insert_row_li(
  cluster: &SafePointCluster,
  meta: &TableMeta,
  row_li: &[RowSpec],
) -> TestResult {
  let store = TableStore::new(meta.clone(), ColId::new(1))?;
  let mut txn = begin(cluster).await?;
  for (handle, row) in row_li {
    store.insert(&mut txn, &Handle::Int(*handle), row)?;
  }
  txn.commit().await?;
  Ok(())
}

pub async fn submit_index_job<B: KvStore>(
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

pub fn assert_distinct_ts(ts_li: &[u64]) {
  for (idx, ts) in ts_li.iter().enumerate() {
    for earlier in &ts_li[..idx] {
      assert_ne!(
        *ts, *earlier,
        "transaction start timestamps must be unique: {ts_li:?}"
      );
    }
  }
}
