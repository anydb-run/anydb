//! RL8_01 & RL8_02 regressions: aborted `ADD COLUMN` reverse phases/tombstones
//! preventing `col_id` reuse, error propagation in recovery, and unified
//! `ShardLease`/`TableLease` liveness semantics.

use core::cell::{Cell, RefCell};
use std::rc::Rc;

use anydb_base::{ColId, LeaseOwnerId, OwnedDatum, TimeoutBudget};
use anydb_catalog::{ColumnMeta, SchemaState, TableMeta, node_lease_prefix, obj_key};
use anydb_ddl::{
  DEFAULT_DDL_LEASE_MS, DEFAULT_DDL_SHARD_CNT, DdlExecutor, DdlJob, DdlKind, DdlQueue,
  Error as DdlError, load_table,
};
use anydb_index::Handle;
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvErr, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch, SqlType};
use anydb_store::TableStore;
use hio::MockRuntime;
use hlc_clock::HlcTs;

use super::common::{
  DB_ID, SCHEMA_ID, TestCluster, TestResult, TestStore, TestTxn, abort_token, backend, begin, call,
  row_n, seed_parent, table_meta,
};

type PhaseTrace = Rc<RefCell<Vec<Option<(SchemaState, bool)>>>>;

/// Records committed `(SchemaState, dropped)` snapshots for `col_id` and
/// counts convergence barrier scans on `SYS_NODE_LEASE`.
#[derive(Clone)]
struct PhaseTracer {
  inner: TestStore,
  obj: Vec<u8>,
  col_id: ColId,
  trace: PhaseTrace,
  barrier_cnt: Rc<Cell<usize>>,
}

impl PhaseTracer {
  fn new(inner: TestStore, meta: &TableMeta, col_id: ColId) -> Self {
    Self {
      inner,
      obj: obj_key(
        meta.org_id.get(),
        meta.db_id.get(),
        meta.schema_id.get(),
        meta.table_id.get(),
      ),
      col_id,
      trace: Rc::new(RefCell::new(Vec::new())),
      barrier_cnt: Rc::new(Cell::new(0)),
    }
  }

  fn reset(&self) {
    self.trace.borrow_mut().clear();
    self.barrier_cnt.set(0);
  }
}

struct PhaseTracerTxn {
  inner: TestTxn,
  obj: Vec<u8>,
  col_id: ColId,
  trace: PhaseTrace,
  barrier_cnt: Rc<Cell<usize>>,
}

impl KvTxn for PhaseTracerTxn {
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
    if range.start == node_lease_prefix() {
      self
        .barrier_cnt
        .set(self.barrier_cnt.get().saturating_add(1));
    }
    self.inner.scan(range, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    if range.start == node_lease_prefix() {
      self
        .barrier_cnt
        .set(self.barrier_cnt.get().saturating_add(1));
    }
    self.inner.scan_into(range, out, deadline).await
  }

  fn put(&mut self, key: Vec<u8>, val: Vec<u8>) -> KvResult<()> {
    if key == self.obj.as_slice()
      && let Ok((meta, _)) = TableMeta::decode_with_ext(&val)
    {
      let entry = meta.column(self.col_id).map(|col| (col.state, col.dropped));
      self.trace.borrow_mut().push(entry);
    }
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    if key == self.obj.as_slice()
      && let Ok((meta, _)) = TableMeta::decode_with_ext(&val)
    {
      let entry = meta.column(self.col_id).map(|col| (col.state, col.dropped));
      self.trace.borrow_mut().push(entry);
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
    wait_policy: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self
      .inner
      .lock_keys(key_li, mode, wait_policy, deadline)
      .await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    fence_li: &[anydb_spi_kv::ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for PhaseTracer {
  type Txn = PhaseTracerTxn;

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
    if range.start == node_lease_prefix() {
      self
        .barrier_cnt
        .set(self.barrier_cnt.get().saturating_add(1));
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
    if range.start == node_lease_prefix() {
      self
        .barrier_cnt
        .set(self.barrier_cnt.get().saturating_add(1));
    }
    self.inner.scan_into(range, read_ts, out, deadline).await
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
    Ok(PhaseTracerTxn {
      inner: self.inner.begin(deadline).await?,
      obj: self.obj.clone(),
      col_id: self.col_id,
      trace: Rc::clone(&self.trace),
      barrier_cnt: Rc::clone(&self.barrier_cnt),
    })
  }
}

#[test]
fn rl8_01_abort_add_column_keeps_tombstone_steps_reverse_phases_and_prevents_col_id_reuse()
-> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 310, 317_440);
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut txn = begin(&cluster).await?;
    store.insert(&mut txn, &Handle::Int(1), &row_n(1, "alice"))?;
    txn.commit().await?;

    let tracer = PhaseTracer::new(backend(&cluster)?, &meta, ColId::new(3));
    let executor = DdlExecutor::new(tracer.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;

    // Step 1: ADD COLUMN c1 INT4 reaches WriteReorg and backfills col_id = 3 on disk.
    let abort = abort_token();
    let c1 = ColumnMeta::new(ColId::new(3), "c1", SqlType::Int4);
    let report = executor
      .add_column(&meta, c1, true, ColId::new(1), call(&abort))
      .await?;
    let job = report.backfill.ok_or("missing backfill job")?;
    let job_id = job.job_id.ok_or("missing job_id")?;
    executor
      .run_backfill_async(&job, 16, call(&abort), |_idx, _row| async {
        Ok(OwnedDatum::Int4(999))
      })
      .await?;

    // Step 2: Abort the WriteReorg add-column job and verify reverse states + tombstone.
    tracer.reset();
    let reverted = executor
      .abort_add_column_job(&report.meta, job_id, call(&abort))
      .await?;
    assert_eq!(
      *tracer.trace.borrow(),
      vec![
        Some((SchemaState::WriteOnly, false)),
        Some((SchemaState::DeleteOnly, false)),
        Some((SchemaState::Absent, true)),
      ],
      "aborted WriteReorg column must walk reverse phases and end with dropped=true tombstone"
    );
    assert_eq!(tracer.barrier_cnt.get(), 3);

    let tomb = reverted
      .column(ColId::new(3))
      .ok_or("aborted column slot must remain as tombstone")?;
    assert_eq!(tomb.state, SchemaState::Absent);
    assert!(tomb.dropped);

    let persisted = load_table(
      &backend(&cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      310,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing persisted table")?;
    let persisted_tomb = persisted
      .column(ColId::new(3))
      .ok_or("persisted table must keep tombstone slot")?;
    assert_eq!(persisted_tomb.state, SchemaState::Absent);
    assert!(persisted_tomb.dropped);

    // Step 3: Reusing col_id = 3 is rejected; next allocated col_id = 4 reads clean NULL.
    let reused_err = executor
      .add_column(
        &persisted,
        ColumnMeta::new(ColId::new(3), "bad_reuse", SqlType::Text),
        false,
        ColId::new(1),
        call(&abort),
      )
      .await
      .err()
      .ok_or("reusing aborted tombstone col_id must be rejected")?;
    assert!(reused_err.to_string().contains("already exists"));

    let next_col_id = persisted
      .column_li
      .iter()
      .map(|col| col.col_id.get())
      .max()
      .unwrap_or(0)
      .saturating_add(1);
    assert_eq!(next_col_id, 4);

    let c2 = ColumnMeta::new(ColId::new(next_col_id), "c2", SqlType::Text);
    let published = executor
      .add_column(&persisted, c2, false, ColId::new(1), call(&abort))
      .await?;
    let read_store = TableStore::new(published.meta, ColId::new(1))?;
    let mut rtxn = begin(&cluster).await?;
    let row = read_store
      .get(&mut rtxn, &Handle::Int(1), &[ColId::new(1), ColId::new(4)])
      .await?
      .ok_or("missing row 1")?;
    rtxn.rollback().await?;
    assert_eq!(
      row,
      vec![
        (ColId::new(1), OwnedDatum::Int8(1)),
        (ColId::new(4), OwnedDatum::Null),
      ]
    );
    Ok(())
  }))
}

#[derive(Clone)]
struct FailNthTableLockStore {
  inner: TestStore,
  lock_key: Vec<u8>,
  seen_lock_writes: Rc<Cell<usize>>,
  fail_on_write: usize,
}

struct FailNthTableLockTxn {
  inner: TestTxn,
  lock_key: Vec<u8>,
  seen_lock_writes: Rc<Cell<usize>>,
  fail_on_write: usize,
  fail_commit: bool,
}

impl KvTxn for FailNthTableLockTxn {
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
    self.inner.put(key, val)
  }

  fn put_cond(&mut self, key: Vec<u8>, val: Vec<u8>, cond: WriteCond) -> KvResult<()> {
    if key == self.lock_key.as_slice() {
      let n = self.seen_lock_writes.get().saturating_add(1);
      self.seen_lock_writes.set(n);
      if n == self.fail_on_write {
        self.fail_commit = true;
      }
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
    wait_policy: LockWaitPolicy,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<()> {
    self
      .inner
      .lock_keys(key_li, mode, wait_policy, deadline)
      .await
  }

  async fn unlock_keys(&mut self, key_li: &[&[u8]]) -> KvResult<()> {
    self.inner.unlock_keys(key_li).await
  }

  async fn commit(
    self,
    fence_li: &[anydb_spi_kv::ShardFence],
    deadline: Option<DeadlineMs>,
  ) -> KvResult<CommitRes> {
    if self.fail_commit {
      let _ = self.inner.rollback().await;
      return Err(KvErr::LockTimeout);
    }
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for FailNthTableLockStore {
  type Txn = FailNthTableLockTxn;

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
    self.inner.scan(range, read_ts, deadline).await
  }

  async fn scan_into(
    &self,
    range: &KeyRange,
    read_ts: Option<HlcTs>,
    out: &mut KvBatch,
    deadline: Option<DeadlineMs>,
  ) -> KvResult<ScanStatus> {
    self.inner.scan_into(range, read_ts, out, deadline).await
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
    Ok(FailNthTableLockTxn {
      inner: self.inner.begin(deadline).await?,
      lock_key: self.lock_key.clone(),
      seen_lock_writes: Rc::clone(&self.seen_lock_writes),
      fail_on_write: self.fail_on_write,
      fail_commit: false,
    })
  }
}

#[test]
fn rl8_01_recovery_does_not_swallow_abort_add_column_error() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 311, 318_464);
    let store = backend(&cluster)?;
    let setup_exec = DdlExecutor::new(store.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
    setup_exec
      .create_table(&meta, TimeoutBudget::empty())
      .await?;

    let abort = abort_token();
    let c1 = ColumnMeta::new(ColId::new(3), "c1", SqlType::Int4);
    let report = setup_exec
      .add_column(&meta, c1, true, ColId::new(1), call(&abort))
      .await?;
    let job = report.backfill.ok_or("missing backfill job")?;
    let job_id = job.job_id.ok_or("missing job_id")?;

    // Let `resume_add_column_job` acquire (write #1), then fail `abort_add_column_job`
    // lock acquisition (write #2) with a storage error.
    let faulty = FailNthTableLockStore {
      inner: store,
      lock_key: anydb_ddl::table_lock_key(1, DB_ID, 311),
      seen_lock_writes: Rc::new(Cell::new(0)),
      fail_on_write: 2,
    };
    let rec_exec = DdlExecutor::new(faulty.clone(), DEFAULT_DDL_SHARD_CNT, 2)?;
    let started = rec_exec
      .recover_index_jobs(&cluster, TimeoutBudget::empty(), &abort, 4)
      .await?;
    assert_eq!(
      started, 0,
      "recovery must not swallow abort_add_column_job failure and report started=1"
    );
    assert!(
      setup_exec
        .active_add_column_job(&report.meta, TimeoutBudget::empty())
        .await?
        .is_some_and(|active| active.job_id == job_id),
      "failed abort must leave the active job row for later recovery"
    );
    Ok(())
  }))
}

#[test]
fn rl8_02_table_and_shard_lease_half_ttl_renew_and_liveness_contract() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    let budget = TimeoutBudget::empty();
    let store = backend(&cluster)?;
    let queue_a = DdlQueue::new(
      store.clone(),
      DEFAULT_DDL_SHARD_CNT,
      LeaseOwnerId::new([11; 16]),
      DEFAULT_DDL_LEASE_MS,
    )?;
    let queue_b = DdlQueue::new(
      store.clone(),
      DEFAULT_DDL_SHARD_CNT,
      LeaseOwnerId::new([12; 16]),
      DEFAULT_DDL_LEASE_MS,
    )?;

    let shard = queue_a.shard_of(1);
    let shard_lease = queue_a
      .try_lease(shard, budget)
      .await?
      .ok_or("shard lease must succeed")?;
    let table_lease = queue_a
      .try_table_lease(1, DB_ID, 312, budget)
      .await?
      .ok_or("table lease must succeed")?;

    // Before half-TTL, peer acquisition is blocked and owner validations succeed.
    assert!(queue_b.try_lease(shard, budget).await?.is_none());
    assert!(
      queue_b
        .try_table_lease(1, DB_ID, 312, budget)
        .await?
        .is_none()
    );
    shard_lease.validate(budget).await?;
    table_lease.validate(budget).await?;

    // Advance past half-TTL: both renew cleanly while still live.
    cluster.advance_physical_ms(DEFAULT_DDL_LEASE_MS / 2 + 100);
    shard_lease.renew(budget).await?;
    table_lease.renew(budget).await?;
    assert!(queue_b.try_lease(shard, budget).await?.is_none());
    assert!(
      queue_b
        .try_table_lease(1, DB_ID, 312, budget)
        .await?
        .is_none()
    );

    // Advance past full TTL without takeover:
    // - TableLease enforces `StrictLive` and rejects validate/renew/checkpoint.
    // - ShardLease enforces `UntilTakeover` and allows validate/renew until peer takes over.
    cluster.advance_physical_ms(DEFAULT_DDL_LEASE_MS + 100);
    assert!(matches!(
      table_lease.validate(budget).await,
      Err(DdlError::LeaseLost)
    ));
    assert!(matches!(
      table_lease.renew(budget).await,
      Err(DdlError::LeaseLost)
    ));
    let job = DdlJob::new(501, 1, DB_ID, SCHEMA_ID, 312, DdlKind::CreateIndex);
    assert!(matches!(
      queue_a.checkpoint(&job, &table_lease, budget).await,
      Err(DdlError::LeaseLost)
    ));
    shard_lease.validate(budget).await?;
    shard_lease.renew(budget).await?;

    // Peer takes over after expiry (simulated after full expiry): old owner is fenced.
    cluster.advance_physical_ms(DEFAULT_DDL_LEASE_MS + 100);
    let peer_shard = queue_b
      .try_lease(shard, budget)
      .await?
      .ok_or("peer must reclaim expired shard")?;
    assert!(matches!(
      shard_lease.validate(budget).await,
      Err(DdlError::LeaseLost)
    ));
    assert!(matches!(
      shard_lease.renew(budget).await,
      Err(DdlError::LeaseLost)
    ));
    queue_b.release(&peer_shard, budget).await?;
    queue_a.release(&shard_lease, budget).await?;
    queue_a.release_table(&table_lease, budget).await?;
    Ok(())
  }))
}
