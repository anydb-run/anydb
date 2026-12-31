//! Every online column phase waits for F1 schema convergence.
//!
//! Each transition commits through the fenced CAS which blocks on the schema
//! convergence barrier. The tests count barrier scans of `SYS_NODE_LEASE` and
//! assert one wait per committed phase.

use core::cell::Cell;
use std::rc::Rc;

use anydb_base::{ColId, TimeoutBudget};
use anydb_catalog::{ColumnMeta, SchemaState, TableMeta, node_lease_prefix};
use anydb_ddl::{DEFAULT_DDL_SHARD_CNT, DdlExecutor, load_table};
use anydb_spi_kv::{
  CommitRes, KeyRange, KvBatch, KvPair, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy,
  ScanStatus, WriteCond, WriteItem,
};
use anydb_spi_type::{DeadlineMs, Epoch, SqlType};
use hio::MockRuntime;
use hlc_clock::HlcTs;

use super::common::{
  DB_ID, SCHEMA_ID, TestCluster, TestResult, TestStore, TestTxn, abort_token, backend, call,
  seed_parent, table_meta,
};

/// Counts node lease scans issued by the convergence barrier.
#[derive(Clone)]
struct BarrierCounter {
  inner: TestStore,
  scan_cnt: Rc<Cell<usize>>,
}

impl BarrierCounter {
  fn new(inner: TestStore) -> Self {
    Self {
      inner,
      scan_cnt: Rc::new(Cell::new(0)),
    }
  }

  fn waits(&self) -> usize {
    self.scan_cnt.get()
  }

  fn reset(&self) {
    self.scan_cnt.set(0);
  }
}

struct BarrierTxn {
  inner: TestTxn,
  scan_cnt: Rc<Cell<usize>>,
}

impl KvTxn for BarrierTxn {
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
      self.scan_cnt.set(self.scan_cnt.get().saturating_add(1));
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
      self.scan_cnt.set(self.scan_cnt.get().saturating_add(1));
    }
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
    self.inner.commit(fence_li, deadline).await
  }

  async fn rollback(self) -> KvResult<()> {
    self.inner.rollback().await
  }
}

impl KvStore for BarrierCounter {
  type Txn = BarrierTxn;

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
      self.scan_cnt.set(self.scan_cnt.get().saturating_add(1));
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
      self.scan_cnt.set(self.scan_cnt.get().saturating_add(1));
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
    let inner = self.inner.begin(deadline).await?;
    Ok(BarrierTxn {
      inner,
      scan_cnt: Rc::clone(&self.scan_cnt),
    })
  }
}

async fn reload(cluster: &TestCluster, id: u64) -> TestResult<TableMeta> {
  Ok(
    load_table(
      &backend(cluster)?,
      1,
      DB_ID,
      SCHEMA_ID,
      id,
      TimeoutBudget::empty(),
    )
    .await?
    .ok_or("missing table")?,
  )
}

#[test]
fn add_column_waits_every_phase() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 70, 71_680);
    let counter = BarrierCounter::new(backend(&cluster)?);
    let executor = DdlExecutor::new(counter.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    counter.reset();

    let column = ColumnMeta::new(ColId::new(3), "qty", SqlType::Int4);
    let abort = abort_token();
    let report = executor
      .add_column(&meta, column, false, ColId::new(1), call(&abort))
      .await?;
    assert_eq!(
      report.state_li,
      vec![
        SchemaState::DeleteOnly,
        SchemaState::WriteOnly,
        SchemaState::WriteReorg,
        SchemaState::Public,
      ]
    );
    assert_eq!(counter.waits(), report.state_li.len());
    Ok(())
  }))
}

#[test]
fn volatile_default_add_column_waits_every_phase() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 71, 72_704);
    let counter = BarrierCounter::new(backend(&cluster)?);
    let executor = DdlExecutor::new(counter.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    counter.reset();

    let column = ColumnMeta::new(ColId::new(3), "seed", SqlType::Int4);
    let abort = abort_token();
    let report = executor
      .add_column(&meta, column, true, ColId::new(1), call(&abort))
      .await?;
    assert_eq!(
      report.state_li,
      vec![
        SchemaState::DeleteOnly,
        SchemaState::WriteOnly,
        SchemaState::WriteReorg,
      ]
    );
    assert_eq!(counter.waits(), report.state_li.len());

    let finished = executor
      .finish_add_column(&report.meta, ColId::new(3), call(&abort))
      .await?;
    assert_eq!(
      finished.column(ColId::new(3)).map(|column| column.state),
      Some(SchemaState::Public)
    );
    assert_eq!(counter.waits(), report.state_li.len() + 1);
    Ok(())
  }))
}

#[test]
fn drop_column_waits_every_phase() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(Box::pin(async {
    let cluster = TestCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 72, 73_728);
    let counter = BarrierCounter::new(backend(&cluster)?);
    let executor = DdlExecutor::new(counter.clone(), DEFAULT_DDL_SHARD_CNT, 1)?;
    executor.create_table(&meta, TimeoutBudget::empty()).await?;
    let current = reload(&cluster, 72).await?;
    counter.reset();

    let abort = abort_token();
    let report = executor
      .drop_column(&current, ColId::new(2), call(&abort))
      .await?;
    assert_eq!(
      report.state_li,
      vec![
        SchemaState::WriteOnly,
        SchemaState::DeleteOnly,
        SchemaState::Absent,
      ]
    );
    assert_eq!(counter.waits(), report.state_li.len());
    Ok(())
  }))
}
