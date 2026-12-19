//! Every online column phase waits for F1 schema convergence.
//!
//! Each transition commits through the fenced CAS which blocks on the schema
//! convergence barrier. The tests count barrier scans of `SYS_NODE_LEASE` and
//! assert one wait per committed phase.

use core::cell::Cell;
use std::{rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, ColId, SqlType, TimeoutBudget};
use anydb_catalog::{ColumnMeta, SchemaState, TableMeta, node_lease_prefix};
use anydb_ddl::{DEFAULT_DDL_SHARD_CNT, DdlExecutor, load_table};
use anydb_kv::{
  CoprBatch, CoprReq, DestroyReq, GetReq, KeyspaceCodec, KvClient, KvIdentity, KvResult, Route,
  ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use hio::MockRuntime;

use super::common::{
  DB_ID, SCHEMA_ID, TestResult, abort_token, backend, call, seed_parent, table_meta,
};

/// Counts node lease scans issued by the convergence barrier.
#[derive(Clone)]
struct BarrierCounter {
  inner: MockTiKvClient,
  scan_cnt: Rc<Cell<usize>>,
}

impl BarrierCounter {
  fn new(inner: MockTiKvClient) -> Self {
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

impl KvIdentity for BarrierCounter {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for BarrierCounter {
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

impl KvClient for BarrierCounter {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    if req.begin == node_lease_prefix() {
      self.scan_cnt.set(self.scan_cnt.get().saturating_add(1));
    }
    self.inner.scan(req).await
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

async fn reload(cluster: &MockCluster, id: u64) -> TestResult<TableMeta> {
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
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 70, 71_680, None);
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
  })
}

#[test]
fn volatile_default_add_column_waits_every_phase() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 71, 72_704, None);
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
  })
}

#[test]
fn drop_column_waits_every_phase() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    seed_parent(&cluster, 1).await?;
    let meta = table_meta(1, 72, 73_728, None);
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
  })
}
