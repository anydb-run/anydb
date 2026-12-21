//! Test client wrapper and multi-key runtime filter byte-budget fallback tests.

use std::{cell::RefCell, error, rc::Rc, time::Instant};

use anydb_base::{AdaptiveWindow, OwnedDatum, SqlType, TimeoutBudget};
use anydb_exec::{
  DataRow, Error, ExecContext, HashJoinExec, JoinKind, PhysExec, ScalarExpr, ScanExec,
  TiKvDagExec, ValuesExec,
};
use anydb_kv::{
  CoprBatch, CoprReq, CoprValue, DagPlan, DestroyReq, ExecNode, GetReq, KeyspaceCodec, KvClient,
  KvIdentity, KvResult, Route, ScanLockReq, ScanLockResp, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
  storage_field_type,
};
use anydb_kv_mock::{CoprRow, MockCluster, MockTiKvClient, PairLi};
use anydb_kv_proto::tipb::{self, Expr, ScalarFuncSig};
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_tuple::encode_date_wire;
use hio::MockRuntime;

use super::TestResult;

#[derive(Clone)]
pub(super) struct CountingScanClient {
  inner: MockTiKvClient,
  pub(super) scan_cnt: Rc<RefCell<usize>>,
  pub(super) scan_multi_batch_li: Rc<RefCell<Vec<usize>>>,
  pub(super) dag_li: Rc<RefCell<Vec<DagPlan>>>,
}

impl CountingScanClient {
  pub(super) fn new(inner: MockTiKvClient) -> Self {
    Self {
      inner,
      scan_cnt: Rc::new(RefCell::new(0)),
      scan_multi_batch_li: Rc::new(RefCell::new(Vec::new())),
      dag_li: Rc::new(RefCell::new(Vec::new())),
    }
  }
}

impl KvIdentity for CountingScanClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for CountingScanClient {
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

impl KvClient for CountingScanClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }
  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.get(req).await
  }
  async fn scan(&self, req: ScanReq) -> KvResult<PairLi> {
    *self.scan_cnt.borrow_mut() += 1;
    self.inner.scan(req).await
  }
  async fn scan_multi(&self, req_li: Vec<ScanReq>) -> KvResult<Vec<PairLi>> {
    self.scan_multi_batch_li.borrow_mut().push(req_li.len());
    self.inner.scan_multi(req_li).await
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
    if let Ok(plan) = DagPlan::from_dag_bytes(req.dag_body()) {
      self.dag_li.borrow_mut().push(plan);
    }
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
    self.inner.warm_suffix(lower, upper, max_region, budget).await
  }
  fn region_cnt(&self, key_li: &[&[u8]]) -> Option<usize> {
    self.inner.region_cnt(key_li)
  }
  async fn warm_region_cnt(&self, key_li: &[&[u8]]) -> KvResult<usize> {
    self.inner.warm_region_cnt(key_li).await
  }
}

fn rf_col_info(col_id: i64, sql_ty: SqlType) -> tipb::ColumnInfo {
  tipb::ColumnInfo {
    column_id: col_id,
    tp: storage_field_type(sql_ty).tp,
    pk_handle: col_id == 1,
    ..Default::default()
  }
}

fn rf_find_selection(node: &ExecNode) -> Option<&[Expr]> {
  match node {
    ExecNode::Selection { condition_li, .. } => Some(condition_li.as_slice()),
    ExecNode::Projection { child, .. } => rf_find_selection(child),
    _ => None,
  }
}

#[test]
fn runtime_filter_two_key_budget_downgrades_second_inset_to_range() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb").map_err(Error::from)?;
    cluster.seed_table(
      3001,
      vec![CoprRow::new(
        Vec::new(),
        vec![CoprValue::Int(1), CoprValue::Int(10)],
      )],
    );
    cluster.seed_table(
      3002,
      vec![CoprRow::new(
        Vec::new(),
        vec![CoprValue::Int(1), CoprValue::Int(encode_date_wire(100))],
      )],
    );

    let run = |table_id: i64, ty1: SqlType, build_rows: Vec<DataRow>| {
      let cluster = cluster.clone();
      let codec = codec.clone();
      async move {
        let client = CountingScanClient::new(MockTiKvClient::new(cluster.clone(), codec));
        let dag_li = Rc::clone(&client.dag_li);
        let plan = DagPlan::table_scan(
          table_id,
          vec![rf_col_info(1, SqlType::Int8), rf_col_info(2, ty1)],
        );
        let probe = Box::new(PhysExec::Scan(Box::new(ScanExec::Dag(TiKvDagExec::new(
          client,
          plan,
          Vec::new(),
          Vec::new(),
          cluster.tso_one(),
          vec![SqlType::Int8, ty1],
        )))));
        let build = Box::new(PhysExec::Values(ValuesExec::new(
          vec![SqlType::Int8, ty1],
          build_rows,
        )));
        let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
          build,
          probe,
          vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
          vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
          JoinKind::Inner,
          vec![SqlType::Int8, ty1, SqlType::Int8, ty1],
        )));
        let mut exec_ctx = ExecContext::<PgDialect, NoSysView, CountingScanClient>::new_in(
          TimeoutBudget::empty(),
        );
        while join.next_chunk(&mut exec_ctx).await?.is_some() {}
        let sent = dag_li.borrow().clone();
        Ok::<_, Error>(sent)
      }
    };

    // 200 exact keys fit in the 16 KiB budget for col0; col1 (also 200 keys)
    // overflows the remaining budget and degrades to Range (Geint + Leint).
    let int_rows: Vec<DataRow> = (1..=200_i64)
      .map(|i| vec![OwnedDatum::Int8(i), OwnedDatum::Int8(i * 5)])
      .collect();
    let sent = run(3001, SqlType::Int8, int_rows).await?;
    let cond = rf_find_selection(&sent[0].root).expect("selection present");
    assert_eq!(cond.len(), 3, "expected 1 InSet OR + 2 Range bounds");
    assert_eq!(cond[0].sig, ScalarFuncSig::LogicalOr as i32);
    assert_eq!(cond[1].sig, ScalarFuncSig::Geint as i32);
    assert_eq!(cond[2].sig, ScalarFuncSig::Leint as i32);

    // Date col1 cannot degrade to Range when budget is exhausted: keep col0 InSet only.
    let date_rows: Vec<DataRow> = (1..=200_i32)
      .map(|i| vec![OwnedDatum::Int8(i64::from(i)), OwnedDatum::Date(100 + i)])
      .collect();
    let sent = run(3002, SqlType::Date, date_rows).await?;
    let cond = rf_find_selection(&sent[0].root).expect("selection present");
    assert_eq!(cond.len(), 1, "Date must skip Range fallback");
    assert_eq!(cond[0].sig, ScalarFuncSig::LogicalOr as i32);

    // Wide span (> 1024) on col1 skips Range fallback: keep col0 InSet only.
    let wide_rows: Vec<DataRow> = (1..=200_i64)
      .map(|i| vec![OwnedDatum::Int8(i), OwnedDatum::Int8(i * 100)])
      .collect();
    let sent = run(3001, SqlType::Int8, wide_rows).await?;
    let cond = rf_find_selection(&sent[0].root).expect("selection present");
    assert_eq!(cond.len(), 1, "wide span must skip Range fallback");
    assert_eq!(cond[0].sig, ScalarFuncSig::LogicalOr as i32);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
