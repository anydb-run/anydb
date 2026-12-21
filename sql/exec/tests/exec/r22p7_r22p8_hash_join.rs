//! Targeted tests for `r22p7` (probe-side `TiKvDagExec` `Selection` runtime
//! filter pushdown) and `r22p8` (synchronous pure-column `HashJoinExec` probe
//! fast path with direct integer hashing and buffered row emission).

use anydb_base::{AdaptiveWindow, next_key, strinc};
use anydb_copr::column_ref;
use anydb_kv::{
  CoprReq, DestroyReq, ExecNode, GetReq, KeyspaceCodec, KvClient, KvIdentity, KvResult, Route,
  ScanLockReq, ScanLockResp, ScanReq,
  rpc::{
    BufferGetReq, CheckSecondaryReq, CheckSecondaryResp, CheckTxnStatusReq, CheckTxnStatusResp,
    CommitReq, CommitResp, FlushReq, HeartbeatReq, KvTxnRpc, PessimisticReq, PessimisticResp,
    PrewriteReq, PrewriteResp, ResolveLockReq, RollbackReq,
  },
  storage_field_type,
};
use anydb_kv_proto::tipb::{Expr, ExprType, ScalarFuncSig};
use anydb_store::row_prefix;
use anydb_tuple::{decode_i64, encode_date_wire, encode_i64};

use super::*;

type RecordedRange = (Vec<u8>, Vec<u8>);
type RecordedRequestRangeLi = Vec<Vec<RecordedRange>>;

#[derive(Clone)]
pub(super) struct RecordingKvClient {
  inner: MockTiKvClient,
  pub(super) dag_li: Rc<RefCell<Vec<DagPlan>>>,
  pub(super) req_range_li: Rc<RefCell<RecordedRequestRangeLi>>,
}

impl RecordingKvClient {
  pub(super) fn new(inner: MockTiKvClient) -> Self {
    Self {
      inner,
      dag_li: Rc::new(RefCell::new(Vec::new())),
      req_range_li: Rc::new(RefCell::new(Vec::new())),
    }
  }
}

impl KvIdentity for RecordingKvClient {
  fn keyspace(&self) -> &KeyspaceCodec {
    self.inner.keyspace()
  }

  fn cluster_id(&self) -> u64 {
    self.inner.cluster_id()
  }
}

impl KvTxnRpc for RecordingKvClient {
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

impl KvClient for RecordingKvClient {
  async fn tso(&self) -> KvResult<u64> {
    self.inner.tso().await
  }

  async fn get(&self, req: GetReq) -> KvResult<Vec<Option<Vec<u8>>>> {
    self.inner.get(req).await
  }

  async fn scan(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
    self.inner.scan(req).await
  }

  async fn scan_reverse(&self, req: ScanReq) -> KvResult<Vec<(Vec<u8>, Vec<u8>)>> {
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
    self.req_range_li.borrow_mut().push(
      req
        .task_li
        .iter()
        .map(|task| (task.range.start.clone(), task.range.end.clone()))
        .collect(),
    );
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

pub(super) fn col_info(col_id: i64, sql_ty: SqlType) -> tipb::ColumnInfo {
  tipb::ColumnInfo {
    column_id: col_id,
    tp: storage_field_type(sql_ty).tp,
    pk_handle: col_id == 1,
    ..Default::default()
  }
}

pub(super) fn rec_ctx() -> ExecContext<PgDialect, NoSysView, RecordingKvClient> {
  ExecContext::new_in(TimeoutBudget::empty())
}

pub(super) fn rec_values(
  ty: Vec<SqlType>,
  row_li: Vec<DataRow>,
) -> Box<PhysExec<RecordingKvClient>> {
  Box::new(PhysExec::Values(ValuesExec::new(ty, row_li)))
}

async fn collect_rec(exec: &mut PhysExec<RecordingKvClient>) -> Result<Vec<DataRow>, Error> {
  let mut ctx = rec_ctx();
  let mut out = Vec::new();
  while let Some(chunk) = exec.next_chunk(&mut ctx).await? {
    out.extend(chunk.row_iter());
  }
  Ok(out)
}

fn sort_rows(rows: &mut [DataRow]) {
  rows.sort_by(|left, right| {
    for (a, b) in left.iter().zip(right) {
      let ord = cmp_datum(a, b);
      if ord != Ordering::Equal {
        return ord;
      }
    }
    left.len().cmp(&right.len())
  });
}

pub(super) fn probe_dag(
  client: RecordingKvClient,
  start_ts: u64,
  plan: DagPlan,
  out_ty: Vec<SqlType>,
) -> Box<PhysExec<RecordingKvClient>> {
  Box::new(PhysExec::Scan(Box::new(ScanExec::Dag(TiKvDagExec::new(
    client, plan, Vec::new(), Vec::new(), start_ts, out_ty,
  )))))
}

pub(super) fn find_selection_cond_li(node: &ExecNode) -> Option<&[Expr]> {
  match node {
    ExecNode::Selection { condition_li, .. } => Some(condition_li.as_slice()),
    ExecNode::Projection { child, .. }
    | ExecNode::Aggregation { child, .. }
    | ExecNode::TopN { child, .. }
    | ExecNode::Limit { child, .. } => find_selection_cond_li(child),
    ExecNode::TableScan { .. } | ExecNode::IndexScan { .. } => None,
  }
}

fn has_sig(expr: &Expr, target: ScalarFuncSig) -> bool {
  if expr.tp == ExprType::ScalarFunc as i32 && expr.sig == target as i32 {
    return true;
  }
  expr.child_li.iter().any(|child| has_sig(child, target))
}

#[test]
fn r22p7_selective_int_join_injects_in_and_range_filters() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let probe_rows: Vec<CoprRow> = (1..=100_i64)
      .map(|id| CoprRow::new(Vec::new(), vec![CoprValue::Int(id), CoprValue::Int(id * 10)]))
      .collect();
    cluster.seed_table(1024, probe_rows);
    let inner_client = MockTiKvClient::new(cluster.clone(), codec);
    let scan_plan = DagPlan::table_scan(
      1024,
      vec![col_info(1, SqlType::Int8), col_info(2, SqlType::Int8)],
    );

    // 1. Small build set -> balanced OR of Eqint.
    let client = RecordingKvClient::new(inner_client.clone());
    let dag_li = Rc::clone(&client.dag_li);
    let build = rec_values(
      vec![SqlType::Int8, SqlType::Int8],
      vec![int(&[5, 50]), int(&[42, 420]), int(&[99, 990])],
    );
    let probe = probe_dag(client, cluster.tso_one(), scan_plan.clone(), vec![SqlType::Int8; 2]);
    let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      build,
      probe,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8; 4],
    )));
    let mut rows = collect_rec(&mut join).await?;
    rows.sort_by_key(|row| match row[0] {
      OwnedDatum::Int8(val) => val,
      _ => -1,
    });
    assert_eq!(rows.len(), 3);
    {
      let sent = dag_li.borrow();
      assert_eq!(sent.len(), 1);
      let cond_li = find_selection_cond_li(&sent[0].root).expect("injected selection");
      assert_eq!(cond_li.len(), 1);
      assert!(has_sig(&cond_li[0], ScalarFuncSig::LogicalOr));
      assert!(has_sig(&cond_li[0], ScalarFuncSig::Eqint));
      let wire_byte: usize = cond_li.iter().map(Expr::encoded_len).sum();
      assert!(wire_byte <= 4 * 1024);
    }

    // 2. Single distinct build key -> single Eqint.
    let client = RecordingKvClient::new(inner_client.clone());
    let dag_li = Rc::clone(&client.dag_li);
    let build = rec_values(
      vec![SqlType::Int8],
      vec![int(&[77]), int(&[77])],
    );
    let probe = probe_dag(client, cluster.tso_one(), scan_plan.clone(), vec![SqlType::Int8; 2]);
    let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      build,
      probe,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Semi,
      vec![SqlType::Int8; 2],
    )));
    let rows = collect_rec(&mut join).await?;
    assert_eq!(rows, vec![int(&[77, 770])]);
    {
      let sent = dag_li.borrow();
      let cond_li = find_selection_cond_li(&sent[0].root).expect("injected eq selection");
      assert_eq!(cond_li.len(), 1);
      assert_eq!(cond_li[0].sig, ScalarFuncSig::Eqint as i32);
    }

    // 3. > 256 distinct build keys -> falls back to Geint + Leint Range.
    let client = RecordingKvClient::new(inner_client);
    let dag_li = Rc::clone(&client.dag_li);
    let build_rows: Vec<DataRow> = (1..=300_i64).map(|val| int(&[val])).collect();
    let build = rec_values(vec![SqlType::Int8], build_rows);
    let probe = probe_dag(client, cluster.tso_one(), scan_plan, vec![SqlType::Int8; 2]);
    let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      build,
      probe,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8; 3],
    )));
    let rows = collect_rec(&mut join).await?;
    assert_eq!(rows.len(), 100);
    let sent = dag_li.borrow();
    let cond_li = find_selection_cond_li(&sent[0].root).expect("injected range selection");
    assert_eq!(cond_li.len(), 2);
    assert!(has_sig(&cond_li[0], ScalarFuncSig::Geint));
    assert!(has_sig(&cond_li[1], ScalarFuncSig::Leint));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r22p7_date_key_and_outer_anti_semantics() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    let probe_rows: Vec<CoprRow> = [100_i32, 200, 300]
      .into_iter()
      .map(|day| CoprRow::new(Vec::new(), vec![CoprValue::Int(encode_date_wire(day))]))
      .collect();
    cluster.seed_table(1025, probe_rows);
    let inner_client = MockTiKvClient::new(cluster.clone(), codec);
    let date_plan = DagPlan::table_scan(1025, vec![col_info(1, SqlType::Date)]);

    // Date equi-join pushes encoded date wire value cleanly.
    let client = RecordingKvClient::new(inner_client.clone());
    let dag_li = Rc::clone(&client.dag_li);
    let build = rec_values(vec![SqlType::Date], vec![vec![OwnedDatum::Date(200)]]);
    let probe = probe_dag(client, cluster.tso_one(), date_plan, vec![SqlType::Date]);
    let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      build,
      probe,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Date, SqlType::Date],
    )));
    let rows = collect_rec(&mut join).await?;
    assert_eq!(rows, vec![vec![OwnedDatum::Date(200), OwnedDatum::Date(200)]]);
    assert!(find_selection_cond_li(&dag_li.borrow()[0].root).is_some());

    // Preserved outer join sides and anti joins NEVER inject a probe filter.
    cluster.seed_table(
      1026,
      vec![
        CoprRow::new(Vec::new(), vec![CoprValue::Int(1)]),
        CoprRow::new(Vec::new(), vec![CoprValue::Int(2)]),
        CoprRow::new(Vec::new(), vec![CoprValue::Int(3)]),
      ],
    );
    let int_plan = DagPlan::table_scan(1026, vec![col_info(1, SqlType::Int8)]);
    for (kind, build_rows, out_width, expected_len) in [
      (JoinKind::Left, vec![int(&[2])], 2, 3),
      (JoinKind::Full, vec![int(&[2]), int(&[9])], 2, 4),
      (JoinKind::Anti, vec![int(&[2])], 1, 2),
      (JoinKind::AntiNullAware, vec![int(&[2])], 1, 2),
      (
        JoinKind::AntiNullAware,
        vec![int(&[2]), vec![OwnedDatum::Null]],
        1,
        0,
      ),
    ] {
      let client = RecordingKvClient::new(inner_client.clone());
      let dag_li = Rc::clone(&client.dag_li);
      let build = rec_values(vec![SqlType::Int8], build_rows);
      let probe = probe_dag(
        client,
        cluster.tso_one(),
        int_plan.clone(),
        vec![SqlType::Int8],
      );
      let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
        build,
        probe,
        vec![ScalarExpr::Col(0)],
        vec![ScalarExpr::Col(0)],
        kind,
        vec![SqlType::Int8; out_width],
      )));
      let rows = collect_rec(&mut join).await?;
      assert_eq!(rows.len(), expected_len, "kind={kind:?}");
      assert!(
        find_selection_cond_li(&dag_li.borrow()[0].root).is_none(),
        "kind={kind:?} must never push runtime filter to probe side"
      );
    }

    // Right join pushes filter AND still preserves unmatched build rows.
    let client = RecordingKvClient::new(inner_client.clone());
    let dag_li = Rc::clone(&client.dag_li);
    let build = rec_values(
      vec![SqlType::Int8],
      vec![int(&[2]), int(&[9]), vec![OwnedDatum::Null]],
    );
    let probe = probe_dag(client, cluster.tso_one(), int_plan.clone(), vec![SqlType::Int8]);
    let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      build,
      probe,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Right,
      vec![SqlType::Int8; 2],
    )));
    let rows = collect_rec(&mut join).await?;
    assert_eq!(rows.len(), 3);
    assert!(find_selection_cond_li(&dag_li.borrow()[0].root).is_some());

    // All-NULL build side emits AlwaysFalse; Right still emits unmatched NULL build row.
    let client = RecordingKvClient::new(inner_client.clone());
    let dag_li = Rc::clone(&client.dag_li);
    let build = rec_values(vec![SqlType::Int8], vec![vec![OwnedDatum::Null]]);
    let probe = probe_dag(client, cluster.tso_one(), int_plan.clone(), vec![SqlType::Int8]);
    let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      build,
      probe,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Right,
      vec![SqlType::Int8; 2],
    )));
    let rows = collect_rec(&mut join).await?;
    assert_eq!(rows, vec![vec![OwnedDatum::Null, OwnedDatum::Null]]);
    {
      let sent = dag_li.borrow();
      let cond_li = find_selection_cond_li(&sent[0].root).expect("always-false");
      assert_eq!(cond_li[0].sig, ScalarFuncSig::Eqint as i32);
    }

    // Unsafe type (Text) and Limit-capped probe DAG refuse injection.
    let client = RecordingKvClient::new(inner_client.clone());
    let dag_li = Rc::clone(&client.dag_li);
    let limited_plan = int_plan.clone().with_limit(2, Vec::new());
    let build = rec_values(vec![SqlType::Int8], vec![int(&[3])]);
    let probe = probe_dag(client, cluster.tso_one(), limited_plan, vec![SqlType::Int8]);
    let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      build,
      probe,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8; 2],
    )));
    assert!(collect_rec(&mut join).await?.is_empty());
    assert!(find_selection_cond_li(&dag_li.borrow()[0].root).is_none());

    // Projection wrapping scan maps probe_col through ColumnRef into Selection below Projection.
    cluster.seed_table(
      1027,
      vec![
        CoprRow::new(Vec::new(), vec![CoprValue::Int(10), CoprValue::Int(1)]),
        CoprRow::new(Vec::new(), vec![CoprValue::Int(20), CoprValue::Int(2)]),
      ],
    );
    let proj_plan = DagPlan::table_scan(
      1027,
      vec![col_info(1, SqlType::Int8), col_info(2, SqlType::Int8)],
    )
    .with_projection(vec![column_ref(1, SqlType::Int8)]);
    let client = RecordingKvClient::new(inner_client);
    let dag_li = Rc::clone(&client.dag_li);
    let build = rec_values(vec![SqlType::Int8], vec![int(&[2])]);
    let probe = probe_dag(client, cluster.tso_one(), proj_plan, vec![SqlType::Int8]);
    let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      build,
      probe,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8; 2],
    )));
    let rows = collect_rec(&mut join).await?;
    assert_eq!(rows, vec![int(&[2, 2])]);
    let sent = dag_li.borrow();
    assert!(matches!(sent[0].root, ExecNode::Projection { .. }));
    let cond_li = find_selection_cond_li(&sent[0].root).expect("selection below projection");
    assert_eq!(cond_li.len(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r22p7_reset_clears_injected_runtime_filter() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    cluster.seed_table(
      1028,
      vec![
        CoprRow::new(Vec::new(), vec![CoprValue::Int(1)]),
        CoprRow::new(Vec::new(), vec![CoprValue::Int(2)]),
      ],
    );
    let client = RecordingKvClient::new(MockTiKvClient::new(cluster.clone(), codec));
    let dag_li = Rc::clone(&client.dag_li);
    let plan = DagPlan::table_scan(1028, vec![col_info(1, SqlType::Int8)]);
    let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      rec_values(vec![SqlType::Int8], vec![int(&[1])]),
      probe_dag(client, cluster.tso_one(), plan, vec![SqlType::Int8]),
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8; 2],
    )));
    let mut ctx = rec_ctx();
    let mut first = Vec::new();
    while let Some(chunk) = join.next_chunk(&mut ctx).await? {
      first.extend(chunk.row_iter());
    }
    assert_eq!(first, vec![int(&[1, 1])]);
    if let PhysExec::HashJoin(hj) = &mut join {
      hj.reset()?;
    }
    let mut second = Vec::new();
    while let Some(chunk) = join.next_chunk(&mut ctx).await? {
      second.extend(chunk.row_iter());
    }
    assert_eq!(second, vec![int(&[1, 1])]);
    let sent = dag_li.borrow();
    assert_eq!(sent.len(), 2);
    // If reset failed to restore the saved root, the second plan would stack duplicate Selections.
    let c0 = find_selection_cond_li(&sent[0].root).expect("first selection");
    let c1 = find_selection_cond_li(&sent[1].root).expect("second selection");
    assert_eq!(c0.len(), c1.len());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r23p2_runtime_filter_row_and_span_gates() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let codec = cluster.codec("anydb")?;
    cluster.seed_table(1029, (1..=5_i64).map(|id| CoprRow::new(Vec::new(), vec![CoprValue::Int(id)])).collect());
    cluster.seed_table(1030, vec![CoprRow::new(Vec::new(), vec![CoprValue::Int(encode_date_wire(100))])]);
    let inner = MockTiKvClient::new(cluster.clone(), codec);
    let int_plan = DagPlan::table_scan(1029, vec![col_info(1, SqlType::Int8)]);
    let date_plan = DagPlan::table_scan(1030, vec![col_info(1, SqlType::Date)]);
    let run = |ty: SqlType, rows: Vec<DataRow>, plan: DagPlan| {
      let inner = inner.clone();
      let ts = cluster.tso_one();
      async move {
        let client = RecordingKvClient::new(inner);
        let dag_li = Rc::clone(&client.dag_li);
        let mut join = PhysExec::HashJoin(Box::new(HashJoinExec::new(
          rec_values(vec![ty], rows),
          probe_dag(client, ts, plan, vec![ty]),
          vec![ScalarExpr::Col(0)],
          vec![ScalarExpr::Col(0)],
          JoinKind::Inner,
          vec![ty, ty],
        )));
        let out = collect_rec(&mut join).await?;
        let sent = dag_li.borrow().clone();
        Ok::<_, Error>((out, sent))
      }
    };
    // Build side above the bounded 64K-row gate skips runtime filter extraction.
    let (out, sent) = run(SqlType::Int8, vec![int(&[99]); 65_537], int_plan.clone()).await?;
    assert!(out.is_empty());
    assert!(find_selection_cond_li(&sent[0].root).is_none());
    // Wide spans with distinct > 256 still push Range after dropping the 1024 cap.
    let wide: Vec<DataRow> = (1..=257_i64).map(|i| int(&[i * 5_000])).collect();
    let (_, sent) = run(SqlType::Int8, wide, int_plan.clone()).await?;
    let cond = find_selection_cond_li(&sent[0].root).expect("wide range");
    assert!(cond.len() == 2 && has_sig(&cond[0], ScalarFuncSig::Geint) && has_sig(&cond[1], ScalarFuncSig::Leint));
    let span_1025: Vec<DataRow> = (0..256_i64).chain([1025]).map(|v| int(&[v])).collect();
    let (_, sent) = run(SqlType::Int8, span_1025, int_plan.clone()).await?;
    let cond = find_selection_cond_li(&sent[0].root).expect("1025-wide range");
    assert!(cond.len() == 2 && has_sig(&cond[0], ScalarFuncSig::Geint) && has_sig(&cond[1], ScalarFuncSig::Leint));
    // Distinct > 256 with integer span <= 1024 emits Range.
    let span_1024: Vec<DataRow> = (0..256_i64).chain([1024]).map(|v| int(&[v])).collect();
    let (_, sent) = run(SqlType::Int8, span_1024, int_plan.clone()).await?;
    let cond = find_selection_cond_li(&sent[0].root).expect("compact range");
    assert!(cond.len() == 2 && has_sig(&cond[0], ScalarFuncSig::Geint) && has_sig(&cond[1], ScalarFuncSig::Leint));
    // Distinct keys within RUNTIME_FILTER_MAX_BYTE (16 KiB) emit exact InSet.
    let inset_57: Vec<DataRow> = (1..=57_i64).map(|v| int(&[v])).collect();
    let (_, sent) = run(SqlType::Int8, inset_57, int_plan.clone()).await?;
    let cond = find_selection_cond_li(&sent[0].root).expect("57-key inset");
    assert!(cond.len() == 1 && has_sig(&cond[0], ScalarFuncSig::LogicalOr));
    let inset_64: Vec<DataRow> = (1..=64_i64).map(|v| int(&[v])).collect();
    let (_, sent) = run(SqlType::Int8, inset_64, int_plan.clone()).await?;
    let cond = find_selection_cond_li(&sent[0].root).expect("64-key inset");
    assert!(cond.len() == 1 && has_sig(&cond[0], ScalarFuncSig::LogicalOr));
    let inset_200: Vec<DataRow> = (1..=200_i64).map(|v| int(&[v])).collect();
    let (_, sent) = run(SqlType::Int8, inset_200, int_plan).await?;
    let cond = find_selection_cond_li(&sent[0].root).expect("200-key inset");
    assert!(cond.len() == 1 && has_sig(&cond[0], ScalarFuncSig::LogicalOr));
    // Bit-packed Date with distinct beyond the exact-set card skips Range injection.
    let dates: Vec<DataRow> = (100..=356_i32).map(|d| vec![OwnedDatum::Date(d)]).collect();
    assert!(find_selection_cond_li(&run(SqlType::Date, dates, date_plan).await?.1[0].root).is_none());
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn r22p8_sync_col_probe_matches_fallback_across_shapes() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    // 1. Single-column exact integer (including values above 2^53, duplicates, NULLs).
    let big_a = (1_i64 << 53) + 1;
    let big_b = (1_i64 << 53) + 2;
    let build_rows = vec![
      int(&[big_a, 10]),
      int(&[big_a, 11]),
      int(&[5, 20]),
      vec![OwnedDatum::Null, OwnedDatum::Int8(30)],
    ];
    let probe_rows = vec![
      int(&[big_a, 1]),
      int(&[big_b, 2]),
      int(&[5, 3]),
      int(&[5, 4]),
      vec![OwnedDatum::Null, OwnedDatum::Int8(5)],
    ];
    for kind in [
      JoinKind::Inner,
      JoinKind::Left,
      JoinKind::Right,
      JoinKind::Full,
      JoinKind::Semi,
      JoinKind::Anti,
    ] {
      let width = if matches!(kind, JoinKind::Semi | JoinKind::Anti) {
        2
      } else {
        4
      };
      let mut fast = PhysExec::HashJoin(Box::new(HashJoinExec::new(
        value_exec(vec![SqlType::Int8, SqlType::Int8], build_rows.clone()),
        value_exec(vec![SqlType::Int8, SqlType::Int8], probe_rows.clone()),
        vec![ScalarExpr::Col(0)],
        vec![ScalarExpr::Col(0)],
        kind,
        vec![SqlType::Int8; width],
      )));
      // Attaching a trivial `ALWAYS true` residual routes through the async fallback path.
      let mut fallback = PhysExec::HashJoin(Box::new(
        HashJoinExec::new(
          value_exec(vec![SqlType::Int8, SqlType::Int8], build_rows.clone()),
          value_exec(vec![SqlType::Int8, SqlType::Int8], probe_rows.clone()),
          vec![ScalarExpr::Col(0)],
          vec![ScalarExpr::Col(0)],
          kind,
          vec![SqlType::Int8; width],
        )
        .with_residual(Predicate::always(true)),
      ));
      let mut fast_rows = collect(&mut fast).await?;
      let mut fallback_rows = collect(&mut fallback).await?;
      sort_rows(&mut fast_rows);
      sort_rows(&mut fallback_rows);
      assert_eq!(fast_rows, fallback_rows, "single-int mismatch for {kind:?}");
    }

    // 2. Multi-column pure-column equi-join (Int8 + Text) with build projection.
    let mc_ty = vec![SqlType::Int8, SqlType::Text, SqlType::Int8];
    let mc_build = vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Text("a".into()), OwnedDatum::Int8(100)],
      vec![OwnedDatum::Int8(1), OwnedDatum::Text("a".into()), OwnedDatum::Int8(101)],
      vec![OwnedDatum::Int8(1), OwnedDatum::Text("b".into()), OwnedDatum::Int8(102)],
      vec![OwnedDatum::Int8(2), OwnedDatum::Null, OwnedDatum::Int8(103)],
    ];
    let mc_probe = vec![
      vec![OwnedDatum::Int8(1), OwnedDatum::Text("a".into()), OwnedDatum::Int8(10)],
      vec![OwnedDatum::Int8(1), OwnedDatum::Text("c".into()), OwnedDatum::Int8(20)],
      vec![OwnedDatum::Int8(2), OwnedDatum::Null, OwnedDatum::Int8(30)],
    ];
    let out_ty = vec![
      SqlType::Int8,
      SqlType::Text,
      SqlType::Int8,
      SqlType::Int8,
      SqlType::Text,
      SqlType::Int8,
    ];
    let mut fast = PhysExec::HashJoin(Box::new(
      HashJoinExec::new(
        value_exec(mc_ty.clone(), mc_build.clone()),
        value_exec(mc_ty.clone(), mc_probe.clone()),
        vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
        vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
        JoinKind::Full,
        out_ty.clone(),
      )
      .with_build_output_col_li(vec![2]),
    ));
    let mut fallback = PhysExec::HashJoin(Box::new(
      HashJoinExec::new(
        value_exec(mc_ty.clone(), mc_build),
        value_exec(mc_ty, mc_probe),
        vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
        vec![ScalarExpr::Col(0), ScalarExpr::Col(1)],
        JoinKind::Full,
        out_ty,
      )
      .with_build_output_col_li(vec![2])
      .with_residual(Predicate::always(true)),
    ));
    let mut fast_rows = collect(&mut fast).await?;
    let mut fallback_rows = collect(&mut fallback).await?;
    sort_rows(&mut fast_rows);
    sort_rows(&mut fallback_rows);
    assert_eq!(fast_rows, fallback_rows);

    // 3. Sparse-selection probe batch via FilterExec matches fallback identically.
    let sparse_probe_fast = Box::new(PhysExec::Filter(FilterExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Int8], probe_rows.clone()),
      Predicate::Ne(ScalarExpr::Col(0), ScalarExpr::Const(OwnedDatum::Int8(big_b))),
      vec![SqlType::Int8, SqlType::Int8],
    )));
    let sparse_probe_fb = Box::new(PhysExec::Filter(FilterExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Int8], probe_rows),
      Predicate::Ne(ScalarExpr::Col(0), ScalarExpr::Const(OwnedDatum::Int8(big_b))),
      vec![SqlType::Int8, SqlType::Int8],
    )));
    let mut fast = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      value_exec(vec![SqlType::Int8, SqlType::Int8], build_rows.clone()),
      sparse_probe_fast,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Left,
      vec![SqlType::Int8; 4],
    )));
    let mut fallback = PhysExec::HashJoin(Box::new(
      HashJoinExec::new(
        value_exec(vec![SqlType::Int8, SqlType::Int8], build_rows),
        sparse_probe_fb,
        vec![ScalarExpr::Col(0)],
        vec![ScalarExpr::Col(0)],
        JoinKind::Left,
        vec![SqlType::Int8; 4],
      )
      .with_residual(Predicate::always(true)),
    ));
    let mut fast_rows = collect(&mut fast).await?;
    let mut fallback_rows = collect(&mut fallback).await?;
    sort_rows(&mut fast_rows);
    sort_rows(&mut fallback_rows);
    assert_eq!(fast_rows, fallback_rows);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

include!("r22p7_r22p8_hash_join_agg_rf.rs");
