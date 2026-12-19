//! Streaming, batching and work_mem-metering regressions of r4d2b1.
//!
//! Every scenario pins one acceptance item: the batched drain of formerly
//! unbounded operators, work_mem fail-fast while collecting, and the bounded
//! streaming probe of `IN` / row-`IN` subqueries.

use core::{cell::RefCell, mem::size_of};
use std::{error, rc::Rc};

use anydb_base::{
  ColId, DatabaseId, OrgId, OwnedDatum, RoleId, SchemaId, SqlType, TableId, TierPolicy,
  TimeoutBudget,
};
use anydb_catalog::{ColumnMeta, FIRST_USER_OID, ReplicaIdentity, TableMeta};
use anydb_exec::{
  DEFAULT_CHUNK_ROW_CNT, DataRow, Error as ExecError, ExecContext, HashJoinExec, InsertCfg,
  InsertExec, JoinKind, LateralJoinCfg, LateralJoinExec, MergeJoinExec, OuterRowCell, PhysExec,
  PointGetExec, Result as ExecResult, ReturningSpec, ScalarExpr, ScanExec, SequenceExec,
  SequenceMeta, SequenceState, SubqueryCell, SubqueryExec, SubqueryPlan, TableFuncExec, ValuesExec,
};
use anydb_index::Handle;
use anydb_kv::{KvClient, TiKvClient};
use anydb_kv_mock::{MockCluster, MockTiKvClient};
use anydb_plan::{SequenceCall, SequenceCallKind, SubqueryKind, TableFunc};
use anydb_sql_dialect::{NoSysView, PgDialect};
use anydb_store::{SqlTxn, SqlTxnCfg, TableStore};
use hio::{MockRuntime, sync::Mutex};

use crate::support::{BaseHost, pull};

type TestResult = Result<(), Box<dyn error::Error>>;

fn int(value: i64) -> OwnedDatum {
  OwnedDatum::Int8(value)
}

fn text(value: &str) -> OwnedDatum {
  OwnedDatum::Text(value.into())
}

fn values<B: KvClient>(ty: Vec<SqlType>, row_li: Vec<DataRow>) -> Box<PhysExec<B>> {
  Box::new(PhysExec::Values(ValuesExec::new(ty, row_li)))
}

fn meta_with(mut extra_li: Vec<ColumnMeta>) -> TableMeta {
  let mut column_li = vec![
    ColumnMeta::new(ColId::new(1), "id", SqlType::Int8),
    ColumnMeta::new(ColId::new(2), "name", SqlType::Text),
    ColumnMeta::new(ColId::new(3), "seq", SqlType::Int8),
  ];
  column_li.append(&mut extra_li);
  TableMeta {
    org_id: OrgId::new(1),
    db_id: DatabaseId::new(2),
    schema_id: SchemaId::new(3),
    table_id: TableId::new(4),
    name: "t".into(),
    pg_oid: FIRST_USER_OID,
    phys_table_id: 1024,
    scope_id: None,
    temporary: false,
    unlogged: false,
    replica_identity: ReplicaIdentity::Default,
    replica_identity_index_id: None,
    relallfrozen: 0,
    table_version: 1,
    identity_col: None,
    column_li,
    constraint_li: Vec::new(),
    foreign_key_li: Vec::new(),
    index_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    rls: false,
    force_rls: false,
    owner: RoleId::new(1),
  }
}

async fn begin(cluster: &MockCluster) -> Result<SqlTxn<MockTiKvClient>, Box<dyn error::Error>> {
  let codec = cluster.codec("anydb")?;
  Ok(
    SqlTxn::begin(
      MockTiKvClient::new(cluster.clone(), codec),
      SqlTxnCfg::new(),
    )
    .await?,
  )
}

/// Drains one operator, returning the rows and the per-pull batch sizes.
async fn drain<B: KvClient>(
  exec: &mut PhysExec<B>,
  ctx: &mut ExecContext<PgDialect, NoSysView, B>,
) -> ExecResult<(Vec<DataRow>, Vec<usize>)> {
  let mut row_li = Vec::new();
  let mut batch_size_li = Vec::new();
  while let Some(chunk) = pull(exec, ctx).await? {
    let rows = chunk.row_iter().collect::<Vec<_>>();
    batch_size_li.push(rows.len());
    row_li.extend(rows);
  }
  Ok((row_li, batch_size_li))
}

fn assert_bounded(batch_size_li: &[usize], total: usize) {
  assert_eq!(batch_size_li.iter().sum::<usize>(), total, "total rows");
  assert!(
    batch_size_li
      .iter()
      .all(|size| *size <= DEFAULT_CHUNK_ROW_CNT),
    "every batch stays bounded: {batch_size_li:?}"
  );
  assert!(batch_size_li.len() > 1, "the drain spans several batches");
}

#[test]
fn insert_returning_drains_in_batches() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster).await?));
    let meta = meta_with(Vec::new());
    let cfg = InsertCfg {
      col_li: vec![ColId::new(1), ColId::new(2)],
      table_col_li: vec![ColId::new(1), ColId::new(2), ColId::new(3)],
      pk_col_li: vec![ColId::new(1)],
      out_ty: vec![SqlType::Int8],
      where_pred: None,
    };
    let row_cnt = 2_500i64;
    let input = values(
      vec![SqlType::Int8, SqlType::Text],
      (0..row_cnt).map(|id| vec![int(id), text("a")]).collect(),
    );
    let returning = ReturningSpec {
      item_li: vec![ScalarExpr::Col(0)],
      old_new: false,
      returning_into_li: Vec::new(),
      sys_col_li: Vec::new(),
    };
    let mut exec = InsertExec::new(
      TableStore::new(meta.clone(), ColId::new(1))?,
      Rc::clone(&txn),
      input,
      cfg,
    )?
    .with_returning(returning);
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
    let mut host = BaseHost::new(meta);
    let mut batch_size_li = Vec::new();
    let mut total = 0usize;
    while let Some(chunk) = exec.next_chunk_with_host(&mut ctx, &mut host).await? {
      let size = chunk.row_len();
      batch_size_li.push(size);
      total = total.saturating_add(size);
    }
    assert_bounded(&batch_size_li, usize::try_from(row_cnt).unwrap_or(0));
    assert_eq!(exec.inserted_cnt(), usize::try_from(row_cnt).unwrap_or(0));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn generate_series_drains_in_bounded_batches() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let spec = table_func_spec();
    let mut exec = PhysExec::TableFunc(Box::new(spec));
    let mut ctx = ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty());
    let (row_li, batch_size_li) = drain(&mut exec, &mut ctx).await?;
    let total = 2_500usize;
    assert_bounded(&batch_size_li, total);
    assert_eq!(row_li.first(), Some(&vec![int(1)]));
    assert_eq!(
      row_li.last(),
      Some(&vec![int(i64::try_from(total).unwrap_or(0))])
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

fn table_func_spec() -> anydb_exec::TableFuncExec {
  let arg_li = vec![ScalarExpr::Const(int(1)), ScalarExpr::Const(int(2_500))];
  let spec = anydb_exec::TableFuncSpec {
    func: TableFunc::GenerateSeries,
    arg_li,
    col_def_li: Vec::new(),
    ordinality: false,
    col_len: 1,
    out_ty: vec![SqlType::Int8],
    ext_name: None,
    sql_srf_row_li: None,
  };
  TableFuncExec::new(spec)
}

#[test]
fn hash_join_unmatched_build_tail_streams_in_batches() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let build_row_cnt = 2_500i64;
    let build = values(
      vec![SqlType::Int8],
      (0..build_row_cnt).map(|value| vec![int(value)]).collect(),
    );
    let probe = values(vec![SqlType::Int8], vec![vec![int(0)]]);
    let mut exec = PhysExec::HashJoin(Box::new(HashJoinExec::new(
      build,
      probe,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Right,
      vec![SqlType::Int8, SqlType::Int8],
    )));
    let mut ctx = ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty());
    let (row_li, batch_size_li) = drain(&mut exec, &mut ctx).await?;
    // The probed pair joins once; every other build row reaches the
    // unmatched tail.
    assert_bounded(&batch_size_li, usize::try_from(build_row_cnt).unwrap_or(0));
    let null_probe_cnt = row_li
      .iter()
      .filter(|row| row.first().is_some_and(OwnedDatum::is_null))
      .count();
    assert_eq!(
      null_probe_cnt,
      usize::try_from(build_row_cnt - 1).unwrap_or(0),
      "each unmatched build row pads NULL probe columns"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn point_get_drains_in_batches() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster).await?));
    let meta = meta_with(Vec::new());
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    let row_cnt = 2_500i64;
    {
      let mut guard = txn.lock().await;
      for id in 0..row_cnt {
        store.insert(&mut guard, &Handle::Int(id), &[(ColId::new(1), int(id))])?;
      }
    }
    let projection = vec![ColId::new(1)];
    let handle_li = (0..row_cnt).map(Handle::Int).collect();
    let exec_store = TableStore::new(meta.clone(), ColId::new(1))?;
    let mut exec = PhysExec::<MockTiKvClient>::Scan(Box::new(ScanExec::Point(PointGetExec::new(
      exec_store,
      Rc::clone(&txn),
      handle_li,
      projection.clone(),
      vec![SqlType::Int8],
    ))));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
    let (row_li, batch_size_li) = drain(&mut exec, &mut ctx).await?;
    assert_bounded(&batch_size_li, usize::try_from(row_cnt).unwrap_or(0));
    assert_eq!(row_li.first(), Some(&vec![int(0)]));
    assert_eq!(row_li.last(), Some(&vec![int(row_cnt - 1)]));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn merge_join_charges_work_mem_while_collecting() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    // Wide text payloads make the real row weight far exceed the old
    // `rows * width * 24` estimate, so collection must fail fast instead of
    // materializing the side first.
    let row_cnt = 30usize;
    let wide = OwnedDatum::Text("y".repeat(100).into());
    let left = values(
      vec![SqlType::Int8, SqlType::Text],
      (0..row_cnt as i64)
        .map(|value| vec![int(value), wide.clone()])
        .collect(),
    );
    let right = values(vec![SqlType::Int8], vec![vec![int(0)]]);
    let mut exec = PhysExec::MergeJoin(Box::new(MergeJoinExec::new(
      left,
      right,
      vec![ScalarExpr::Col(0)],
      vec![ScalarExpr::Col(0)],
      JoinKind::Inner,
      vec![SqlType::Int8, SqlType::Text, SqlType::Int8],
    )));
    // The old estimate ignores the payload heap entirely and still fits.
    let old_estimate = row_cnt
      .saturating_mul(2)
      .saturating_mul(size_of::<OwnedDatum>());
    let mut ctx = ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty())
      .with_work_mem(old_estimate.saturating_add(1));
    let err = exec.next_chunk(&mut ctx).await.expect_err("over budget");
    assert!(
      matches!(err, ExecError::WorkMemExceeded),
      "collection charges real rows: {err:?}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn lateral_join_streams_left_rows_in_batches() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let left_cnt = 2_500i64;
    let left = values(
      vec![SqlType::Int8],
      (0..left_cnt).map(|value| vec![int(value)]).collect(),
    );
    let right = values(vec![SqlType::Int8], vec![vec![int(7)]]);
    let mut exec = PhysExec::LateralJoin(Box::new(LateralJoinExec::new(
      left,
      right,
      None,
      OuterRowCell::default(),
      LateralJoinCfg {
        kind: JoinKind::Inner,
        out_ty: vec![SqlType::Int8, SqlType::Int8],
        right_width: 1,
      },
    )));
    let mut ctx = ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty());
    let (row_li, batch_size_li) = drain(&mut exec, &mut ctx).await?;
    assert_bounded(&batch_size_li, usize::try_from(left_cnt).unwrap_or(0));
    assert_eq!(row_li.first(), Some(&vec![int(0), int(7)]));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

/// One pre-bound `IN` subquery whose candidate rows come from `candidate_li`.
fn in_plan(left: i64, candidate_li: Vec<DataRow>, index: usize) -> SubqueryPlan<TiKvClient> {
  SubqueryPlan {
    kind: SubqueryKind::In,
    left_li: vec![ScalarExpr::Const(int(left))],
    elem_ty: SqlType::Unknown,
    child: values(vec![SqlType::Int8], candidate_li),
    index,
  }
}

/// Pulls the subquery pre-pass once and reads every published slot.
async fn subquery_slot_li<B: KvClient>(
  plan_li: Vec<SubqueryPlan<B>>,
  ctx: &mut ExecContext<PgDialect, NoSysView, B>,
) -> ExecResult<Vec<OwnedDatum>> {
  let shared = SubqueryCell::default();
  let mut exec = PhysExec::Subquery(Box::new(SubqueryExec::new(
    values(vec![SqlType::Int8], vec![vec![int(0)]]),
    plan_li,
    Rc::clone(&shared),
    vec![SqlType::Int8],
  )));
  let _ = drain(&mut exec, ctx).await?;
  Ok(shared.borrow().clone())
}

#[test]
fn subquery_in_probe_stays_three_valued_over_streamed_rows() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut ctx = ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty());
    // `10 IN (1, NULL, 10)` short-circuits on the first equal row.
    let hit = in_plan(10, vec![vec![int(1)], vec![int(10)], vec![int(11)]], 0);
    // `10 IN (1, NULL)` keeps UNKNOWN because a NULL candidate exists.
    let unknown = in_plan(10, vec![vec![int(1)], vec![OwnedDatum::Null]], 1);
    // `NULL IN ()` is FALSE: an empty candidate set never turns UNKNOWN.
    let empty = in_plan(0, Vec::new(), 2);
    let slot_li = subquery_slot_li(vec![hit, unknown, empty], &mut ctx).await?;
    assert_eq!(slot_li[0], OwnedDatum::Bool(true));
    assert_eq!(slot_li[1], OwnedDatum::Null);
    assert_eq!(slot_li[2], OwnedDatum::Bool(false));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn subquery_in_miss_scans_a_large_set_without_materializing_it() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    // 2 500 candidate rows against a 64-byte budget: the streaming probe must
    // answer `FALSE` without charging or retaining any candidate row.
    let candidate_li = (0..2_500i64).map(|value| vec![int(value)]).collect();
    let plan = in_plan(9_999, candidate_li, 0);
    let mut ctx =
      ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty()).with_work_mem(64);
    let slot_li = subquery_slot_li(vec![plan], &mut ctx).await?;
    assert_eq!(slot_li[0], OwnedDatum::Bool(false));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn subquery_in_stops_at_the_first_true_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    // The candidate side is a sequence projection over a 2 500-row point-get
    // scan and the probe equals the first emitted row, so the streaming probe
    // stops inside the first scanned batch. A follow-up statement then
    // continues from a watermark far below the full-drain one, proving the
    // scan stopped early.
    let row_cnt = 2_500i64;
    let full_drain = 10 + 5 * row_cnt;
    let cluster = MockCluster::new();
    let txn = Rc::new(Mutex::new(begin(&cluster).await?));
    let meta = meta_with(Vec::new());
    let store = TableStore::new(meta.clone(), ColId::new(1))?;
    {
      let mut guard = txn.lock().await;
      for id in 0..row_cnt {
        store.insert(&mut guard, &Handle::Int(id), &[(ColId::new(1), int(id))])?;
      }
    }
    let handle_li = (0..row_cnt).map(Handle::Int).collect();
    let scan = ScanExec::Point(PointGetExec::new(
      TableStore::new(meta.clone(), ColId::new(1))?,
      Rc::clone(&txn),
      handle_li,
      vec![ColId::new(1)],
      vec![SqlType::Int8],
    ));
    let state = Rc::new(RefCell::new(SequenceState::<MockTiKvClient>::new()));
    let seq_meta = SequenceMeta {
      start: 10,
      increment: 5,
      min_value: 10,
      max_value: 100_000,
      cycle: false,
    };
    let call_li = vec![SequenceCall {
      kind: SequenceCallKind::NextVal,
      name: String::from("s.x"),
    }];
    let child = SequenceExec::new(
      Box::new(PhysExec::<MockTiKvClient>::Scan(Box::new(scan))),
      vec![SqlType::Int8, SqlType::Int8],
      call_li.clone(),
    )?
    .with_state(Rc::clone(&state))
    .with_meta(seq_meta);
    let plan = SubqueryPlan {
      kind: SubqueryKind::In,
      left_li: vec![ScalarExpr::Const(int(0))],
      elem_ty: SqlType::Unknown,
      child: Box::new(PhysExec::Sequence(Box::new(child))),
      index: 0,
    };
    let mut ctx =
      ExecContext::<PgDialect, NoSysView, MockTiKvClient>::new_in(TimeoutBudget::empty());
    let slot_li = subquery_slot_li(vec![plan], &mut ctx).await?;
    assert_eq!(slot_li[0], OwnedDatum::Bool(true));

    let follow_up = SequenceExec::new(
      values(vec![SqlType::Int8], vec![vec![int(0)]]),
      vec![SqlType::Int8, SqlType::Int8],
      call_li,
    )?
    .with_state(Rc::clone(&state))
    .with_meta(seq_meta);
    let mut follow_up = PhysExec::<MockTiKvClient>::Sequence(Box::new(follow_up));
    let chunk = follow_up
      .next_chunk(&mut ctx)
      .await?
      .ok_or("follow-up value missing")?;
    let next_value = match chunk.row_iter().next() {
      Some(row) => match row.get(1) {
        Some(OwnedDatum::Int8(value)) => *value,
        _ => return Err("follow-up sequence must emit an integer".into()),
      },
      None => return Err("follow-up chunk is empty".into()),
    };
    assert!(
      next_value < full_drain,
      "the probe stopped early: next value {next_value}, full drain {full_drain}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn subquery_row_in_and_array_stream_their_verdicts() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut ctx = ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty());
    // `(1, 2) = ANY`: a NULL in the only possibly-equal row keeps UNKNOWN.
    let row_in_unknown = SubqueryPlan {
      kind: SubqueryKind::RowIn,
      left_li: vec![ScalarExpr::Const(int(1)), ScalarExpr::Const(int(2))],
      elem_ty: SqlType::Unknown,
      child: values(
        vec![SqlType::Int8, SqlType::Int8],
        vec![vec![int(1), OwnedDatum::Null], vec![int(3), int(4)]],
      ),
      index: 0,
    };
    // The matching tuple wins regardless of the earlier mismatching rows.
    let row_in_hit = SubqueryPlan {
      kind: SubqueryKind::RowIn,
      left_li: vec![ScalarExpr::Const(int(1)), ScalarExpr::Const(int(2))],
      elem_ty: SqlType::Unknown,
      child: values(
        vec![SqlType::Int8, SqlType::Int8],
        vec![vec![int(9), int(9)], vec![int(1), int(2)]],
      ),
      index: 1,
    };
    // `ARRAY(SELECT ..)` materializes the payload, here within the budget.
    let array_plan = SubqueryPlan {
      kind: SubqueryKind::Array,
      left_li: Vec::new(),
      elem_ty: SqlType::Int8,
      child: values(vec![SqlType::Int8], vec![vec![int(1)], vec![int(2)]]),
      index: 2,
    };
    let slot_li = subquery_slot_li(vec![row_in_unknown, row_in_hit, array_plan], &mut ctx).await?;
    assert_eq!(slot_li[0], OwnedDatum::Null);
    assert_eq!(slot_li[1], OwnedDatum::Bool(true));
    let OwnedDatum::Array(array) = &slot_li[2] else {
      return Err("array subquery must publish an array".into());
    };
    assert_eq!(array.as_ref().get_owned(0), Some(int(1)));
    assert_eq!(array.as_ref().get_owned(1), Some(int(2)));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn subquery_array_fails_fast_over_work_mem() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    // Wide text payloads make the real row weight exceed the budget long
    // before the element count does, so `ARRAY(SELECT ..)` must charge every
    // materialized row and fail fast instead of growing without bound.
    let wide = OwnedDatum::Text("y".repeat(100).into());
    let candidate_li = (0..30).map(|_| vec![wide.clone()]).collect();
    let plan = SubqueryPlan {
      kind: SubqueryKind::Array,
      left_li: Vec::new(),
      elem_ty: SqlType::Text,
      child: values(vec![SqlType::Text], candidate_li),
      index: 0,
    };
    let mut ctx =
      ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty()).with_work_mem(64);
    let mut exec = PhysExec::Subquery(Box::new(SubqueryExec::new(
      values(vec![SqlType::Int8], vec![vec![int(0)]]),
      vec![plan],
      SubqueryCell::default(),
      vec![SqlType::Int8],
    )));
    let err = exec.next_chunk(&mut ctx).await.expect_err("over budget");
    assert!(
      matches!(err, ExecError::WorkMemExceeded),
      "array collection charges real rows: {err:?}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn table_func_series_fails_fast_over_work_mem() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    // 2 500 bigint rows weigh far more than 1 KiB, so shaping must charge
    // every row and fail fast instead of retaining the whole series.
    let mut exec = PhysExec::TableFunc(Box::new(table_func_spec()));
    let mut ctx =
      ExecContext::<PgDialect, NoSysView>::new_in(TimeoutBudget::empty()).with_work_mem(1_024);
    let err = exec.next_chunk(&mut ctx).await.expect_err("over budget");
    assert!(
      matches!(err, ExecError::WorkMemExceeded),
      "series shaping charges real rows: {err:?}"
    );
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
