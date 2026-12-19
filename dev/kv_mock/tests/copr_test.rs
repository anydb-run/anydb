//! Unary coprocessor compilation, aggregation, paging and vector top-N.

use std::{error, rc::Rc, time::Instant};

use anydb_base::{SqlType, TimeoutBudget};
use anydb_copr::{column_ref, compile_expr_ir, order_by};
use anydb_expr::{
  BinaryOp, ColumnHint, EvalPolicy, ExprId, ExprIr, ExprNode, FuncId, SchemaHint, is_tikv_pushable,
};
use anydb_kv::{
  CoprBatch, CoprClient, CoprOpt, CoprReq, CoprRun, CoprTask, CoprValue, DagPlan, KvClient,
  KvError, REQ_TYPE_DAG, ReadMode, field_type, wider_sql_type,
};
use anydb_kv_mock::{CoprRow, MockCluster, MockTiKvClient};
use anydb_kv_proto::{
  coprocessor,
  tipb::{Expr, ExprType, ScalarFuncSig},
};
use anydb_tuple::{Error as TupleError, VectorFloat32};
use hio::MockRuntime;
use hipstr::LocalHipStr;
use prost::Message;

type TestResult = Result<(), Box<dyn error::Error>>;

/// Builds one test-local AVG aggregate expression.
fn avg_expr(child: Expr) -> Expr {
  Expr {
    tp: ExprType::Avg as i32,
    val: Vec::new(),
    child_li: vec![child],
    sig: 0,
    field_type: Some(field_type(SqlType::Float8)),
    rpn_arg_len: 0,
    has_distinct: false,
    order_by_li: Vec::new(),
    agg_func_mode: 0,
  }
}

/// Builds one test-local vector literal expression.
fn vector_expr(value_li: &[f32]) -> Result<Expr, KvError> {
  let vector = VectorFloat32::from_f32(value_li).map_err(|error| match error {
    TupleError::VectorNotFinite(_) => KvError::Coprocessor("vector element is not finite"),
    _ => KvError::Coprocessor("vector dimension is too large"),
  })?;
  let mut val = Vec::with_capacity(vector.encoded_len());
  vector.encode(&mut val);
  Ok(Expr {
    tp: ExprType::TiDbvectorFloat32 as i32,
    val,
    child_li: Vec::new(),
    sig: 0,
    field_type: Some(field_type(SqlType::Vector)),
    rpn_arg_len: 0,
    has_distinct: false,
    order_by_li: Vec::new(),
    agg_func_mode: 0,
  })
}

/// Builds one test-local vector distance expression.
fn vector_distance_expr(sig: ScalarFuncSig, left: Expr, right: Expr) -> Expr {
  Expr {
    tp: ExprType::ScalarFunc as i32,
    val: Vec::new(),
    child_li: vec![left, right],
    sig: sig as i32,
    field_type: Some(field_type(SqlType::Float8)),
    rpn_arg_len: 0,
    has_distinct: false,
    order_by_li: Vec::new(),
    agg_func_mode: 0,
  }
}

fn sample_row_li() -> Vec<CoprRow> {
  vec![
    CoprRow::new(
      b"r1".to_vec(),
      vec![
        CoprValue::Int(1),
        CoprValue::Text("a".into()),
        CoprValue::Vector(vec![1.0, 0.0]),
      ],
    ),
    CoprRow::new(
      b"r2".to_vec(),
      vec![
        CoprValue::Int(2),
        CoprValue::Text("a".into()),
        CoprValue::Vector(vec![0.0, 1.0]),
      ],
    ),
    CoprRow::new(
      b"r3".to_vec(),
      vec![
        CoprValue::Int(5),
        CoprValue::Text("b".into()),
        CoprValue::Vector(vec![3.0, 4.0]),
      ],
    ),
    CoprRow::new(
      b"r4".to_vec(),
      vec![
        CoprValue::Int(9),
        CoprValue::Text("b".into()),
        CoprValue::Vector(vec![10.0, 0.0]),
      ],
    ),
  ]
}

fn sample_client() -> Result<(MockCluster, MockTiKvClient), anydb_kv::KvError> {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb")?;
  cluster.seed_table(1024, sample_row_li());
  Ok((cluster.clone(), MockTiKvClient::new(cluster, codec)))
}

fn run<'a>(plan: &'a DagPlan, opt: CoprOpt) -> CoprRun<'a> {
  CoprRun {
    plan,
    begin: b"",
    end: b"",
    start_ts: 1,
    opt,
    out_field_li: plan.out_field_li(),
    budget: TimeoutBudget::empty(),
    now: Instant::now(),
  }
}

async fn drain_batch<B: KvClient + 'static>(
  copr: &CoprClient<B>,
  run: CoprRun<'_>,
) -> Result<CoprBatch, KvError> {
  let mut stream = copr.open_stream(run);
  let mut out: Option<CoprBatch> = None;
  while let Some(page) = stream
    .next_page(TimeoutBudget::empty(), Instant::now())
    .await?
  {
    match out.as_mut() {
      Some(acc) => {
        acc.region_cnt = acc.region_cnt.saturating_add(page.region_cnt);
        acc.paging_size = acc.paging_size.max(page.paging_size);
        acc.merge(page)?;
      }
      None => out = Some(page),
    }
  }
  Ok(out.unwrap_or_default())
}

#[test]
fn selection_projection_and_partial_aggregation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, client) = sample_client()?;
    let copr = CoprClient::new(client);
    let selection_li = [
      ExprNode::Column(0),
      ExprNode::Int8(2),
      ExprNode::Binary {
        op: BinaryOp::Gt,
        left: ExprId(0),
        right: ExprId(1),
      },
    ];
    let selection_hint = [ColumnHint::new(SqlType::Int8)];
    let selection_ir = ExprIr::from_node_li(&selection_li);
    let selection = compile_expr_ir(
      &selection_ir,
      ExprId(2),
      &SchemaHint::new(&selection_hint, &[]),
      EvalPolicy::PG,
    )?;
    let plan = DagPlan::table_scan(1024, Vec::new())
      .with_selection(vec![selection])
      .with_projection(vec![column_ref(0, SqlType::Int8)]);
    let batch = drain_batch(&copr, run(&plan, CoprOpt::new())).await?;
    let value_li: Vec<i64> = batch
      .row_li_iter()
      .filter_map(|row| row.col_li.first().and_then(CoprValue::as_i64))
      .collect();
    assert_eq!(value_li, vec![5, 9]);

    let agg_plan = DagPlan::table_scan(1024, Vec::new()).with_aggregation(
      vec![column_ref(1, SqlType::Text)],
      vec![avg_expr(column_ref(0, SqlType::Int8))],
      true,
    );
    let batch = drain_batch(&copr, run(&agg_plan, CoprOpt::new())).await?;
    assert_eq!(batch.row_cnt(), 2);
    for row in batch.row_li_iter() {
      // Group key plus the partial `(count, sum)` pair of AVG.
      assert_eq!(row.col_li.len(), 3);
      assert_eq!(row.col_li[1].as_i64(), Some(2));
    }
    Ok::<(), anydb_kv::KvError>(())
  })?;
  Ok(())
}

#[test]
fn partitioned_top_n_disables_paging() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (cluster, client) = sample_client()?;
    let copr = CoprClient::new(client);
    let plan = DagPlan::table_scan(1024, Vec::new()).with_top_n(
      vec![order_by(column_ref(0, SqlType::Int8), true)],
      1,
      vec![order_by(column_ref(1, SqlType::Text), false)],
    );
    let batch = drain_batch(&copr, run(&plan, CoprOpt::new())).await?;
    assert_eq!(batch.paging_size, 0);
    assert_eq!(batch.row_cnt(), 2);
    for row in batch.row_li_iter() {
      let value = row.col_li[0].as_i64();
      assert!(
        value == Some(9) || value == Some(2),
        "unexpected row {value:?}"
      );
    }
    let call_li = cluster.copr_call_li();
    assert_eq!(call_li.len(), 1);
    assert_eq!(call_li[0].paging_size, 0);
    Ok::<(), anydb_kv::KvError>(())
  })?;
  Ok(())
}

#[test]
fn cache_uses_single_region_and_store_batch_groups_by_store() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (cluster, client) = sample_client()?;
    let split = client.keyspace().pack_key(b"m");
    assert!(cluster.split_region(&split).is_some());
    let copr = CoprClient::new(client);
    let plan = DagPlan::table_scan(1024, Vec::new());
    let cache_opt = CoprOpt {
      is_cache_enabled: true,
      paging_size: 64,
      ..CoprOpt::new()
    };
    drain_batch(&copr, run(&plan, cache_opt)).await?;
    let cached = cluster.copr_call_li();
    assert_eq!(cached.len(), 2);
    assert!(cached.iter().all(|call| call.single_region));
    assert!(cached.iter().all(|call| call.is_cache_enabled));

    let (batch_cluster, batch_client) = sample_client()?;
    assert!(
      batch_cluster
        .split_region(&batch_client.keyspace().pack_key(b"m"))
        .is_some()
    );
    let range = batch_client.keyspace().pack_range(b"", b"");
    let task_li: Vec<CoprTask> = batch_client
      .route(&range.start, &range.end)
      .into_iter()
      .map(|route| CoprTask {
        region_id: route.region_id,
        store_id: route.store_id,
        range: coprocessor::KeyRange {
          start: route.start,
          end: route.end,
        },
      })
      .collect();
    batch_client
      .coprocessor(CoprReq {
        dag_data: Rc::from(plan.to_dag_request().encode_to_vec()),
        out_field_li: plan.out_field_li(),
        task_li,
        desc: false,
        start_ts: 1,
        paging_size: 0,
        is_cache_enabled: false,
        cache_if_match_version: 0,
        req_type: REQ_TYPE_DAG,
        single_region: false,
        single_page: false,
        read_mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: false,
        request_source: LocalHipStr::from("external"),
        budget: TimeoutBudget::empty(),
        now: Instant::now(),
      })
      .await?;
    let store_batch = batch_cluster.copr_call_li();
    assert_eq!(store_batch.len(), 1);
    assert!(!store_batch[0].single_region);
    assert_eq!(store_batch[0].task_cnt, 2);
    Ok::<(), anydb_kv::KvError>(())
  })?;
  Ok(())
}

#[test]
fn vector_distance_top_n_picks_the_nearest_row() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, client) = sample_client()?;
    let copr = CoprClient::new(client);
    let distance = vector_distance_expr(
      ScalarFuncSig::VecL2DistanceSig,
      column_ref(2, SqlType::Vector),
      vector_expr(&[1.0, 0.0])?,
    );
    let plan = DagPlan::table_scan(1024, Vec::new()).with_top_n(
      vec![order_by(distance, false)],
      1,
      Vec::new(),
    );
    let batch = drain_batch(&copr, run(&plan, CoprOpt::new())).await?;
    assert_eq!(batch.row_cnt(), 1);
    assert_eq!(batch.handle_at(0), Some(b"r1".as_slice()));
    Ok::<(), anydb_kv::KvError>(())
  })?;
  Ok(())
}

#[test]
fn cosine_top_n_uses_the_cosine_kernel() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, client) = sample_client()?;
    let copr = CoprClient::new(client);
    let distance = vector_distance_expr(
      ScalarFuncSig::VecCosineDistanceSig,
      column_ref(2, SqlType::Vector),
      vector_expr(&[0.0, 2.0])?,
    );
    let plan = DagPlan::table_scan(1024, Vec::new()).with_top_n(
      vec![order_by(distance, false)],
      1,
      Vec::new(),
    );
    let batch = drain_batch(&copr, run(&plan, CoprOpt::new())).await?;
    assert_eq!(batch.handle_at(0), Some(b"r2".as_slice()));
    Ok::<(), anydb_kv::KvError>(())
  })?;
  Ok(())
}

#[test]
fn top_n_tie_breaks_deterministically_by_input_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
    let tied = (0..8)
      .map(|index| {
        CoprRow::new(
          format!("t{index}").into_bytes(),
          vec![
            CoprValue::Int(index),
            CoprValue::Text("k".into()),
            CoprValue::Vector(vec![1.0, 0.0]),
          ],
        )
      })
      .collect();
    cluster.seed_table(2048, tied);
    let copr = CoprClient::new(client);
    let distance = vector_distance_expr(
      ScalarFuncSig::VecL2DistanceSig,
      column_ref(2, SqlType::Vector),
      vector_expr(&[0.0, 0.0])?,
    );
    let plan = DagPlan::table_scan(2048, Vec::new()).with_top_n(
      vec![order_by(distance, false)],
      3,
      Vec::new(),
    );
    let batch = drain_batch(&copr, run(&plan, CoprOpt::new())).await?;
    let handle_li: Vec<&[u8]> = batch.row_li_iter().map(|row| row.handle).collect();
    assert_eq!(
      handle_li,
      vec![b"t0".as_slice(), b"t1".as_slice(), b"t2".as_slice()]
    );
    Ok::<(), anydb_kv::KvError>(())
  })?;
  Ok(())
}

fn assert_mixed_signature(
  node_li: &[ExprNode],
  arg_li: &[ExprId],
  root: ExprId,
  col_hint: &[ColumnHint],
  sig: ScalarFuncSig,
) -> TestResult {
  let ir = ExprIr::new(node_li, arg_li);
  let hint = SchemaHint::new(col_hint, &[]);
  assert!(!is_tikv_pushable(&ir, root, &hint, EvalPolicy::PG).is_local());
  let expr = compile_expr_ir(&ir, root, &hint, EvalPolicy::PG)?;
  assert_eq!(expr.sig, sig as i32);
  Ok(())
}

#[test]
fn mixed_numeric_operand_uses_wider_signature() -> TestResult {
  let real_hint = [ColumnHint::new(SqlType::Float8)];
  let equal = [
    ExprNode::Int4(1),
    ExprNode::Column(0),
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  assert_mixed_signature(&equal, &[], ExprId(2), &real_hint, ScalarFuncSig::Eqreal)?;

  let add = [
    ExprNode::Int4(1),
    ExprNode::Column(0),
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  assert_mixed_signature(&add, &[], ExprId(2), &real_hint, ScalarFuncSig::PlusReal)?;

  let bool_hint = [ColumnHint::new(SqlType::Bool)];
  let case = [
    ExprNode::Column(0),
    ExprNode::Float8(1.5),
    ExprNode::Null,
    ExprNode::Case {
      when_li: 0..2,
      default: ExprId(2),
    },
  ];
  let arg_li = [ExprId(0), ExprId(1)];
  assert_mixed_signature(
    &case,
    &arg_li,
    ExprId(3),
    &bool_hint,
    ScalarFuncSig::CaseWhenReal,
  )
}

#[test]
fn extended_type_widens_mixed_pushdown_signature() {
  let case_li = [
    (SqlType::BinaryFloat, SqlType::Float8, SqlType::Float8),
    (SqlType::BinaryFloat, SqlType::Int4, SqlType::Float8),
    (SqlType::Clob, SqlType::Text, SqlType::Text),
    (SqlType::Oid, SqlType::Uint4, SqlType::Oid),
    (SqlType::Xid, SqlType::Uint8, SqlType::Uint8),
    (SqlType::Set64, SqlType::Uint4, SqlType::Set64),
  ];
  for (left, right, expected) in case_li {
    assert_eq!(wider_sql_type(left, right), Some(expected));
  }
}

#[test]
fn incompatible_operand_family_stays_uncompilable() {
  let numeric_date_hint = [ColumnHint::numeric(10, 0), ColumnHint::new(SqlType::Date)];
  let add = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let hint = SchemaHint::new(&numeric_date_hint, &[]);
  let ir = ExprIr::from_node_li(&add);
  assert!(is_tikv_pushable(&ir, ExprId(2), &hint, EvalPolicy::PG).is_local());
  assert!(compile_expr_ir(&ir, ExprId(2), &hint, EvalPolicy::PG).is_err());

  let real_date_hint = [
    ColumnHint::new(SqlType::Float8),
    ColumnHint::new(SqlType::Date),
  ];
  let equal = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let hint = SchemaHint::new(&real_date_hint, &[]);
  let ir = ExprIr::from_node_li(&equal);
  assert!(is_tikv_pushable(&ir, ExprId(2), &hint, EvalPolicy::PG).is_local());
  assert!(compile_expr_ir(&ir, ExprId(2), &hint, EvalPolicy::PG).is_err());
}

#[test]
fn is_distinct_negation_wraps_null_safe_equality() -> TestResult {
  let int_hint = [
    ColumnHint::new(SqlType::Int4),
    ColumnHint::new(SqlType::Int4),
  ];
  for negated in [false, true] {
    let node_li = [
      ExprNode::Column(0),
      ExprNode::Column(1),
      ExprNode::IsDistinct {
        left: ExprId(0),
        right: ExprId(1),
        negated,
      },
    ];
    let ir = ExprIr::from_node_li(&node_li);
    let hint = SchemaHint::new(&int_hint, &[]);
    let expr = compile_expr_ir(&ir, ExprId(2), &hint, EvalPolicy::PG)?;
    if negated {
      assert_eq!(expr.sig, ScalarFuncSig::NullEqint as i32);
    } else {
      assert_eq!(expr.sig, ScalarFuncSig::UnaryNotInt as i32);
      assert_eq!(
        expr.child_li.first().map(|child| child.sig),
        Some(ScalarFuncSig::NullEqint as i32)
      );
    }
  }
  Ok(())
}

#[test]
fn null_mixed_with_float_uses_real_equality_with_typed_null() -> TestResult {
  let real_hint = [ColumnHint::new(SqlType::Float8)];
  let double_tp = anydb_kv::field_type(SqlType::Float8).tp;
  let node_li = [
    ExprNode::Null,
    ExprNode::Column(0),
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let ir = ExprIr::from_node_li(&node_li);
  let hint = SchemaHint::new(&real_hint, &[]);
  let expr = compile_expr_ir(&ir, ExprId(2), &hint, EvalPolicy::PG)?;
  assert_eq!(expr.sig, ScalarFuncSig::Eqreal as i32);
  let null_child = expr.child_li.first().ok_or("missing NULL child")?;
  assert_eq!(null_child.tp, ExprType::Null as i32);
  assert_eq!(
    null_child.field_type.as_ref().map(|field| field.tp),
    Some(double_tp)
  );

  // IS DISTINCT FROM wraps the NULL-safe equality and must coerce NULL to Real.
  for negated in [false, true] {
    let distinct_li = [
      ExprNode::Null,
      ExprNode::Column(0),
      ExprNode::IsDistinct {
        left: ExprId(0),
        right: ExprId(1),
        negated,
      },
    ];
    let distinct_ir = ExprIr::from_node_li(&distinct_li);
    let distinct = compile_expr_ir(&distinct_ir, ExprId(2), &hint, EvalPolicy::PG)?;
    let equality = if negated {
      &distinct
    } else {
      assert_eq!(distinct.sig, ScalarFuncSig::UnaryNotInt as i32);
      distinct.child_li.first().ok_or("missing equality")?
    };
    assert_eq!(equality.sig, ScalarFuncSig::NullEqreal as i32);
    let null_child = equality.child_li.first().ok_or("missing NULL child")?;
    assert_eq!(
      null_child.field_type.as_ref().map(|field| field.tp),
      Some(double_tp)
    );
  }
  Ok(())
}

#[test]
fn nullif_keeps_left_type_but_compares_widened_operand() -> TestResult {
  let col_hint = [
    ColumnHint::new(SqlType::Int4),
    ColumnHint::new(SqlType::Float8),
  ];
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::NullIf(ExprId(0), ExprId(1)),
  ];
  let ir = ExprIr::from_node_li(&node_li);
  let hint = SchemaHint::new(&col_hint, &[]);
  let expr = compile_expr_ir(&ir, ExprId(2), &hint, EvalPolicy::PG)?;
  assert_eq!(expr.sig, ScalarFuncSig::CaseWhenInt as i32);
  let condition = expr.child_li.first().ok_or("missing NULLIF condition")?;
  assert_eq!(condition.sig, ScalarFuncSig::NullEqreal as i32);
  let widened_left = condition
    .child_li
    .first()
    .ok_or("missing widened NULLIF operand")?;
  assert_eq!(widened_left.sig, ScalarFuncSig::CastIntAsReal as i32);
  let then_expr = expr.child_li.get(1).ok_or("missing NULLIF THEN")?;
  assert_eq!(then_expr.tp, ExprType::Null as i32);
  assert_eq!(
    then_expr.field_type.as_ref().map(|field| field.tp),
    Some(anydb_kv::field_type(SqlType::Int4).tp)
  );
  let else_expr = expr.child_li.get(2).ok_or("missing NULLIF ELSE")?;
  assert_eq!(else_expr.tp, ExprType::ColumnRef as i32);
  Ok(())
}

fn assert_null_int8(expr: &Expr) -> TestResult {
  assert_eq!(expr.tp, ExprType::Null as i32);
  assert_eq!(
    expr.field_type.as_ref().map(|field| field.tp),
    Some(anydb_kv::field_type(SqlType::Int8).tp)
  );
  Ok(())
}

#[test]
fn null_equals_null_uses_eqint() -> TestResult {
  let node_li = [
    ExprNode::Null,
    ExprNode::Null,
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let ir = ExprIr::from_node_li(&node_li);
  let hint = SchemaHint::empty();
  let expr = compile_expr_ir(&ir, ExprId(2), &hint, EvalPolicy::PG)?;
  assert_eq!(expr.sig, ScalarFuncSig::Eqint as i32);
  for child in &expr.child_li {
    assert_null_int8(child)?;
  }
  Ok(())
}

#[test]
fn null_distinct_from_null_uses_nulleqint() -> TestResult {
  for negated in [false, true] {
    let node_li = [
      ExprNode::Null,
      ExprNode::Null,
      ExprNode::IsDistinct {
        left: ExprId(0),
        right: ExprId(1),
        negated,
      },
    ];
    let ir = ExprIr::from_node_li(&node_li);
    let hint = SchemaHint::empty();
    let expr = compile_expr_ir(&ir, ExprId(2), &hint, EvalPolicy::PG)?;
    let equality = if negated {
      assert_eq!(expr.sig, ScalarFuncSig::NullEqint as i32);
      &expr
    } else {
      assert_eq!(expr.sig, ScalarFuncSig::UnaryNotInt as i32);
      expr.child_li.first().ok_or("missing equality")?
    };
    assert_eq!(equality.sig, ScalarFuncSig::NullEqint as i32);
    for child in &equality.child_li {
      assert_null_int8(child)?;
    }
  }
  Ok(())
}

#[test]
fn null_coalesce_compared_with_string_casts_int_to_string() -> TestResult {
  let node_li = [
    ExprNode::Null,
    ExprNode::Null,
    ExprNode::Coalesce(0..2),
    ExprNode::Text("a"),
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ExprId(2),
      right: ExprId(3),
    },
  ];
  let arg_li = [ExprId(0), ExprId(1)];
  let ir = ExprIr::new(&node_li, &arg_li);
  let hint = SchemaHint::empty();
  let expr = compile_expr_ir(&ir, ExprId(4), &hint, EvalPolicy::PG)?;
  assert_eq!(expr.sig, ScalarFuncSig::Eqstring as i32);
  let left = expr.child_li.first().ok_or("missing left operand")?;
  assert_eq!(left.sig, ScalarFuncSig::CastIntAsString as i32);
  let coalesce = left.child_li.first().ok_or("missing coalesce")?;
  assert_eq!(coalesce.sig, ScalarFuncSig::CoalesceInt as i32);
  Ok(())
}

#[test]
fn copr_opt_and_store_safe_ts_work() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let (_cluster, client) = sample_client()?;
    let safe_ts = client
      .get_store_safe_ts(1, b"a", b"z", TimeoutBudget::empty(), Instant::now())
      .await?;
    assert!(safe_ts > 0);
    let copr = CoprClient::new(client);
    let plan = DagPlan::table_scan(1024, Vec::new());
    let opt = CoprOpt {
      is_cache_enabled: true,
      cache_if_match_version: 7,
      not_fill_cache: true,
      request_source: "internal_stats",
      ..CoprOpt::new()
    };
    let batch = drain_batch(&copr, run(&plan, opt)).await?;
    assert_eq!(batch.cache_last_version, 1);
    Ok::<(), anydb_kv::KvError>(())
  })?;
  Ok(())
}

#[test]
fn byte_semantic_builtin_lower_to_tikv_signature() -> TestResult {
  let hint = [ColumnHint::new(SqlType::Text)];
  let node_li = [
    ExprNode::Column(0),
    ExprNode::FuncCall {
      id: FuncId::BitLength,
      arg_li: 0..1,
    },
  ];
  let ir = ExprIr::new(&node_li, &[ExprId(0)]);
  let expr = compile_expr_ir(&ir, ExprId(1), &SchemaHint::new(&hint, &[]), EvalPolicy::PG)?;
  assert_eq!(expr.sig, ScalarFuncSig::BitLength as i32);
  assert_eq!(expr.child_li.len(), 1);
  Ok(())
}

#[test]
fn mod_uses_the_wider_operand_type() -> TestResult {
  let hint = [
    ColumnHint::new(SqlType::Int4),
    ColumnHint::new(SqlType::Int8),
  ];
  let node_li = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::FuncCall {
      id: FuncId::Mod,
      arg_li: 0..2,
    },
  ];
  let ir = ExprIr::new(&node_li, &[ExprId(0), ExprId(1)]);
  let expr = compile_expr_ir(&ir, ExprId(2), &SchemaHint::new(&hint, &[]), EvalPolicy::PG)?;
  assert_eq!(expr.sig, ScalarFuncSig::ModInt as i32);
  Ok(())
}

#[test]
fn copr_stream_fetch_page_on_demand_and_stop_early() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
    let row_li = (0..5)
      .map(|index| {
        CoprRow::new(
          format!("k{index}").into_bytes(),
          vec![CoprValue::Int(index)],
        )
      })
      .collect();
    cluster.seed_table(4096, row_li);
    let copr = CoprClient::new(client);
    let plan = DagPlan::table_scan(4096, Vec::new());
    let opt = CoprOpt {
      paging_size: 2,
      ..CoprOpt::new()
    };

    let mut stream = copr.open_stream(run(&plan, opt));
    let mut value_li = Vec::new();
    let mut page_cnt = 0;
    while let Some(page) = stream
      .next_page(TimeoutBudget::empty(), Instant::now())
      .await?
    {
      assert!(page.row_cnt() != 0, "a paged stream must make progress");
      if page.next_range.is_some() {
        assert_eq!(page.row_cnt(), 2);
      }
      value_li.extend(
        page
          .row_li_iter()
          .filter_map(|row| row.col_li.first().and_then(CoprValue::as_i64)),
      );
      page_cnt += 1;
    }
    assert_eq!(value_li, vec![0, 1, 2, 3, 4]);
    // The ramp doubles the page size after a continuation, so the first page
    // holds two rows and the second page drains the remaining three.
    assert_eq!(page_cnt, 2);
    assert_eq!(cluster.copr_call_li().len(), 2);

    // Pulling one page issues exactly one RPC, so an upstream LIMIT can stop
    // before the remaining pages are ever requested.
    let before = cluster.copr_call_li().len();
    let mut stream = copr.open_stream(run(&plan, opt));
    let page = stream
      .next_page(TimeoutBudget::empty(), Instant::now())
      .await?
      .ok_or(KvError::Coprocessor("missing first page"))?;
    assert_eq!(page.row_cnt(), 2);
    assert_eq!(cluster.copr_call_li().len() - before, 1);
    Ok::<(), anydb_kv::KvError>(())
  })?;
  Ok(())
}

#[test]
fn paging_resumes_in_physical_key_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let cluster = MockCluster::new();
    let client = MockTiKvClient::new(cluster.clone(), cluster.codec("anydb")?);
    let row_cnt = 130;
    let row_li = (0..row_cnt)
      .map(|index| {
        CoprRow::new(
          format!("a{index}").into_bytes(),
          vec![CoprValue::Int(index as i64)],
        )
      })
      .collect();
    cluster.seed_table(4096, row_li);
    let copr = CoprClient::new(client);
    let plan = DagPlan::table_scan(4096, Vec::new());
    let opt = CoprOpt {
      paging_size: 64,
      ..CoprOpt::new()
    };
    let mut expected: Vec<Vec<u8>> = (0..row_cnt)
      .map(|index| format!("a{index}").into_bytes())
      .collect();
    expected.sort();
    // The lazy stream keeps caller-driven paging and resumes in physical key
    // order after every page boundary.
    let before = cluster.copr_call_li().len();
    let mut stream = copr.open_stream(run(&plan, opt));
    let mut page_handle_li = Vec::new();
    while let Some(page) = stream
      .next_page(TimeoutBudget::empty(), Instant::now())
      .await?
    {
      page_handle_li.extend(page.row_li_iter().map(|row| row.handle.to_vec()));
    }
    assert_eq!(page_handle_li, expected);
    assert!(cluster.copr_call_li().len() - before > 1);
    Ok::<(), anydb_kv::KvError>(())
  })?;
  Ok(())
}

#[test]
fn field_type_maps_stage_one_extended_type() {
  let shape = |kind| {
    let field = anydb_kv::field_type(kind);
    (field.tp, field.flag, field.collate)
  };
  let int = shape(SqlType::Int8);
  assert_eq!(shape(SqlType::Year), int);
  let uint = shape(SqlType::Uint8);
  for kind in [SqlType::Oid, SqlType::Set64, SqlType::Xid, SqlType::Cid] {
    assert_eq!(shape(kind), uint);
  }
  assert_eq!(shape(SqlType::BinaryFloat), shape(SqlType::Float4));
  assert_eq!(shape(SqlType::BinaryDouble), shape(SqlType::Float8));
  let blob = shape(SqlType::Bytea);
  for kind in [SqlType::Raw, SqlType::Blob] {
    assert_eq!(shape(kind), blob);
  }
  assert_eq!(shape(SqlType::Clob), shape(SqlType::Text));
}
