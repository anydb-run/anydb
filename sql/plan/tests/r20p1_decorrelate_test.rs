//! r20p1: logical subquery decorrelation, SemiJoin/AntiSemiJoin EXPLAIN labels,
//! scalar empty-group COUNT -> COALESCE(cnt, 0), and generalized EXISTS
//! monotonic partial-agg splitting.

use core::error::Error;

use anydb_base::{ColId, SqlType, TableId, TierPolicy};
use anydb_catalog::TableMeta;
use anydb_expr::{BinaryOp, ColumnHint, EvalPolicy, ExprId, ExprNode};
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, ExprTy, JoinNode, NoStatsCatalog, PlanId, PlanIr, PlanNode,
  ProjectItem, ScanNode, Slot, StmtKind, SubqueryKind, SubqueryRef,
  opt::{
    ExistsPartialAggKind, ExistsPartialAggSpec, OptimizerPipeline, ReadStrategy, ScanPushdown,
    index_merge::TableMetaLookup,
  },
};
use anydb_sql_dialect::PgDialect;
use anydb_sql_ir::JoinKind;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

fn ty(sql_type: SqlType, nullable: bool) -> ExprTy {
  ExprTy { sql_type, nullable }
}

fn push_scan(
  plan: &mut PlanIr,
  table_id: u64,
  col_li: &[u32],
  filter: Option<ExprId>,
) -> TestResult<PlanId> {
  let start = u32::try_from(plan.col_ref_li.len())?;
  for &cid in col_li {
    plan.col_ref_li.push(ColId::new(cid));
  }
  let end = u32::try_from(plan.col_ref_li.len())?;
  Ok(plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(table_id),
    schema_sig: 1,
    col_li: start..end,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?)
}

fn push_outer_ref(
  plan: &mut PlanIr,
  depth: u16,
  col_slot: u32,
  sql_type: SqlType,
) -> TestResult<ExprId> {
  let slot = u32::try_from(plan.slot_li.len())?;
  plan
    .slot_li
    .push(Slot::OuterRef(anydb_plan::OuterRef { depth, col_slot }));
  Ok(plan.push_expr(ExprNode::Param(slot), ty(sql_type, true))?)
}

fn push_exists_slot(plan: &mut PlanIr, sub: PlanId) -> TestResult<ExprId> {
  let slot = u32::try_from(plan.slot_li.len())?;
  plan.slot_li.push(Slot::Subquery(SubqueryRef {
    plan: sub,
    kind: SubqueryKind::Exists,
    left_li: 0..0,
    elem_ty: SqlType::Unknown,
  }));
  Ok(plan.push_expr(ExprNode::Param(slot), ty(SqlType::Bool, true))?)
}

fn push_scalar_slot(plan: &mut PlanIr, sub: PlanId, sql_type: SqlType) -> TestResult<ExprId> {
  let slot = u32::try_from(plan.slot_li.len())?;
  plan.slot_li.push(Slot::Subquery(SubqueryRef {
    plan: sub,
    kind: SubqueryKind::Scalar,
    left_li: 0..0,
    elem_ty: SqlType::Unknown,
  }));
  Ok(plan.push_expr(ExprNode::Param(slot), ty(sql_type, true))?)
}

fn push_eq(plan: &mut PlanIr, left: ExprId, right: ExprId) -> TestResult<ExprId> {
  Ok(plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left,
      right,
    },
    ty(SqlType::Bool, true),
  )?)
}

#[test]
fn exists_and_not_exists_lower_to_semi_and_anti_semi() -> TestResult {
  for negated in [false, true] {
    let mut plan = PlanIr::new();
    let outer = push_scan(&mut plan, 1, &[1, 2], None)?;
    let b_col = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, true))?;
    let a_ref = push_outer_ref(&mut plan, 1, 0, SqlType::Int8)?;
    let eq = push_eq(&mut plan, b_col, a_ref)?;
    let inner = push_scan(&mut plan, 2, &[1, 2], Some(eq))?;
    let limit_one = plan.push_expr(ExprNode::Int4(1), ty(SqlType::Int4, false))?;
    let limited = plan.push_node(PlanNode::Limit {
      input: inner,
      limit: Some(limit_one),
      offset: None,
      ties: None,
    })?;
    let exists = push_exists_slot(&mut plan, limited)?;
    let pred = if negated {
      plan.push_expr(ExprNode::Not(exists), ty(SqlType::Bool, true))?
    } else {
      exists
    };
    let root = plan.push_node(PlanNode::Filter { input: outer, pred })?;
    let mut plan = plan.with_root(root);

    let changed = OptimizerPipeline::decorrelate(&mut plan);
    assert!(changed);
    let expected = if negated {
      JoinKind::AntiSemi
    } else {
      JoinKind::Semi
    };
    match plan.node(plan.root()) {
      Some(PlanNode::Join(j)) => {
        assert_eq!(j.kind, expected);
        assert!(j.on.is_some());
      }
      other => return Err(format!("expected Join({expected:?}), got {other:?}").into()),
    }
  }
  Ok(())
}

#[test]
fn nested_depth_two_exists_decorrelates_bottom_up_in_single_pass() -> TestResult {
  // a WHERE EXISTS (b WHERE b.a = a.id AND EXISTS (c WHERE c.b = b.id))
  let mut plan = PlanIr::new();
  let scan_a = push_scan(&mut plan, 1, &[1], None)?;

  // Inner EXISTS: c.b = b.id (depth 1 relative to b)
  let c_b = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, true))?;
  let b_ref = push_outer_ref(&mut plan, 1, 0, SqlType::Int8)?;
  let c_eq = push_eq(&mut plan, c_b, b_ref)?;
  let scan_c = push_scan(&mut plan, 3, &[1], Some(c_eq))?;
  let inner_exists = push_exists_slot(&mut plan, scan_c)?;

  // Middle query: b WHERE b.a = a.id AND EXISTS(c)
  let scan_b = push_scan(&mut plan, 2, &[1, 2], None)?;
  let b_a = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int8, true))?;
  let a_ref = push_outer_ref(&mut plan, 1, 0, SqlType::Int8)?;
  let b_eq = push_eq(&mut plan, b_a, a_ref)?;
  let mid_pred = plan.push_expr(ExprNode::And(b_eq, inner_exists), ty(SqlType::Bool, true))?;
  let mid_filter = plan.push_node(PlanNode::Filter {
    input: scan_b,
    pred: mid_pred,
  })?;

  let outer_exists = push_exists_slot(&mut plan, mid_filter)?;
  let root = plan.push_node(PlanNode::Filter {
    input: scan_a,
    pred: outer_exists,
  })?;
  let mut plan = plan.with_root(root);

  assert!(OptimizerPipeline::decorrelate(&mut plan));
  let PlanNode::Join(outer_join) = plan.node(plan.root()).ok_or("missing root")? else {
    return Err("expected outer SemiJoin".into());
  };
  assert_eq!(outer_join.kind, JoinKind::Semi);
  let PlanNode::Join(inner_join) = plan.node(outer_join.right).ok_or("missing inner")? else {
    return Err("expected nested inner SemiJoin".into());
  };
  assert_eq!(inner_join.kind, JoinKind::Semi);
  Ok(())
}

#[test]
fn outer_multi_table_join_with_exists_and_deep_ref_guard() -> TestResult {
  // (a INNER JOIN b) WHERE EXISTS (c WHERE c.b = b.id)
  let mut plan = PlanIr::new();
  let scan_a = push_scan(&mut plan, 1, &[1], None)?;
  let scan_b = push_scan(&mut plan, 2, &[1], None)?;
  let ab_on = {
    let l = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, true))?;
    let r = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int8, true))?;
    push_eq(&mut plan, l, r)?
  };
  let join_ab = plan.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Inner,
    left: scan_a,
    right: scan_b,
    on: Some(ab_on),
  }))?;
  let c_col = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, true))?;
  let b_ref = push_outer_ref(&mut plan, 1, 1, SqlType::Int8)?;
  let c_eq = push_eq(&mut plan, c_col, b_ref)?;
  let scan_c = push_scan(&mut plan, 3, &[1], Some(c_eq))?;
  let exists = push_exists_slot(&mut plan, scan_c)?;
  let root = plan.push_node(PlanNode::Filter {
    input: join_ab,
    pred: exists,
  })?;
  let mut plan = plan.with_root(root);

  assert!(OptimizerPipeline::decorrelate(&mut plan));
  let PlanNode::Join(semi) = plan.node(plan.root()).ok_or("missing root")? else {
    return Err("expected SemiJoin over multi-table join".into());
  };
  assert_eq!(semi.kind, JoinKind::Semi);
  assert_eq!(semi.left, join_ab);

  // Guard: depth == 2 direct outer reference stays untouched (no dangling ref).
  let mut deep = PlanIr::new();
  let s_a = push_scan(&mut deep, 1, &[1], None)?;
  let s_col = deep.push_expr(ExprNode::Column(0), ty(SqlType::Int8, true))?;
  let grand_ref = push_outer_ref(&mut deep, 2, 0, SqlType::Int8)?;
  let d_eq = push_eq(&mut deep, s_col, grand_ref)?;
  let s_b = push_scan(&mut deep, 2, &[1], Some(d_eq))?;
  let d_exists = push_exists_slot(&mut deep, s_b)?;
  let d_root = deep.push_node(PlanNode::Filter {
    input: s_a,
    pred: d_exists,
  })?;
  let mut deep = deep.with_root(d_root);
  assert!(!OptimizerPipeline::decorrelate(&mut deep));
  assert!(matches!(
    deep.node(deep.root()),
    Some(PlanNode::Filter { .. })
  ));

  // Guard: non-zero OFFSET in EXISTS keeps Limit intact.
  let mut off = PlanIr::new();
  let oa = push_scan(&mut off, 1, &[1], None)?;
  let ob_col = off.push_expr(ExprNode::Column(0), ty(SqlType::Int8, true))?;
  let oa_ref = push_outer_ref(&mut off, 1, 0, SqlType::Int8)?;
  let o_eq = push_eq(&mut off, ob_col, oa_ref)?;
  let ob = push_scan(&mut off, 2, &[1], Some(o_eq))?;
  let one = off.push_expr(ExprNode::Int4(1), ty(SqlType::Int4, false))?;
  let o_lim = off.push_node(PlanNode::Limit {
    input: ob,
    limit: Some(one),
    offset: Some(one),
    ties: None,
  })?;
  let o_exists = push_exists_slot(&mut off, o_lim)?;
  let o_root = off.push_node(PlanNode::Filter {
    input: oa,
    pred: o_exists,
  })?;
  let mut off = off.with_root(o_root);
  assert!(!OptimizerPipeline::decorrelate(&mut off));
  Ok(())
}

#[test]
fn scalar_count_rewrites_to_left_join_with_coalesce_zero() -> TestResult {
  let mut plan = PlanIr::new();
  let scan_a = push_scan(&mut plan, 1, &[1], None)?;
  let b_key = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, true))?;
  let a_ref = push_outer_ref(&mut plan, 1, 0, SqlType::Int8)?;
  let corr_eq = push_eq(&mut plan, b_key, a_ref)?;
  let scan_b = push_scan(&mut plan, 2, &[1, 2], Some(corr_eq))?;

  let agg_item_idx = plan.push_agg_item(AggItem {
    func: AggFunc::Count,
    arg: None,
    delim: None,
    distinct: false,
    filter: None,
    order_li: 0..0,
    within_group_dir: None,
  })?;
  let agg_ref_idx = plan.push_agg_ref(agg_item_idx)?;
  let agg_id = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: scan_b,
    group_li: 0..0,
    agg_li: agg_ref_idx..agg_ref_idx + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let agg_slot = u32::try_from(plan.slot_li.len())?;
  plan.slot_li.push(Slot::Aggregate(agg_item_idx));
  let agg_expr = plan.push_expr(ExprNode::Param(agg_slot), ty(SqlType::Int8, false))?;
  let p_item = plan.push_project_item(ProjectItem {
    expr: agg_expr,
    name_id: 0,
  })?;
  let sub_proj = plan.push_node(PlanNode::Project {
    input: agg_id,
    item_li: p_item..p_item + 1,
  })?;

  let scalar_expr = push_scalar_slot(&mut plan, sub_proj, SqlType::Int8)?;
  let a_id_expr = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, true))?;
  let i0 = plan.push_project_item(ProjectItem {
    expr: a_id_expr,
    name_id: 0,
  })?;
  let i1 = plan.push_project_item(ProjectItem {
    expr: scalar_expr,
    name_id: 0,
  })?;
  let root = plan.push_node(PlanNode::Project {
    input: scan_a,
    item_li: i0..i1 + 1,
  })?;
  let mut plan = plan.with_root(root);

  assert!(OptimizerPipeline::decorrelate(&mut plan));
  let PlanNode::Project { input, item_li } = plan.node(plan.root()).ok_or("missing root")? else {
    return Err("expected Project".into());
  };
  let PlanNode::Join(join) = plan.node(*input).ok_or("missing join")? else {
    return Err("expected LeftOuterJoin".into());
  };
  assert_eq!(join.kind, JoinKind::Left);
  assert!(matches!(
    plan.node(join.right),
    Some(PlanNode::Aggregate(_))
  ));
  let second_expr = plan.project_item_li[item_li.start as usize + 1].expr;
  let pref = plan.as_ref();
  match pref.expr.node(second_expr) {
    Some(ExprNode::Coalesce(range)) => {
      let args = pref
        .expr
        .arg_slice(range.clone())
        .ok_or("missing coalesce args")?;
      assert_eq!(args.len(), 2);
      assert!(matches!(pref.expr.node(args[0]), Some(ExprNode::Column(2))));
      assert!(matches!(pref.expr.node(args[1]), Some(ExprNode::Int8(0))));
    }
    other => return Err(format!("expected COALESCE(col, 0), got {other:?}").into()),
  }
  Ok(())
}

#[test]
fn exists_partial_agg_supports_monotonic_bounds_or_multi_and_minimal_split() -> TestResult {
  let mut plan = PlanIr::new();
  let c0 = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, true))?;
  let c1 = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int4, true))?;
  let c2 = plan.push_expr(ExprNode::Column(2), ty(SqlType::Int4, true))?;
  let o1 = push_outer_ref(&mut plan, 1, 0, SqlType::Int4)?;
  let o2 = push_outer_ref(&mut plan, 1, 1, SqlType::Int4)?;
  let ten = plan.push_expr(ExprNode::Int8(10), ty(SqlType::Int8, false))?;
  let local_pred = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: c0,
      right: ten,
    },
    ty(SqlType::Bool, true),
  )?;
  let scan_id = push_scan(&mut plan, 10, &[1, 2, 3], Some(local_pred))?;
  // Add unrelated noise nodes to verify split_dag does not clone the whole plan.
  for _ in 0..50 {
    let _ = plan.push_expr(ExprNode::Int4(7), ty(SqlType::Int4, false))?;
  }
  let hints = vec![
    ColumnHint::new(SqlType::Int8),
    ColumnHint::new(SqlType::Int4),
    ColumnHint::new(SqlType::Int4),
  ];

  let cases = [
    (BinaryOp::Lt, c1, o1, ExistsPartialAggKind::Min),
    (BinaryOp::Le, c1, o1, ExistsPartialAggKind::Min),
    (BinaryOp::Gt, c1, o1, ExistsPartialAggKind::Max),
    (BinaryOp::Ge, c1, o1, ExistsPartialAggKind::Max),
    (BinaryOp::Ne, c1, o1, ExistsPartialAggKind::MinMax),
    // Reversed orientation flips Min <-> Max.
    (BinaryOp::Lt, o1, c1, ExistsPartialAggKind::Max),
    (BinaryOp::Gt, o1, c1, ExistsPartialAggKind::Min),
  ];
  for (op, left, right, expected_kind) in cases {
    let expr = plan.push_expr(
      ExprNode::Binary { op, left, right },
      ty(SqlType::Bool, true),
    )?;
    let targets =
      ExistsPartialAggSpec::extract_residual_targets(&plan.as_ref(), expr, &[0, 1, 2], 3)
        .ok_or("expected bound target")?;
    let spec =
      ExistsPartialAggSpec::analyze_bounds(&plan.as_ref(), scan_id, &[0], &targets, &hints)
        .ok_or("expected partial agg spec")?;
    assert_eq!(spec.kind, expected_kind);

    let Some(PlanNode::Scan(scan)) = plan.node(scan_id) else {
      return Err("expected scan".into());
    };
    let (mini, pushdown) = spec
      .split_dag::<PgDialect>(
        &plan.as_ref(),
        scan,
        (&hints, &[ColId::new(1)], &[]),
        ReadStrategy::default(),
      )
      .ok_or("expected split_dag success")?;
    assert_eq!(mini.node_li.len(), 1);
    assert!(mini.expr_node_li.len() < 12, "mini IR should stay minimal");
    assert!(
      pushdown
        .exec_li
        .iter()
        .any(|e| matches!(e, ScanPushdown::PartialAgg { .. }))
    );
  }

  // Lossless multi-column OR: c1 > o1 OR c2 < o2 -> Multi.
  let b1 = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: c1,
      right: o1,
    },
    ty(SqlType::Bool, true),
  )?;
  let b2 = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Lt,
      left: c2,
      right: o2,
    },
    ty(SqlType::Bool, true),
  )?;
  let or_expr = plan.push_expr(ExprNode::Or(b1, b2), ty(SqlType::Bool, true))?;
  let or_targets =
    ExistsPartialAggSpec::extract_residual_targets(&plan.as_ref(), or_expr, &[0, 1, 2], 3)
      .ok_or("expected lossless OR targets")?;
  let multi_spec =
    ExistsPartialAggSpec::analyze_bounds(&plan.as_ref(), scan_id, &[0], &or_targets, &hints)
      .ok_or("expected multi spec")?;
  assert_eq!(multi_spec.kind, ExistsPartialAggKind::Multi);
  assert_eq!(multi_spec.target_li.len(), 2);

  // Cross-column AND must be rejected (extremum rows may differ).
  let and_expr = plan.push_expr(ExprNode::And(b1, b2), ty(SqlType::Bool, true))?;
  assert!(
    ExistsPartialAggSpec::extract_residual_targets(&plan.as_ref(), and_expr, &[0, 1, 2], 3)
      .is_none()
  );
  Ok(())
}

#[test]
fn q4_and_q21_push_where_predicates_below_semi_and_anti_semi_joins() -> TestResult {
  struct NoLookup;
  impl TableMetaLookup for NoLookup {
    fn table_meta(&self, _id: TableId) -> Option<&TableMeta> {
      None
    }
  }

  // Q4 shape: Filter(o_orderdate >= 100 AND EXISTS(lineitem)) -> Scan(orders)
  let mut q4 = PlanIr::new();
  let orders = push_scan(&mut q4, 1, &[1, 2], None)?;
  let o_date = q4.push_expr(ExprNode::Column(1), ty(SqlType::Int4, false))?;
  let c100 = q4.push_expr(ExprNode::Int4(100), ty(SqlType::Int4, false))?;
  let date_pred = q4.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Ge,
      left: o_date,
      right: c100,
    },
    ty(SqlType::Bool, false),
  )?;
  let li = push_scan(&mut q4, 2, &[1, 2, 3], None)?;
  let l_key = q4.push_expr(ExprNode::Column(0), ty(SqlType::Int8, false))?;
  let outer_okey = push_outer_ref(&mut q4, 1, 0, SqlType::Int8)?;
  let eq_ok = q4.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: l_key,
      right: outer_okey,
    },
    ty(SqlType::Bool, false),
  )?;
  let li_filter = q4.push_node(PlanNode::Filter {
    input: li,
    pred: eq_ok,
  })?;
  let exists_slot = q4.push_slot(Slot::Subquery(SubqueryRef {
    plan: li_filter,
    kind: SubqueryKind::Exists,
    left_li: 0..0,
    elem_ty: SqlType::Unknown,
  }))?;
  let exists_expr = q4.push_expr(ExprNode::Param(exists_slot), ty(SqlType::Bool, false))?;
  let q4_and = q4.push_expr(
    ExprNode::And(date_pred, exists_expr),
    ty(SqlType::Bool, false),
  )?;
  let q4_root = q4.push_node(PlanNode::Filter {
    input: orders,
    pred: q4_and,
  })?;
  q4.root = q4_root;
  q4.stmt_kind = StmtKind::Select;

  let _ =
    OptimizerPipeline::optimize_full(&mut q4, EvalPolicy::PG, &NoStatsCatalog, None::<&NoLookup>);
  let Some(PlanNode::Join(semi)) = q4.node(q4.root) else {
    return Err("expected SemiJoin at Q4 root without leftover Filter above".into());
  };
  assert_eq!(semi.kind, JoinKind::Semi);
  assert!(
    matches!(q4.node(semi.left), Some(PlanNode::Filter { .. })),
    "o_orderdate filter must be pushed below SemiJoin onto orders scan"
  );

  // Q21 shape: Filter(s_suppkey=l1.l_suppkey AND n_name='SA' AND EXISTS(l2) AND NOT EXISTS(l3))
  //            -> CrossJoin(CrossJoin(supplier, nation), lineitem)
  let mut q21 = PlanIr::new();
  let supp = push_scan(&mut q21, 10, &[1, 2], None)?;
  let nat = push_scan(&mut q21, 11, &[1, 2], None)?;
  let sn = q21.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Cross,
    left: supp,
    right: nat,
    on: None,
  }))?;
  let l1 = push_scan(&mut q21, 12, &[1, 2], None)?;
  let base_join = q21.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Cross,
    left: sn,
    right: l1,
    on: None,
  }))?;
  let s_key = q21.push_expr(ExprNode::Column(0), ty(SqlType::Int8, false))?;
  let s_nkey = q21.push_expr(ExprNode::Column(1), ty(SqlType::Int8, false))?;
  let n_key = q21.push_expr(ExprNode::Column(2), ty(SqlType::Int8, false))?;
  let n_name = q21.push_expr(ExprNode::Column(3), ty(SqlType::Text, false))?;
  let l1_okey = q21.push_expr(ExprNode::Column(4), ty(SqlType::Int8, false))?;
  let l1_skey = q21.push_expr(ExprNode::Column(5), ty(SqlType::Int8, false))?;
  let eq_sn = q21.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: s_nkey,
      right: n_key,
    },
    ty(SqlType::Bool, false),
  )?;
  let eq_sl = q21.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: s_key,
      right: l1_skey,
    },
    ty(SqlType::Bool, false),
  )?;
  let sa = q21.push_expr(ExprNode::Text("SAUDI ARABIA"), ty(SqlType::Text, false))?;
  let n_name_bp = q21.push_expr(
    ExprNode::Cast {
      arg: n_name,
      to: SqlType::Bpchar,
      type_mod: 29,
    },
    ty(SqlType::Bpchar, false),
  )?;
  let eq_n = q21.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: n_name_bp,
      right: sa,
    },
    ty(SqlType::Bool, false),
  )?;
  let l2 = push_scan(&mut q21, 12, &[1, 2], None)?;
  let l2_ok = q21.push_expr(ExprNode::Column(0), ty(SqlType::Int8, false))?;
  let l2_sk = q21.push_expr(ExprNode::Column(1), ty(SqlType::Int8, false))?;
  let o_ok1 = push_outer_ref(&mut q21, 1, 4, SqlType::Int8)?;
  let o_sk1 = push_outer_ref(&mut q21, 1, 5, SqlType::Int8)?;
  let p2a = q21.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: l2_ok,
      right: o_ok1,
    },
    ty(SqlType::Bool, false),
  )?;
  let p2b = q21.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Ne,
      left: l2_sk,
      right: o_sk1,
    },
    ty(SqlType::Bool, false),
  )?;
  let p2 = q21.push_expr(ExprNode::And(p2a, p2b), ty(SqlType::Bool, false))?;
  let l2_f = q21.push_node(PlanNode::Filter {
    input: l2,
    pred: p2,
  })?;
  let ex_slot = q21.push_slot(Slot::Subquery(SubqueryRef {
    plan: l2_f,
    kind: SubqueryKind::Exists,
    left_li: 0..0,
    elem_ty: SqlType::Unknown,
  }))?;
  let ex_expr = q21.push_expr(ExprNode::Param(ex_slot), ty(SqlType::Bool, false))?;

  let l3 = push_scan(&mut q21, 12, &[1, 2], None)?;
  let l3_ok = q21.push_expr(ExprNode::Column(0), ty(SqlType::Int8, false))?;
  let l3_sk = q21.push_expr(ExprNode::Column(1), ty(SqlType::Int8, false))?;
  let o_ok2 = push_outer_ref(&mut q21, 1, 4, SqlType::Int8)?;
  let o_sk2 = push_outer_ref(&mut q21, 1, 5, SqlType::Int8)?;
  let p3a = q21.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: l3_ok,
      right: o_ok2,
    },
    ty(SqlType::Bool, false),
  )?;
  let p3b = q21.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Ne,
      left: l3_sk,
      right: o_sk2,
    },
    ty(SqlType::Bool, false),
  )?;
  let p3 = q21.push_expr(ExprNode::And(p3a, p3b), ty(SqlType::Bool, false))?;
  let l3_f = q21.push_node(PlanNode::Filter {
    input: l3,
    pred: p3,
  })?;
  let nex_slot = q21.push_slot(Slot::Subquery(SubqueryRef {
    plan: l3_f,
    kind: SubqueryKind::Exists,
    left_li: 0..0,
    elem_ty: SqlType::Unknown,
  }))?;
  let nex_param = q21.push_expr(ExprNode::Param(nex_slot), ty(SqlType::Bool, false))?;
  let nex_expr = q21.push_expr(ExprNode::Not(nex_param), ty(SqlType::Bool, false))?;

  let _ = l1_okey;
  let a1 = q21.push_expr(ExprNode::And(eq_sn, eq_sl), ty(SqlType::Bool, false))?;
  let a2 = q21.push_expr(ExprNode::And(a1, eq_n), ty(SqlType::Bool, false))?;
  let a3 = q21.push_expr(ExprNode::And(a2, ex_expr), ty(SqlType::Bool, false))?;
  let a4 = q21.push_expr(ExprNode::And(a3, nex_expr), ty(SqlType::Bool, false))?;
  let q21_root = q21.push_node(PlanNode::Filter {
    input: base_join,
    pred: a4,
  })?;
  q21.root = q21_root;
  q21.stmt_kind = StmtKind::Select;

  let _ =
    OptimizerPipeline::optimize_full(&mut q21, EvalPolicy::PG, &NoStatsCatalog, None::<&NoLookup>);
  let Some(PlanNode::Join(anti)) = q21.node(q21.root) else {
    return Err("expected AntiSemiJoin at Q21 root without leftover Filter above".into());
  };
  assert_eq!(anti.kind, JoinKind::AntiSemi);
  let Some(PlanNode::Join(semi)) = q21.node(anti.left) else {
    return Err("expected SemiJoin directly below AntiSemiJoin".into());
  };
  assert_eq!(semi.kind, JoinKind::Semi);
  // Ensure the pushed predicates eliminated Cartesian cross joins below SemiJoin.
  let mut has_cross = false;
  let mut stack = vec![semi.left];
  while let Some(id) = stack.pop() {
    match q21.node(id) {
      Some(PlanNode::Join(j)) => {
        if j.kind == JoinKind::Cross {
          has_cross = true;
        }
        stack.push(j.left);
        stack.push(j.right);
      }
      Some(PlanNode::Filter { input, .. }) => stack.push(*input),
      _ => {}
    }
  }
  assert!(
    !has_cross,
    "Q21 join predicates must eliminate CrossJoin below SemiJoin"
  );
  Ok(())
}

#[test]
fn decorrelated_scalar_agg_retires_subquery_slot_before_narrow_prune() -> TestResult {
  struct NoLookup;
  impl TableMetaLookup for NoLookup {
    fn table_meta(&self, _id: TableId) -> Option<&TableMeta> {
      None
    }
  }

  let mut plan = PlanIr::new();
  let cust = push_scan(&mut plan, 1, &[1, 2], None)?;
  let ord = push_scan(&mut plan, 2, &[1, 2, 3, 4], None)?;
  let ord_line = push_scan(&mut plan, 3, &[1, 2, 3, 4, 5], None)?;
  let inner_join = plan.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Inner,
    left: ord,
    right: ord_line,
    on: None,
  }))?;
  let o_w = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int4, false))?;
  let o_d = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int4, false))?;
  let o_id = plan.push_expr(ExprNode::Column(2), ty(SqlType::Int4, false))?;
  let o_cid = plan.push_expr(ExprNode::Column(3), ty(SqlType::Int4, false))?;
  let ol_w = plan.push_expr(ExprNode::Column(4), ty(SqlType::Int4, false))?;
  let ol_d = plan.push_expr(ExprNode::Column(5), ty(SqlType::Int4, false))?;
  let ol_oid = plan.push_expr(ExprNode::Column(6), ty(SqlType::Int4, false))?;
  let ol_amt = plan.push_expr(ExprNode::Column(7), ty(SqlType::Int4, false))?;
  let ol_deliv = plan.push_expr(ExprNode::Column(8), ty(SqlType::Bool, false))?;

  let eq_w = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ol_w,
      right: o_w,
    },
    ty(SqlType::Bool, false),
  )?;
  let eq_d = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ol_d,
      right: o_d,
    },
    ty(SqlType::Bool, false),
  )?;
  let eq_o = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ol_oid,
      right: o_id,
    },
    ty(SqlType::Bool, false),
  )?;
  let t_bool = plan.push_expr(ExprNode::Bool(true), ty(SqlType::Bool, false))?;
  let eq_deliv = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ol_deliv,
      right: t_bool,
    },
    ty(SqlType::Bool, false),
  )?;
  let c1 = plan.push_expr(ExprNode::Int4(1), ty(SqlType::Int4, false))?;
  let eq_ow = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: o_w,
      right: c1,
    },
    ty(SqlType::Bool, false),
  )?;
  let outer_d = push_outer_ref(&mut plan, 1, 0, SqlType::Int4)?;
  let outer_c = push_outer_ref(&mut plan, 1, 1, SqlType::Int4)?;
  let corr_d = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: o_d,
      right: outer_d,
    },
    ty(SqlType::Bool, false),
  )?;
  let corr_c = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: o_cid,
      right: outer_c,
    },
    ty(SqlType::Bool, false),
  )?;

  let mut pred = plan.push_expr(ExprNode::And(eq_w, eq_d), ty(SqlType::Bool, false))?;
  for next in [eq_o, eq_deliv, eq_ow, corr_d, corr_c] {
    pred = plan.push_expr(ExprNode::And(pred, next), ty(SqlType::Bool, false))?;
  }
  let inner_filter = plan.push_node(PlanNode::Filter {
    input: inner_join,
    pred,
  })?;
  let sum_idx = plan.push_agg_item(AggItem {
    func: AggFunc::Sum,
    arg: Some(ol_amt),
    delim: None,
    distinct: false,
    filter: None,
    order_li: 0..0,
    within_group_dir: None,
  })?;
  let agg_ref_start = plan.agg_ref_li.len() as u32;
  plan.agg_ref_li.push(sum_idx);
  let agg_ref_end = plan.agg_ref_li.len() as u32;
  let sub_agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: inner_filter,
    group_li: 0..0,
    agg_li: agg_ref_start..agg_ref_end,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
    plan: sub_agg,
    kind: SubqueryKind::Scalar,
    left_li: 0..0,
    elem_ty: SqlType::Int8,
  }))?;
  let sub_expr = plan.push_expr(ExprNode::Param(sub_slot), ty(SqlType::Int8, true))?;
  let c_col = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int4, false))?;
  let item_start = plan.mark_project_item() as u32;
  plan.push_project_item(ProjectItem {
    expr: c_col,
    name_id: 0,
  })?;
  plan.push_project_item(ProjectItem {
    expr: sub_expr,
    name_id: 0,
  })?;
  let item_end = plan.project_item_li.len() as u32;
  let proj = plan.push_node(PlanNode::Project {
    input: cust,
    item_li: item_start..item_end,
  })?;
  plan.root = proj;
  plan.stmt_kind = StmtKind::Select;

  let _ = OptimizerPipeline::optimize_full(
    &mut plan,
    EvalPolicy::PG,
    &NoStatsCatalog,
    None::<&NoLookup>,
  );
  let lookup = |_tid: TableId, col: ColId| -> Option<ExprTy> {
    Some(ty(
      if col.get() == 5 {
        SqlType::Bool
      } else {
        SqlType::Int4
      },
      false,
    ))
  };
  use anydb_plan::opt::prune_columns_narrow_filters;
  let _ = prune_columns_narrow_filters(&mut plan, &lookup);

  assert!(
    plan.slot_li.iter().all(|s| !matches!(s, Slot::Subquery(_))),
    "decorrelated subquery slot must be retired"
  );
  // Both ord_line columns referenced by the aggregate (ol_amount=ColId(4)) and filter (ol_delivered=ColId(5)) must survive.
  let ord_line_scan = plan
    .node_li
    .iter()
    .find_map(|n| match n {
      PlanNode::Scan(s) if s.table_id == TableId::new(3) => Some(s),
      _ => None,
    })
    .ok_or("missing ord_line scan")?;
  let kept_cols =
    &plan.col_ref_li[ord_line_scan.col_li.start as usize..ord_line_scan.col_li.end as usize];
  assert!(
    kept_cols.contains(&ColId::new(4)),
    "ol_amount (ColId 4) was mistakenly pruned from ord_line: {kept_cols:?}"
  );
  assert!(
    kept_cols.contains(&ColId::new(5)),
    "ol_delivered (ColId 5) was mistakenly pruned from ord_line: {kept_cols:?}"
  );
  Ok(())
}

#[test]
fn exists_projection_cast_requires_lossless_widening() -> TestResult {
  // Casting text to int4 can raise on a matched row and must not be dropped.
  let mut plan = PlanIr::new();
  let outer = push_scan(&mut plan, 1, &[1, 2], None)?;
  let inner_key = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, true))?;
  let outer_ref = push_outer_ref(&mut plan, 1, 0, SqlType::Int8)?;
  let corr = push_eq(&mut plan, inner_key, outer_ref)?;
  let inner = push_scan(&mut plan, 2, &[1, 2], Some(corr))?;
  let bad = plan.push_expr(ExprNode::Text("bad"), ty(SqlType::Text, false))?;
  let cast = plan.push_expr(
    ExprNode::Cast {
      arg: bad,
      to: SqlType::Int4,
      type_mod: -1,
    },
    ty(SqlType::Int4, true),
  )?;
  let item = plan.push_project_item(ProjectItem {
    expr: cast,
    name_id: 0,
  })?;
  let proj = plan.push_node(PlanNode::Project {
    input: inner,
    item_li: item..item + 1,
  })?;
  let exists = push_exists_slot(&mut plan, proj)?;
  let root = plan.push_node(PlanNode::Filter {
    input: outer,
    pred: exists,
  })?;
  let mut plan = plan.with_root(root);
  assert!(
    !OptimizerPipeline::decorrelate(&mut plan),
    "EXISTS projection with throwing text->int4 cast must not decorrelate"
  );
  assert!(matches!(
    plan.node(plan.root()),
    Some(PlanNode::Filter { .. })
  ));
  assert!(
    plan
      .slot_li
      .iter()
      .any(|slot| matches!(slot, Slot::Subquery(_)))
  );

  // A lossless widening cast in the projection still decorrelates.
  let mut widen = PlanIr::new();
  let outer = push_scan(&mut widen, 1, &[1, 2], None)?;
  let inner_key = widen.push_expr(ExprNode::Column(1), ty(SqlType::Int8, true))?;
  let outer_ref = push_outer_ref(&mut widen, 1, 0, SqlType::Int8)?;
  let corr = push_eq(&mut widen, inner_key, outer_ref)?;
  let inner = push_scan(&mut widen, 2, &[1, 2], Some(corr))?;
  let narrow = widen.push_expr(ExprNode::Column(0), ty(SqlType::Int4, true))?;
  let cast = widen.push_expr(
    ExprNode::Cast {
      arg: narrow,
      to: SqlType::Int8,
      type_mod: -1,
    },
    ty(SqlType::Int8, true),
  )?;
  let item = widen.push_project_item(ProjectItem {
    expr: cast,
    name_id: 0,
  })?;
  let proj = widen.push_node(PlanNode::Project {
    input: inner,
    item_li: item..item + 1,
  })?;
  let exists = push_exists_slot(&mut widen, proj)?;
  let root = widen.push_node(PlanNode::Filter {
    input: outer,
    pred: exists,
  })?;
  let mut widen = widen.with_root(root);
  assert!(OptimizerPipeline::decorrelate(&mut widen));
  let PlanNode::Join(join) = widen.node(widen.root()).ok_or("missing root")? else {
    return Err("expected SemiJoin for lossless widening projection".into());
  };
  assert_eq!(join.kind, JoinKind::Semi);
  Ok(())
}
