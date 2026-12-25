use anydb_base::{ColId, SqlType};
use anydb_expr::{BinaryOp, ColumnHint, ExprNode};
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, JoinNode, PlanIr, PlanNode, ProjectItem, Slot,
  opt::{
    ExistsPartialAggKind, ExistsPartialAggSpec, OptimizerPipeline, ReadStrategy, ScanPushdown,
  },
};
use anydb_sql_dialect::PgDialect;
use anydb_sql_ir::JoinKind;

use super::{
  TestResult, push_eq, push_exists_slot, push_outer_ref, push_scalar_slot, push_scan, ty,
};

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
        assert!(matches!(
          j.on.and_then(|id| plan.expr_ir().node(id)),
          Some(ExprNode::Binary {
            op: BinaryOp::Eq,
            ..
          })
        ));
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
