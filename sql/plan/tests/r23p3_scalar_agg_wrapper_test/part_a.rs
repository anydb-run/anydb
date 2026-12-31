use anydb_expr::{BinaryOp, EvalPolicy, ExprNode, FuncId, UnaryOp};
use anydb_plan::{
  AggFunc, AggregateNode, NoStatsCatalog, PlanIr, PlanNode, ProjectItem, Slot, StmtKind,
  opt::OptimizerPipeline,
};
use anydb_spi_type::SqlType;
use anydb_sql_ir::JoinKind;

use super::{
  NoLookup, TestResult, assert_coalesce_zero, assert_no_subquery_slots,
  build_project_scalar_agg_plan, find_left_join, push_agg_item, push_agg_slot, push_coalesce,
  push_func, push_outer_ref, push_scalar_slot, push_scan, ty,
};

#[test]
fn scalar_avg_mul_constant_decorrelates_with_null_propagation() -> TestResult {
  let mut plan = build_project_scalar_agg_plan(
    AggFunc::Avg,
    Some(SqlType::Float8),
    ty(SqlType::Float8, true),
    |p, agg| {
      let c = p.push_expr(ExprNode::Float8(0.2), ty(SqlType::Float8, false))?;
      Ok(p.push_expr(
        ExprNode::Binary {
          op: BinaryOp::Mul,
          left: c,
          right: agg,
        },
        ty(SqlType::Float8, true),
      )?)
    },
  )?;

  assert!(OptimizerPipeline::decorrelate(&mut plan));
  assert_no_subquery_slots(&plan);

  let Some(PlanNode::Project { input, item_li }) = plan.node(plan.root()) else {
    return Err("expected root Project".into());
  };
  let Some(PlanNode::Join(join)) = plan.node(*input) else {
    return Err("expected Left Join under Project".into());
  };
  assert_eq!(join.kind, JoinKind::Left);
  assert!(matches!(
    plan.node(join.right),
    Some(PlanNode::Aggregate(_))
  ));

  let out_expr = plan.project_item_li[item_li.start as usize + 1].expr;
  let pref = plan.as_ref();
  let Some(ExprNode::Binary {
    op: BinaryOp::Mul,
    left,
    right,
  }) = pref.expr.node(out_expr)
  else {
    return Err(format!("expected 0.2 * agg_col, got {:?}", pref.expr.node(out_expr)).into());
  };
  assert!(matches!(pref.expr.node(*left), Some(ExprNode::Float8(v)) if (*v - 0.2).abs() < 1e-12));
  // outer width (2) + group col (1) + agg pos (0) = 3; no COALESCE wrapper for AVG.
  assert!(matches!(pref.expr.node(*right), Some(ExprNode::Column(3))));
  assert_eq!(plan.expr_ty(*right).sql_type, SqlType::Float8);
  assert!(plan.expr_ty(*right).nullable);
  Ok(())
}

#[test]
fn tpch_q17_shape_decorrelates_with_zero_residual_subquery() -> TestResult {
  // SELECT l_partkey, l_quantity, l_extendedprice FROM lineitem l1
  // WHERE l1.l_quantity < (
  //   SELECT 0.2 * AVG(l2.l_quantity) FROM lineitem l2 WHERE l2.l_partkey = l1.l_partkey
  // )
  let mut plan = PlanIr::new();
  let l1 = push_scan(&mut plan, 10, &[1, 2, 3], None)?;
  let l1_qty = plan.push_expr(ExprNode::Column(1), ty(SqlType::Float8, false))?;

  let l2_part = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, false))?;
  let l2_qty = plan.push_expr(ExprNode::Column(1), ty(SqlType::Float8, false))?;
  let outer_part = push_outer_ref(&mut plan, 1, 0, SqlType::Int8)?;
  let corr_eq = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: l2_part,
      right: outer_part,
    },
    ty(SqlType::Bool, true),
  )?;
  let l2 = push_scan(&mut plan, 10, &[1, 2], Some(corr_eq))?;
  let avg_idx = push_agg_item(&mut plan, AggFunc::Avg, Some(l2_qty))?;
  let avg_ref = plan.push_agg_ref(avg_idx)?;
  let sub_agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: l2,
    group_li: 0..0,
    agg_li: avg_ref..avg_ref + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let avg_expr = push_agg_slot(&mut plan, avg_idx, ty(SqlType::Float8, true))?;
  let factor = plan.push_expr(ExprNode::Float8(0.2), ty(SqlType::Float8, false))?;
  let threshold = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Mul,
      left: factor,
      right: avg_expr,
    },
    ty(SqlType::Float8, true),
  )?;
  let p_item = plan.push_project_item(ProjectItem {
    expr: threshold,
    name_id: 0,
  })?;
  let sub_proj = plan.push_node(PlanNode::Project {
    input: sub_agg,
    item_li: p_item..p_item + 1,
  })?;
  let scalar = push_scalar_slot(&mut plan, sub_proj, SqlType::Float8)?;
  let pred = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Lt,
      left: l1_qty,
      right: scalar,
    },
    ty(SqlType::Bool, true),
  )?;
  let root = plan.push_node(PlanNode::Filter { input: l1, pred })?;
  plan.root = root;
  plan.stmt_kind = StmtKind::Select;

  // Verify decorrelate pass directly first.
  let mut direct = plan.clone();
  assert!(OptimizerPipeline::decorrelate(&mut direct));
  assert_no_subquery_slots(&direct);
  let Some(join) = find_left_join(&direct, direct.root()) else {
    return Err("expected Left Join after q17 decorrelate".into());
  };
  assert!(matches!(
    direct.node(join.right),
    Some(PlanNode::Aggregate(_))
  ));
  let Some(PlanNode::Project { input: f_id, .. }) = direct.node(direct.root()) else {
    return Err("expected outer Project trimming agg columns".into());
  };
  let Some(PlanNode::Filter { pred: new_pred, .. }) = direct.node(*f_id) else {
    return Err("expected Filter with rewritten threshold".into());
  };
  let pref = direct.as_ref();
  let Some(ExprNode::Binary {
    op: BinaryOp::Lt,
    left: lhs,
    right: rhs,
  }) = pref.expr.node(*new_pred)
  else {
    return Err(
      format!(
        "expected l_quantity < 0.2 * agg, got {:?}",
        pref.expr.node(*new_pred)
      )
      .into(),
    );
  };
  assert!(matches!(pref.expr.node(*lhs), Some(ExprNode::Column(1))));
  let Some(ExprNode::Binary {
    op: BinaryOp::Mul,
    left: f,
    right: col,
  }) = pref.expr.node(*rhs)
  else {
    return Err(format!("expected 0.2 * Column(4), got {:?}", pref.expr.node(*rhs)).into());
  };
  assert!(matches!(pref.expr.node(*f), Some(ExprNode::Float8(v)) if (*v - 0.2).abs() < 1e-12));
  assert!(matches!(pref.expr.node(*col), Some(ExprNode::Column(4))));

  // Verify full optimizer pipeline leaves zero residual Slot::Subquery.
  let _ = OptimizerPipeline::optimize_full(
    &mut plan,
    EvalPolicy::PG,
    &NoStatsCatalog,
    None::<&NoLookup>,
  );
  assert_no_subquery_slots(&plan);
  Ok(())
}

#[test]
fn scalar_count_plus_one_wraps_count_with_coalesce_zero() -> TestResult {
  let mut plan =
    build_project_scalar_agg_plan(AggFunc::Count, None, ty(SqlType::Int8, false), |p, agg| {
      let one = p.push_expr(ExprNode::Int8(1), ty(SqlType::Int8, false))?;
      Ok(p.push_expr(
        ExprNode::Binary {
          op: BinaryOp::Add,
          left: agg,
          right: one,
        },
        ty(SqlType::Int8, false),
      )?)
    })?;

  assert!(OptimizerPipeline::decorrelate(&mut plan));
  assert_no_subquery_slots(&plan);
  let Some(PlanNode::Project { item_li, .. }) = plan.node(plan.root()) else {
    return Err("expected root Project".into());
  };
  let out_expr = plan.project_item_li[item_li.start as usize + 1].expr;
  let pref = plan.as_ref();
  let Some(ExprNode::Binary {
    op: BinaryOp::Add,
    left,
    right,
  }) = pref.expr.node(out_expr)
  else {
    return Err(
      format!(
        "expected COALESCE(col, 0) + 1, got {:?}",
        pref.expr.node(out_expr)
      )
      .into(),
    );
  };
  assert_coalesce_zero(&plan, *left, 3)?;
  assert!(matches!(pref.expr.node(*right), Some(ExprNode::Int8(1))));
  Ok(())
}

#[test]
fn scalar_sum_min_max_preserve_null_propagation() -> TestResult {
  for func in [AggFunc::Sum, AggFunc::Min, AggFunc::Max] {
    let mut plan = build_project_scalar_agg_plan(
      func,
      Some(SqlType::Float8),
      ty(SqlType::Float8, true),
      |p, agg| {
        let ten = p.push_expr(ExprNode::Float8(10.0), ty(SqlType::Float8, false))?;
        Ok(p.push_expr(
          ExprNode::Binary {
            op: BinaryOp::Add,
            left: agg,
            right: ten,
          },
          ty(SqlType::Float8, true),
        )?)
      },
    )?;

    assert!(OptimizerPipeline::decorrelate(&mut plan));
    assert_no_subquery_slots(&plan);
    let Some(PlanNode::Project { item_li, .. }) = plan.node(plan.root()) else {
      return Err("expected root Project".into());
    };
    let out_expr = plan.project_item_li[item_li.start as usize + 1].expr;
    let pref = plan.as_ref();
    let Some(ExprNode::Binary {
      op: BinaryOp::Add,
      left,
      right,
    }) = pref.expr.node(out_expr)
    else {
      return Err("expected agg_col + 10.0".into());
    };
    assert!(matches!(pref.expr.node(*left), Some(ExprNode::Column(3))));
    assert!(
      matches!(pref.expr.node(*right), Some(ExprNode::Float8(v)) if (*v - 10.0).abs() < 1e-12)
    );
  }
  Ok(())
}

#[test]
fn repeated_same_agg_slot_and_pure_wrappers_decorrelate() -> TestResult {
  // AVG(x) + AVG(x)
  let mut dup = build_project_scalar_agg_plan(
    AggFunc::Avg,
    Some(SqlType::Float8),
    ty(SqlType::Float8, true),
    |p, agg| {
      Ok(p.push_expr(
        ExprNode::Binary {
          op: BinaryOp::Add,
          left: agg,
          right: agg,
        },
        ty(SqlType::Float8, true),
      )?)
    },
  )?;
  assert!(OptimizerPipeline::decorrelate(&mut dup));
  assert_no_subquery_slots(&dup);
  let Some(PlanNode::Project { item_li, .. }) = dup.node(dup.root()) else {
    return Err("expected Project".into());
  };
  let out_expr = dup.project_item_li[item_li.start as usize + 1].expr;
  let pref = dup.as_ref();
  let Some(ExprNode::Binary {
    op: BinaryOp::Add,
    left,
    right,
  }) = pref.expr.node(out_expr)
  else {
    return Err("expected Column(3) + Column(3)".into());
  };
  assert!(matches!(pref.expr.node(*left), Some(ExprNode::Column(3))));
  assert!(matches!(pref.expr.node(*right), Some(ExprNode::Column(3))));

  // CASE WHEN COUNT(*) > 0 THEN -CAST(COUNT(*) AS float8) ELSE 0.0 END
  let mut complex =
    build_project_scalar_agg_plan(AggFunc::Count, None, ty(SqlType::Int8, false), |p, agg| {
      let zero_i = p.push_expr(ExprNode::Int8(0), ty(SqlType::Int8, false))?;
      let cond = p.push_expr(
        ExprNode::Binary {
          op: BinaryOp::Gt,
          left: agg,
          right: zero_i,
        },
        ty(SqlType::Bool, false),
      )?;
      let cast = p.push_expr(
        ExprNode::Cast {
          arg: agg,
          to: SqlType::Float8,
          type_mod: -1,
        },
        ty(SqlType::Float8, false),
      )?;
      let neg = p.push_expr(
        ExprNode::Unary {
          op: UnaryOp::Neg,
          arg: cast,
        },
        ty(SqlType::Float8, false),
      )?;
      let zero_f = p.push_expr(ExprNode::Float8(0.0), ty(SqlType::Float8, false))?;
      let start = u32::try_from(p.expr_arg_li.len())?;
      p.expr_arg_li.push(cond);
      p.expr_arg_li.push(neg);
      p.expr_arg_li.push(zero_f);
      let end = start + 2;
      let default = p.expr_arg_li[end as usize];
      Ok(p.push_expr(
        ExprNode::Case {
          when_li: start..end,
          default,
        },
        ty(SqlType::Float8, false),
      )?)
    })?;
  assert!(OptimizerPipeline::decorrelate(&mut complex));
  assert_no_subquery_slots(&complex);
  let Some(PlanNode::Project { item_li, .. }) = complex.node(complex.root()) else {
    return Err("expected Project".into());
  };
  let case_expr = complex.project_item_li[item_li.start as usize + 1].expr;
  let pref = complex.as_ref();
  let Some(ExprNode::Case { when_li, .. }) = pref.expr.node(case_expr) else {
    return Err("expected rewritten Case".into());
  };
  let pairs = pref
    .expr
    .arg_slice(when_li.clone())
    .ok_or("missing case args")?;
  assert_eq!(pairs.len(), 2);
  let Some(ExprNode::Binary {
    op: BinaryOp::Gt,
    left: cond_lhs,
    ..
  }) = pref.expr.node(pairs[0])
  else {
    return Err("expected COALESCE(col, 0) > 0".into());
  };
  assert_coalesce_zero(&complex, *cond_lhs, 3)?;

  // PureTotal FuncCall (Ceil) + Param multiplier
  let mut pure_fn = build_project_scalar_agg_plan(
    AggFunc::Avg,
    Some(SqlType::Float8),
    ty(SqlType::Float8, true),
    |p, agg| {
      let param_slot = u32::try_from(p.slot_li.len())?;
      p.slot_li.push(Slot::Param(1));
      let param = p.push_expr(ExprNode::Param(param_slot), ty(SqlType::Float8, false))?;
      let ceiled = push_func(p, FuncId::Ceil, &[agg], ty(SqlType::Float8, true))?;
      let fallback = p.push_expr(ExprNode::Float8(0.0), ty(SqlType::Float8, false))?;
      let coalesced = push_coalesce(p, &[ceiled, fallback], ty(SqlType::Float8, false))?;
      Ok(p.push_expr(
        ExprNode::Binary {
          op: BinaryOp::Mul,
          left: param,
          right: coalesced,
        },
        ty(SqlType::Float8, false),
      )?)
    },
  )?;
  assert!(OptimizerPipeline::decorrelate(&mut pure_fn));
  assert_no_subquery_slots(&pure_fn);
  Ok(())
}
