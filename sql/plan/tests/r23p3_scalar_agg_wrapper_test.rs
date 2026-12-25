//! r23p3: scalar aggregate subquery decorrelation with pure deterministic
//! scalar wrapper expressions around a single `Slot::Aggregate`.

use core::error::Error;

use anydb_base::{ColId, SqlType, TableId, TierPolicy};
use anydb_catalog::TableMeta;
use anydb_expr::{BinaryOp, EvalPolicy, ExprId, ExprNode, FuncId, RoutineId, UnaryOp};
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, ExprTy, JoinNode, NoStatsCatalog, OuterRef, PlanId, PlanIr,
  PlanNode, ProjectItem, ScanNode, Slot, StmtKind, SubqueryKind, SubqueryRef,
  opt::{OptimizerPipeline, index_merge::TableMetaLookup},
};
use anydb_sql_ir::JoinKind;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

struct NoLookup;

impl TableMetaLookup for NoLookup {
  fn table_meta(&self, _id: TableId) -> Option<&TableMeta> {
    None
  }
}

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
    .push(Slot::OuterRef(OuterRef { depth, col_slot }));
  Ok(plan.push_expr(ExprNode::Param(slot), ty(sql_type, true))?)
}

fn push_scalar_slot(plan: &mut PlanIr, sub: PlanId, sql_type: SqlType) -> TestResult<ExprId> {
  let slot = u32::try_from(plan.slot_li.len())?;
  plan.slot_li.push(Slot::Subquery(SubqueryRef {
    plan: sub,
    kind: SubqueryKind::Scalar,
    left_li: 0..0,
    elem_ty: sql_type,
  }));
  Ok(plan.push_expr(ExprNode::Param(slot), ty(sql_type, true))?)
}

fn push_agg_item(plan: &mut PlanIr, func: AggFunc, arg: Option<ExprId>) -> TestResult<u32> {
  Ok(plan.push_agg_item(AggItem {
    func,
    arg,
    delim: None,
    distinct: false,
    filter: None,
    order_li: 0..0,
    within_group_dir: None,
  })?)
}

fn push_agg_slot(plan: &mut PlanIr, agg_item_idx: u32, agg_ty: ExprTy) -> TestResult<ExprId> {
  let slot = u32::try_from(plan.slot_li.len())?;
  plan.slot_li.push(Slot::Aggregate(agg_item_idx));
  Ok(plan.push_expr(ExprNode::Param(slot), agg_ty)?)
}

fn push_func(plan: &mut PlanIr, id: FuncId, args: &[ExprId], out_ty: ExprTy) -> TestResult<ExprId> {
  let start = u32::try_from(plan.expr_arg_li.len())?;
  plan.expr_arg_li.extend_from_slice(args);
  let end = u32::try_from(plan.expr_arg_li.len())?;
  Ok(plan.push_expr(
    ExprNode::FuncCall {
      id,
      arg_li: start..end,
    },
    out_ty,
  )?)
}

fn push_coalesce(plan: &mut PlanIr, args: &[ExprId], out_ty: ExprTy) -> TestResult<ExprId> {
  let start = u32::try_from(plan.expr_arg_li.len())?;
  plan.expr_arg_li.extend_from_slice(args);
  let end = u32::try_from(plan.expr_arg_li.len())?;
  Ok(plan.push_expr(ExprNode::Coalesce(start..end), out_ty)?)
}

/// Builds `SELECT outer.c0, (SELECT <build_wrapper(agg_expr)> FROM inner
/// WHERE inner.c0 = outer.c0) FROM outer`.
fn build_project_scalar_agg_plan(
  func: AggFunc,
  arg_nullable_ty: Option<SqlType>,
  agg_ty: ExprTy,
  build_wrapper: impl FnOnce(&mut PlanIr, ExprId) -> TestResult<ExprId>,
) -> TestResult<PlanIr> {
  let mut plan = PlanIr::new();
  let outer = push_scan(&mut plan, 1, &[1, 2], None)?;
  let inner_key = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, true))?;
  let inner_val = plan.push_expr(ExprNode::Column(1), ty(SqlType::Float8, true))?;
  let outer_key_ref = push_outer_ref(&mut plan, 1, 0, SqlType::Int8)?;
  let corr_eq = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: inner_key,
      right: outer_key_ref,
    },
    ty(SqlType::Bool, true),
  )?;
  let inner = push_scan(&mut plan, 2, &[1, 2], Some(corr_eq))?;
  let agg_arg = arg_nullable_ty.map(|_| inner_val);
  let agg_idx = push_agg_item(&mut plan, func, agg_arg)?;
  let agg_ref = plan.push_agg_ref(agg_idx)?;
  let agg_node = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: inner,
    group_li: 0..0,
    agg_li: agg_ref..agg_ref + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let agg_expr = push_agg_slot(&mut plan, agg_idx, agg_ty)?;
  let wrapped_expr = build_wrapper(&mut plan, agg_expr)?;
  let p_item = plan.push_project_item(ProjectItem {
    expr: wrapped_expr,
    name_id: 0,
  })?;
  let sub_proj = plan.push_node(PlanNode::Project {
    input: agg_node,
    item_li: p_item..p_item + 1,
  })?;
  let wrapped_sql_ty = plan.expr_ty(wrapped_expr).sql_type;
  let scalar = push_scalar_slot(&mut plan, sub_proj, wrapped_sql_ty)?;
  let outer_c0 = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, true))?;
  let i0 = plan.push_project_item(ProjectItem {
    expr: outer_c0,
    name_id: 0,
  })?;
  let i1 = plan.push_project_item(ProjectItem {
    expr: scalar,
    name_id: 0,
  })?;
  let root = plan.push_node(PlanNode::Project {
    input: outer,
    item_li: i0..i1 + 1,
  })?;
  Ok(plan.with_root(root))
}

fn build_scalar_agg_plan_with(
  agg_ty: ExprTy,
  build_item: impl FnOnce(&mut PlanIr, ExprId) -> TestResult<AggItem>,
  build_wrapper: impl FnOnce(&mut PlanIr, ExprId) -> TestResult<ExprId>,
) -> TestResult<PlanIr> {
  let mut plan = PlanIr::new();
  let outer = push_scan(&mut plan, 1, &[1, 2], None)?;
  let inner_key = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, true))?;
  let inner_val = plan.push_expr(ExprNode::Column(1), ty(SqlType::Float8, true))?;
  let outer_key_ref = push_outer_ref(&mut plan, 1, 0, SqlType::Int8)?;
  let corr_eq = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: inner_key,
      right: outer_key_ref,
    },
    ty(SqlType::Bool, true),
  )?;
  let inner = push_scan(&mut plan, 2, &[1, 2], Some(corr_eq))?;
  let item = build_item(&mut plan, inner_val)?;
  let agg_idx = plan.push_agg_item(item)?;
  let agg_ref = plan.push_agg_ref(agg_idx)?;
  let agg_node = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: inner,
    group_li: 0..0,
    agg_li: agg_ref..agg_ref + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let agg_expr = push_agg_slot(&mut plan, agg_idx, agg_ty)?;
  let wrapped_expr = build_wrapper(&mut plan, agg_expr)?;
  let p_item = plan.push_project_item(ProjectItem {
    expr: wrapped_expr,
    name_id: 0,
  })?;
  let sub_proj = plan.push_node(PlanNode::Project {
    input: agg_node,
    item_li: p_item..p_item + 1,
  })?;
  let wrapped_sql_ty = plan.expr_ty(wrapped_expr).sql_type;
  let scalar = push_scalar_slot(&mut plan, sub_proj, wrapped_sql_ty)?;
  let outer_c0 = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, true))?;
  let i0 = plan.push_project_item(ProjectItem {
    expr: outer_c0,
    name_id: 0,
  })?;
  let i1 = plan.push_project_item(ProjectItem {
    expr: scalar,
    name_id: 0,
  })?;
  let root = plan.push_node(PlanNode::Project {
    input: outer,
    item_li: i0..i1 + 1,
  })?;
  Ok(plan.with_root(root))
}

fn agg_item_with(func: AggFunc, arg: Option<ExprId>) -> AggItem {
  AggItem {
    func,
    arg,
    delim: None,
    distinct: false,
    filter: None,
    order_li: 0..0,
    within_group_dir: None,
  }
}

fn find_left_join(plan: &PlanIr, start: PlanId) -> Option<&JoinNode> {
  let mut stack = vec![start];
  while let Some(id) = stack.pop() {
    match plan.node(id) {
      Some(PlanNode::Join(j)) => {
        if j.kind == JoinKind::Left {
          return Some(j);
        }
        stack.push(j.left);
        stack.push(j.right);
      }
      Some(PlanNode::Project { input, .. } | PlanNode::Filter { input, .. }) => {
        stack.push(*input);
      }
      _ => {}
    }
  }
  None
}

fn assert_no_subquery_slots(plan: &PlanIr) {
  assert!(
    plan.slot_li.iter().all(|s| !matches!(s, Slot::Subquery(_))),
    "expected zero residual Slot::Subquery, found {:?}",
    plan.slot_li
  );
}

fn assert_coalesce_zero(plan: &PlanIr, expr: ExprId, expected_col: u32) -> TestResult {
  let pref = plan.as_ref();
  let Some(ExprNode::Coalesce(range)) = pref.expr.node(expr) else {
    return Err(
      format!(
        "expected COALESCE(col({expected_col}), 0), got {:?}",
        pref.expr.node(expr)
      )
      .into(),
    );
  };
  let args = pref
    .expr
    .arg_slice(range.clone())
    .ok_or("missing coalesce args")?;
  assert_eq!(args.len(), 2);
  assert!(matches!(pref.expr.node(args[0]), Some(ExprNode::Column(c)) if *c == expected_col));
  assert!(matches!(pref.expr.node(args[1]), Some(ExprNode::Int8(0))));
  Ok(())
}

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

#[test]
fn unsafe_wrappers_are_rejected_without_mutating_plan() -> TestResult {
  // 1. Multiple aggregates: AVG(x) + SUM(x)
  {
    let mut plan = PlanIr::new();
    let outer = push_scan(&mut plan, 1, &[1, 2], None)?;
    let inner_key = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, true))?;
    let inner_val = plan.push_expr(ExprNode::Column(1), ty(SqlType::Float8, true))?;
    let outer_ref = push_outer_ref(&mut plan, 1, 0, SqlType::Int8)?;
    let corr_eq = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: inner_key,
        right: outer_ref,
      },
      ty(SqlType::Bool, true),
    )?;
    let inner = push_scan(&mut plan, 2, &[1, 2], Some(corr_eq))?;
    let avg_idx = push_agg_item(&mut plan, AggFunc::Avg, Some(inner_val))?;
    let sum_idx = push_agg_item(&mut plan, AggFunc::Sum, Some(inner_val))?;
    let r0 = plan.push_agg_ref(avg_idx)?;
    let _r1 = plan.push_agg_ref(sum_idx)?;
    let agg_node = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
      input: inner,
      group_li: 0..0,
      agg_li: r0..r0 + 2,
      having: None,
      grouping_set_li: Vec::new(),
    })))?;
    let a0 = push_agg_slot(&mut plan, avg_idx, ty(SqlType::Float8, true))?;
    let a1 = push_agg_slot(&mut plan, sum_idx, ty(SqlType::Float8, true))?;
    let sum_expr = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Add,
        left: a0,
        right: a1,
      },
      ty(SqlType::Float8, true),
    )?;
    let pi = plan.push_project_item(ProjectItem {
      expr: sum_expr,
      name_id: 0,
    })?;
    let sub_proj = plan.push_node(PlanNode::Project {
      input: agg_node,
      item_li: pi..pi + 1,
    })?;
    let scalar = push_scalar_slot(&mut plan, sub_proj, SqlType::Float8)?;
    let i0 = plan.push_project_item(ProjectItem {
      expr: scalar,
      name_id: 0,
    })?;
    let root = plan.push_node(PlanNode::Project {
      input: outer,
      item_li: i0..i0 + 1,
    })?;
    let mut plan = plan.with_root(root);
    let before = plan.node_li.len();
    assert!(!OptimizerPipeline::decorrelate(&mut plan));
    assert_eq!(plan.node_li.len(), before);
  }

  // 2. Column ref inside wrapper: AVG(x) + Column(0)
  let mut with_col = build_project_scalar_agg_plan(
    AggFunc::Avg,
    Some(SqlType::Float8),
    ty(SqlType::Float8, true),
    |p, agg| {
      let col = p.push_expr(ExprNode::Column(0), ty(SqlType::Float8, true))?;
      Ok(p.push_expr(
        ExprNode::Binary {
          op: BinaryOp::Add,
          left: agg,
          right: col,
        },
        ty(SqlType::Float8, true),
      )?)
    },
  )?;
  assert!(!OptimizerPipeline::decorrelate(&mut with_col));

  // 3. OuterRef inside wrapper: AVG(x) + outer.c1
  let mut with_outer = build_project_scalar_agg_plan(
    AggFunc::Avg,
    Some(SqlType::Float8),
    ty(SqlType::Float8, true),
    |p, agg| {
      let oref = push_outer_ref(p, 1, 1, SqlType::Float8)?;
      Ok(p.push_expr(
        ExprNode::Binary {
          op: BinaryOp::Add,
          left: agg,
          right: oref,
        },
        ty(SqlType::Float8, true),
      )?)
    },
  )?;
  assert!(!OptimizerPipeline::decorrelate(&mut with_outer));

  // 4. Nested Subquery inside wrapper
  let mut with_sub = build_project_scalar_agg_plan(
    AggFunc::Avg,
    Some(SqlType::Float8),
    ty(SqlType::Float8, true),
    |p, agg| {
      let s = push_scan(p, 99, &[1], None)?;
      let nested = push_scalar_slot(p, s, SqlType::Float8)?;
      Ok(p.push_expr(
        ExprNode::Binary {
          op: BinaryOp::Add,
          left: agg,
          right: nested,
        },
        ty(SqlType::Float8, true),
      )?)
    },
  )?;
  assert!(!OptimizerPipeline::decorrelate(&mut with_sub));

  // 5. Volatile FuncCall (Random), Stable FuncCall (Now), System FuncCall (ExtFunc), Fallible FuncCall (Abs)
  for func_id in [FuncId::Random, FuncId::Now, FuncId::ExtFunc, FuncId::Abs] {
    let mut bad_fn = build_project_scalar_agg_plan(
      AggFunc::Avg,
      Some(SqlType::Float8),
      ty(SqlType::Float8, true),
      |p, agg| {
        let call = push_func(p, func_id, &[], ty(SqlType::Float8, true))?;
        Ok(p.push_expr(
          ExprNode::Binary {
            op: BinaryOp::Add,
            left: agg,
            right: call,
          },
          ty(SqlType::Float8, true),
        )?)
      },
    )?;
    assert!(
      !OptimizerPipeline::decorrelate(&mut bad_fn),
      "expected {func_id:?} wrapper to be rejected"
    );
  }

  // 6. SqlUdf inside wrapper
  let mut with_udf = build_project_scalar_agg_plan(
    AggFunc::Avg,
    Some(SqlType::Float8),
    ty(SqlType::Float8, true),
    |p, agg| {
      let rid = RoutineId::new(1).ok_or("invalid routine id")?;
      let udf = p.push_expr(ExprNode::SqlUdf(rid), ty(SqlType::Float8, true))?;
      Ok(p.push_expr(
        ExprNode::Binary {
          op: BinaryOp::Add,
          left: agg,
          right: udf,
        },
        ty(SqlType::Float8, true),
      )?)
    },
  )?;
  assert!(!OptimizerPipeline::decorrelate(&mut with_udf));

  // 7. Constant-only wrapper without referencing Slot::Aggregate
  let mut const_only = build_project_scalar_agg_plan(
    AggFunc::Avg,
    Some(SqlType::Float8),
    ty(SqlType::Float8, true),
    |p, _agg| Ok(p.push_expr(ExprNode::Int8(42), ty(SqlType::Int8, false))?),
  )?;
  assert!(!OptimizerPipeline::decorrelate(&mut const_only));

  Ok(())
}

#[test]
fn scalar_agg_project_column_zero_decorrelates() -> TestResult {
  let mut plan = PlanIr::new();
  let outer = push_scan(&mut plan, 1, &[1, 2], None)?;
  let inner_key = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, true))?;
  let outer_ref = push_outer_ref(&mut plan, 1, 0, SqlType::Int8)?;
  let corr_eq = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: inner_key,
      right: outer_ref,
    },
    ty(SqlType::Bool, true),
  )?;
  let inner = push_scan(&mut plan, 2, &[1, 2], Some(corr_eq))?;
  let agg_arg = plan.push_expr(ExprNode::Column(1), ty(SqlType::Float8, true))?;
  let agg_idx = push_agg_item(&mut plan, AggFunc::Avg, Some(agg_arg))?;
  let agg_ref = plan.push_agg_ref(agg_idx)?;
  let agg_node = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: inner,
    group_li: 0..0,
    agg_li: agg_ref..agg_ref + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let col_zero = plan.push_expr(ExprNode::Column(0), ty(SqlType::Float8, true))?;
  let p_item = plan.push_project_item(ProjectItem {
    expr: col_zero,
    name_id: 0,
  })?;
  let sub_proj = plan.push_node(PlanNode::Project {
    input: agg_node,
    item_li: p_item..p_item + 1,
  })?;
  let scalar = push_scalar_slot(&mut plan, sub_proj, SqlType::Float8)?;
  let outer_c0 = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, true))?;
  let i0 = plan.push_project_item(ProjectItem {
    expr: outer_c0,
    name_id: 0,
  })?;
  let i1 = plan.push_project_item(ProjectItem {
    expr: scalar,
    name_id: 0,
  })?;
  let root = plan.push_node(PlanNode::Project {
    input: outer,
    item_li: i0..i1 + 1,
  })?;
  let mut plan = plan.with_root(root);
  assert!(OptimizerPipeline::decorrelate(&mut plan));
  assert_no_subquery_slots(&plan);
  let join = find_left_join(&plan, plan.root())
    .ok_or("Column(0) scalar aggregate must lower to a Left Join")?;
  assert_eq!(join.kind, JoinKind::Left);
  assert!(matches!(
    plan.node(join.right),
    Some(PlanNode::Aggregate(_))
  ));
  Ok(())
}

#[test]
fn impure_or_throwing_scalar_agg_items_and_wrappers_are_rejected() -> TestResult {
  let assert_rejected = |plan: &mut PlanIr, label: &str| {
    assert!(
      !OptimizerPipeline::decorrelate(plan),
      "expected {label} to block scalar aggregate decorrelation"
    );
    assert!(
      plan
        .slot_li
        .iter()
        .any(|slot| matches!(slot, Slot::Subquery(_))),
      "{label}: subquery slot must remain"
    );
  };

  // Throwing division/modulo in the aggregate argument.
  for op in [BinaryOp::Div, BinaryOp::Mod] {
    let mut plan = build_scalar_agg_plan_with(
      ty(SqlType::Float8, true),
      move |p, inner_val| {
        let one = p.push_expr(ExprNode::Float8(1.0), ty(SqlType::Float8, false))?;
        let arg = p.push_expr(
          ExprNode::Binary {
            op,
            left: one,
            right: inner_val,
          },
          ty(SqlType::Float8, true),
        )?;
        Ok(agg_item_with(AggFunc::Sum, Some(arg)))
      },
      |_, agg| Ok(agg),
    )?;
    assert_rejected(&mut plan, "division/modulo aggregate argument");
  }

  // Volatile function in the aggregate argument: SUM(random()).
  let mut volatile_arg = build_scalar_agg_plan_with(
    ty(SqlType::Float8, true),
    |p, _inner_val| {
      let call = push_func(p, FuncId::Random, &[], ty(SqlType::Float8, true))?;
      Ok(agg_item_with(AggFunc::Sum, Some(call)))
    },
    |_, agg| Ok(agg),
  )?;
  assert_rejected(&mut volatile_arg, "volatile aggregate argument");

  // Side-effecting nextval() aggregate argument.
  let mut nextval_arg = build_scalar_agg_plan_with(
    ty(SqlType::Int8, true),
    |p, _inner_val| {
      let seq = p.push_expr(ExprNode::Text("seq_x"), ty(SqlType::Text, false))?;
      let call = push_func(p, FuncId::ExtFunc, &[seq], ty(SqlType::Int8, true))?;
      Ok(agg_item_with(AggFunc::Sum, Some(call)))
    },
    |_, agg| Ok(agg),
  )?;
  assert_rejected(&mut nextval_arg, "nextval aggregate argument");

  // User-defined function argument.
  let mut udf_arg = build_scalar_agg_plan_with(
    ty(SqlType::Float8, true),
    |p, _inner_val| {
      let rid = RoutineId::new(1).ok_or("invalid routine id")?;
      let udf = p.push_expr(ExprNode::SqlUdf(rid), ty(SqlType::Float8, true))?;
      Ok(agg_item_with(AggFunc::Sum, Some(udf)))
    },
    |_, agg| Ok(agg),
  )?;
  assert_rejected(&mut udf_arg, "UDF aggregate argument");

  // Throwing FILTER predicate.
  let mut throwing_filter = build_scalar_agg_plan_with(
    ty(SqlType::Float8, true),
    |p, inner_val| {
      let one = p.push_expr(ExprNode::Float8(1.0), ty(SqlType::Float8, false))?;
      let filter = p.push_expr(
        ExprNode::Binary {
          op: BinaryOp::Div,
          left: one,
          right: inner_val,
        },
        ty(SqlType::Bool, true),
      )?;
      let mut item = agg_item_with(AggFunc::Sum, Some(inner_val));
      item.filter = Some(filter);
      Ok(item)
    },
    |_, agg| Ok(agg),
  )?;
  assert_rejected(&mut throwing_filter, "throwing aggregate filter");

  // Throwing delimiter expression.
  let mut throwing_delim = build_scalar_agg_plan_with(
    ty(SqlType::Float8, true),
    |p, inner_val| {
      let one = p.push_expr(ExprNode::Float8(1.0), ty(SqlType::Float8, false))?;
      let delim = p.push_expr(
        ExprNode::Binary {
          op: BinaryOp::Div,
          left: one,
          right: inner_val,
        },
        ty(SqlType::Float8, true),
      )?;
      let mut item = agg_item_with(AggFunc::Sum, Some(inner_val));
      item.delim = Some(delim);
      Ok(item)
    },
    |_, agg| Ok(agg),
  )?;
  assert_rejected(&mut throwing_delim, "throwing aggregate delimiter");

  // Division in the scalar wrapper around the aggregate.
  let mut wrapper_div = build_project_scalar_agg_plan(
    AggFunc::Avg,
    Some(SqlType::Float8),
    ty(SqlType::Float8, true),
    |p, agg| {
      let two = p.push_expr(ExprNode::Float8(2.0), ty(SqlType::Float8, false))?;
      Ok(p.push_expr(
        ExprNode::Binary {
          op: BinaryOp::Div,
          left: agg,
          right: two,
        },
        ty(SqlType::Float8, true),
      )?)
    },
  )?;
  assert_rejected(&mut wrapper_div, "division scalar wrapper");

  // Narrowing cast in the scalar wrapper.
  let mut wrapper_narrow = build_project_scalar_agg_plan(
    AggFunc::Avg,
    Some(SqlType::Float8),
    ty(SqlType::Float8, true),
    |p, agg| {
      Ok(p.push_expr(
        ExprNode::Cast {
          arg: agg,
          to: SqlType::Int4,
          type_mod: -1,
        },
        ty(SqlType::Int4, true),
      )?)
    },
  )?;
  assert_rejected(&mut wrapper_narrow, "narrowing scalar wrapper cast");

  // Throwing expression inside an inner projection below the aggregate.
  let mut plan = PlanIr::new();
  let outer = push_scan(&mut plan, 1, &[1, 2], None)?;
  let inner_scan = push_scan(&mut plan, 2, &[1, 2], None)?;
  let key = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, true))?;
  let val = plan.push_expr(ExprNode::Column(1), ty(SqlType::Float8, true))?;
  let one = plan.push_expr(ExprNode::Float8(1.0), ty(SqlType::Float8, false))?;
  let div = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Div,
      left: one,
      right: val,
    },
    ty(SqlType::Float8, true),
  )?;
  let it0 = plan.push_project_item(ProjectItem {
    expr: key,
    name_id: 0,
  })?;
  let it1 = plan.push_project_item(ProjectItem {
    expr: div,
    name_id: 1,
  })?;
  let inner_proj = plan.push_node(PlanNode::Project {
    input: inner_scan,
    item_li: it0..it1 + 1,
  })?;
  let proj_key = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, true))?;
  let outer_ref = push_outer_ref(&mut plan, 1, 0, SqlType::Int8)?;
  let corr = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: proj_key,
      right: outer_ref,
    },
    ty(SqlType::Bool, true),
  )?;
  let inner_filter = plan.push_node(PlanNode::Filter {
    input: inner_proj,
    pred: corr,
  })?;
  let agg_arg = plan.push_expr(ExprNode::Column(1), ty(SqlType::Float8, true))?;
  let agg_idx = push_agg_item(&mut plan, AggFunc::Sum, Some(agg_arg))?;
  let agg_ref = plan.push_agg_ref(agg_idx)?;
  let agg_node = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: inner_filter,
    group_li: 0..0,
    agg_li: agg_ref..agg_ref + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let agg_expr = push_agg_slot(&mut plan, agg_idx, ty(SqlType::Float8, true))?;
  let p_item = plan.push_project_item(ProjectItem {
    expr: agg_expr,
    name_id: 0,
  })?;
  let sub_proj = plan.push_node(PlanNode::Project {
    input: agg_node,
    item_li: p_item..p_item + 1,
  })?;
  let scalar = push_scalar_slot(&mut plan, sub_proj, SqlType::Float8)?;
  let outer_c0 = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, true))?;
  let i0 = plan.push_project_item(ProjectItem {
    expr: outer_c0,
    name_id: 0,
  })?;
  let i1 = plan.push_project_item(ProjectItem {
    expr: scalar,
    name_id: 1,
  })?;
  let root = plan.push_node(PlanNode::Project {
    input: outer,
    item_li: i0..i1 + 1,
  })?;
  let mut inner_proj_plan = plan.with_root(root);
  assert_rejected(
    &mut inner_proj_plan,
    "throwing inner projection below aggregate",
  );

  Ok(())
}

#[test]
fn rl8_02_inner_overflow_prone_ops_do_not_decorrelate() -> TestResult {
  // 1. BinaryOp::{Add, Sub, Mul} inside SUM(s.a <op> s.b) must stay correlated.
  for op in [BinaryOp::Add, BinaryOp::Sub, BinaryOp::Mul] {
    let mut plan = build_scalar_agg_plan_with(
      ty(SqlType::Int8, true),
      move |p, inner_val| {
        let a = p.push_expr(ExprNode::Column(0), ty(SqlType::Int8, true))?;
        let arg = p.push_expr(
          ExprNode::Binary {
            op,
            left: a,
            right: inner_val,
          },
          ty(SqlType::Int8, true),
        )?;
        Ok(agg_item_with(AggFunc::Sum, Some(arg)))
      },
      |_, agg| Ok(agg),
    )?;
    assert!(
      !OptimizerPipeline::decorrelate(&mut plan),
      "inner aggregate arg {op:?} can overflow on unmatched groups"
    );
  }

  // 2. UnaryOp::Neg inside SUM(-s.a) must stay correlated (e.g. -i64::MIN).
  let mut neg_arg = build_scalar_agg_plan_with(
    ty(SqlType::Int8, true),
    |p, inner_val| {
      let arg = p.push_expr(
        ExprNode::Unary {
          op: UnaryOp::Neg,
          arg: inner_val,
        },
        ty(SqlType::Int8, true),
      )?;
      Ok(agg_item_with(AggFunc::Sum, Some(arg)))
    },
    |_, agg| Ok(agg),
  )?;
  assert!(!OptimizerPipeline::decorrelate(&mut neg_arg));

  // 3. Cast Uint128 -> Float4 inside SUM(CAST(u128_val AS float4)) overflows f32::MAX.
  let mut u128_cast = build_scalar_agg_plan_with(
    ty(SqlType::Float4, true),
    |p, _| {
      let col = p.push_expr(ExprNode::Column(1), ty(SqlType::Uint128, true))?;
      let cast = p.push_expr(
        ExprNode::Cast {
          arg: col,
          to: SqlType::Float4,
          type_mod: -1,
        },
        ty(SqlType::Float4, true),
      )?;
      Ok(agg_item_with(AggFunc::Sum, Some(cast)))
    },
    |_, agg| Ok(agg),
  )?;
  assert!(!OptimizerPipeline::decorrelate(&mut u128_cast));

  // 4. Local inner filter `(s.a + s.b) > 0` alongside correlation predicate.
  {
    let mut plan = PlanIr::new();
    let outer = push_scan(&mut plan, 1, &[1, 2], None)?;
    let ik = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, true))?;
    let ia = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int8, true))?;
    let oref = push_outer_ref(&mut plan, 1, 0, SqlType::Int8)?;
    let corr = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Eq,
        left: ik,
        right: oref,
      },
      ty(SqlType::Bool, true),
    )?;
    let add = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Add,
        left: ik,
        right: ia,
      },
      ty(SqlType::Int8, true),
    )?;
    let zero = plan.push_expr(ExprNode::Int8(0), ty(SqlType::Int8, false))?;
    let local_gt = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Gt,
        left: add,
        right: zero,
      },
      ty(SqlType::Bool, true),
    )?;
    let pred = plan.push_expr(ExprNode::And(corr, local_gt), ty(SqlType::Bool, true))?;
    let inner = push_scan(&mut plan, 2, &[1, 2], Some(pred))?;
    let agg_idx = push_agg_item(&mut plan, AggFunc::Sum, Some(ia))?;
    let agg_ref = plan.push_agg_ref(agg_idx)?;
    let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
      input: inner,
      group_li: 0..0,
      agg_li: agg_ref..agg_ref + 1,
      having: None,
      grouping_set_li: Vec::new(),
    })))?;
    let scalar = push_scalar_slot(&mut plan, agg, SqlType::Int8)?;
    let outer_c0 = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, true))?;
    let i0 = plan.push_project_item(ProjectItem {
      expr: outer_c0,
      name_id: 0,
    })?;
    let i1 = plan.push_project_item(ProjectItem {
      expr: scalar,
      name_id: 1,
    })?;
    let root = plan.push_node(PlanNode::Project {
      input: outer,
      item_li: i0..i1 + 1,
    })?;
    let mut filter_plan = plan.with_root(root);
    assert!(!OptimizerPipeline::decorrelate(&mut filter_plan));
  }

  // 5. Positive controls: COUNT(*) and bare SUM(s.a) still lower to Left Join.
  for (func, arg_ty) in [(AggFunc::Count, None), (AggFunc::Sum, Some(SqlType::Int8))] {
    let mut ok_plan = build_project_scalar_agg_plan(
      func,
      arg_ty,
      ty(SqlType::Int8, func != AggFunc::Count),
      |_, agg| Ok(agg),
    )?;
    assert!(OptimizerPipeline::decorrelate(&mut ok_plan));
    assert_no_subquery_slots(&ok_plan);
    assert!(find_left_join(&ok_plan, ok_plan.root()).is_some());
  }

  Ok(())
}
