use anydb_expr::{BinaryOp, ExprNode, FuncId, RoutineId, UnaryOp};
use anydb_plan::{
  AggFunc, AggregateNode, PlanIr, PlanNode, ProjectItem, Slot, opt::OptimizerPipeline,
};
use anydb_spi_type::SqlType;
use anydb_sql_ir::JoinKind;

use super::{
  TestResult, agg_item_with, assert_no_subquery_slots, build_project_scalar_agg_plan,
  build_scalar_agg_plan_with, find_left_join, push_agg_item, push_agg_slot, push_func,
  push_outer_ref, push_scalar_slot, push_scan, ty,
};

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
    let left_join = find_left_join(&ok_plan, ok_plan.root()).expect("left join");
    assert_eq!(left_join.kind, JoinKind::Left);
  }

  Ok(())
}
