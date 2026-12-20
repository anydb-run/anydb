//! Logical predicate pushdown through `Project`, `Aggregate`, `Window` and
//! `UNION ALL`, including the conservative safety guards.

use core::ops::Range;
use std::error;

use anydb_base::{ColId, KeyRange, SqlType, TableId};
use anydb_expr::{BinaryOp, ExprId, ExprNode, FuncId};
use anydb_plan::{
  ExprTy, PlanId, PlanIr, PlanNode, ProjectItem,
  ir::{
    AggFunc, AggItem, AggregateNode, ScanNode, Slot, SortKey, SubqueryKind, SubqueryRef,
    WindowFunc, WindowItem, WindowNode,
  },
  opt::{OptimizerPipeline, predicate_pushdown::push_predicate_down},
};
use anydb_sql_ir::{NullOrder, SetOpKind, SortDir};

type TestResult = Result<(), Box<dyn error::Error>>;

const BOOL_TY: ExprTy = ExprTy {
  sql_type: SqlType::Bool,
  nullable: true,
};
const INT8_TY: ExprTy = ExprTy {
  sql_type: SqlType::Int8,
  nullable: true,
};
const INT4_TY: ExprTy = ExprTy {
  sql_type: SqlType::Int4,
  nullable: true,
};
const FLOAT8_TY: ExprTy = ExprTy {
  sql_type: SqlType::Float8,
  nullable: true,
};
const TEXT_TY: ExprTy = ExprTy {
  sql_type: SqlType::Text,
  nullable: true,
};

fn scan(plan: &mut PlanIr, col_len: u32) -> Result<PlanId, Box<dyn error::Error>> {
  let start = u32::try_from(plan.col_ref_li.len())?;
  for idx in 1..=col_len {
    plan.push_col_ref(ColId::new(idx))?;
  }
  let end = u32::try_from(plan.col_ref_li.len())?;
  Ok(plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(1),
    schema_sig: 1,
    scope_id: None,
    col_li: start..end,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: Default::default(),
    order_li: Vec::new(),
  })))?)
}

fn col(plan: &mut PlanIr, slot: u32, ty: ExprTy) -> Result<ExprId, Box<dyn error::Error>> {
  Ok(plan.push_expr(ExprNode::Column(slot), ty)?)
}

fn lit_i8(plan: &mut PlanIr, value: i64) -> Result<ExprId, Box<dyn error::Error>> {
  Ok(plan.push_expr(ExprNode::Int8(value), INT8_TY)?)
}

fn project(
  plan: &mut PlanIr,
  input: PlanId,
  expr_li: &[ExprId],
) -> Result<PlanId, Box<dyn error::Error>> {
  let start = plan.mark_project_item();
  for &expr in expr_li {
    plan.push_project_item(ProjectItem { expr, name_id: 0 })?;
  }
  let item_li = plan.project_range_tail(start)?;
  Ok(plan.push_node(PlanNode::Project { input, item_li })?)
}

fn filter(plan: &mut PlanIr, input: PlanId, pred: ExprId) -> Result<PlanId, Box<dyn error::Error>> {
  Ok(plan.push_node(PlanNode::Filter { input, pred })?)
}

fn compare(
  plan: &mut PlanIr,
  op: BinaryOp,
  left: ExprId,
  right: ExprId,
) -> Result<ExprId, Box<dyn error::Error>> {
  Ok(plan.push_expr(ExprNode::Binary { op, left, right }, BOOL_TY)?)
}

fn and(plan: &mut PlanIr, left: ExprId, right: ExprId) -> Result<ExprId, Box<dyn error::Error>> {
  Ok(plan.push_expr(ExprNode::And(left, right), BOOL_TY)?)
}

fn eq_slot(plan: &mut PlanIr, slot: u32, value: i64) -> Result<ExprId, Box<dyn error::Error>> {
  let c = col(plan, slot, INT8_TY)?;
  let v = lit_i8(plan, value)?;
  compare(plan, BinaryOp::Eq, c, v)
}

fn setop(
  plan: &mut PlanIr,
  left: PlanId,
  right: PlanId,
  op: SetOpKind,
  all: bool,
) -> Result<PlanId, Box<dyn error::Error>> {
  Ok(plan.push_node(PlanNode::SetOp {
    op,
    all,
    left,
    right,
  })?)
}

fn collect_cols(plan: &PlanIr, id: ExprId, out: &mut Vec<u32>) {
  let Some(node) = plan.expr_node_li.get(id.index()) else {
    return;
  };
  match node {
    ExprNode::Column(slot) => out.push(*slot),
    ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
      collect_cols(plan, *arg, out);
    }
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => {
      collect_cols(plan, *left, out);
      collect_cols(plan, *right, out);
    }
    ExprNode::Case { when_li, default } => {
      for index in when_li.start as usize..when_li.end as usize {
        if let Some(&arg) = plan.expr_arg_li.get(index) {
          collect_cols(plan, arg, out);
        }
      }
      collect_cols(plan, *default, out);
    }
    ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
      for index in range.start as usize..range.end as usize {
        if let Some(&arg) = plan.expr_arg_li.get(index) {
          collect_cols(plan, arg, out);
        }
      }
    }
    _ => {}
  }
}

fn slots_of(plan: &PlanIr, expr: ExprId) -> Vec<u32> {
  let mut out = Vec::new();
  collect_cols(plan, expr, &mut out);
  out.sort_unstable();
  out.dedup();
  out
}

fn conj_li(plan: &PlanIr, root: ExprId) -> Vec<ExprId> {
  let mut out = Vec::new();
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    match plan.expr_node_li.get(id.index()) {
      Some(ExprNode::And(left, right)) => {
        stack.push(*left);
        stack.push(*right);
      }
      Some(_) => out.push(id),
      None => {}
    }
  }
  out.reverse();
  out
}

#[test]
fn filter_pushes_through_project_and_enables_range_prune() -> TestResult {
  let mut plan = PlanIr::new();
  let input = scan(&mut plan, 2)?;
  let c0 = col(&mut plan, 0, INT8_TY)?;
  let c1 = col(&mut plan, 1, INT8_TY)?;
  let project_id = project(&mut plan, input, &[c0, c1])?;
  let pred = eq_slot(&mut plan, 0, 5)?;
  let root = filter(&mut plan, project_id, pred)?;
  plan.root = root;

  assert!(OptimizerPipeline::push_predicate_down(&mut plan));
  let PlanNode::Project { input: pushed, .. } = plan.node(plan.root).cloned().expect("project")
  else {
    panic!("root must be the projection after full pushdown");
  };
  let PlanNode::Filter {
    input: scan_id,
    pred: pushed_pred,
  } = plan.node(pushed).cloned().expect("filter under project")
  else {
    panic!("pushed filter expected under projection");
  };
  assert_eq!(slots_of(&plan, pushed_pred), vec![0]);
  assert!(matches!(plan.node(scan_id), Some(PlanNode::Scan(_))));

  let pruned = OptimizerPipeline::scan_range(&plan.as_ref(), Some(pushed_pred), 0, None)?;
  assert_eq!(pruned.range_li.len(), 1);
  assert_ne!(pruned.range_li[0], KeyRange::all());
  assert!(!pruned.range_li[0].is_empty());
  Ok(())
}

#[test]
fn project_remaps_output_slot_to_input_slot() -> TestResult {
  let mut plan = PlanIr::new();
  let input = scan(&mut plan, 2)?;
  // Output slot 0 reads input slot 1, output slot 1 reads input slot 0.
  let c1 = col(&mut plan, 1, INT8_TY)?;
  let c0 = col(&mut plan, 0, INT8_TY)?;
  let project_id = project(&mut plan, input, &[c1, c0])?;
  let pred = eq_slot(&mut plan, 0, 5)?;
  let root = filter(&mut plan, project_id, pred)?;
  plan.root = root;

  assert!(push_predicate_down(&mut plan));
  let PlanNode::Project { input: pushed, .. } = plan.node(plan.root).cloned().expect("project")
  else {
    panic!("project expected");
  };
  let PlanNode::Filter {
    pred: pushed_pred, ..
  } = plan.node(pushed).cloned().expect("filter under project")
  else {
    panic!("filter expected");
  };
  assert_eq!(slots_of(&plan, pushed_pred), vec![1]);
  Ok(())
}

#[test]
fn project_non_pure_column_blocks_only_that_column() -> TestResult {
  // Expression item blocks predicates on its output, pure item still pushes.
  let mut plan = PlanIr::new();
  let input = scan(&mut plan, 2)?;
  let c0 = col(&mut plan, 0, INT8_TY)?;
  let zero = lit_i8(&mut plan, 0)?;
  let add = compare_or_expr(&mut plan, BinaryOp::Add, c0, zero)?;
  let c1 = col(&mut plan, 1, INT8_TY)?;
  let project_id = project(&mut plan, input, &[add, c1])?;
  let pred = eq_slot(&mut plan, 0, 5)?;
  let root = filter(&mut plan, project_id, pred)?;
  plan.root = root;
  let before = plan.node_li.len();
  assert!(!push_predicate_down(&mut plan));
  assert_eq!(plan.node_li.len(), before);
  assert!(matches!(
    plan.node(plan.root),
    Some(PlanNode::Filter { .. })
  ));

  // Predicate on the pure mapped column still pushes.
  let mut plan2 = PlanIr::new();
  let input = scan(&mut plan2, 2)?;
  let c0 = col(&mut plan2, 0, INT8_TY)?;
  let zero = lit_i8(&mut plan2, 0)?;
  let add = compare_or_expr(&mut plan2, BinaryOp::Add, c0, zero)?;
  let c1 = col(&mut plan2, 1, INT8_TY)?;
  let project_id = project(&mut plan2, input, &[add, c1])?;
  let pred = eq_slot(&mut plan2, 1, 5)?;
  let root = filter(&mut plan2, project_id, pred)?;
  plan2.root = root;
  assert!(push_predicate_down(&mut plan2));
  let PlanNode::Project { input: pushed, .. } = plan2.node(plan2.root).cloned().expect("project")
  else {
    panic!("project expected");
  };
  assert!(matches!(plan2.node(pushed), Some(PlanNode::Filter { .. })));
  Ok(())
}

fn compare_or_expr(
  plan: &mut PlanIr,
  op: BinaryOp,
  left: ExprId,
  right: ExprId,
) -> Result<ExprId, Box<dyn error::Error>> {
  Ok(plan.push_expr(ExprNode::Binary { op, left, right }, INT8_TY)?)
}

#[test]
fn project_with_subquery_or_srf_blocks_pushdown() -> TestResult {
  // Subquery in any projection item blocks the whole projection.
  let mut plan = PlanIr::new();
  let input = scan(&mut plan, 2)?;
  let sub_plan = plan.push_node(PlanNode::SingleRow)?;
  let sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
    plan: sub_plan,
    kind: SubqueryKind::Scalar,
    left_li: 0..0,
    elem_ty: SqlType::Int8,
  }))?;
  let sub_expr = plan.push_expr(ExprNode::Param(sub_slot), INT8_TY)?;
  let c0 = col(&mut plan, 0, INT8_TY)?;
  let project_id = project(&mut plan, input, &[c0, sub_expr])?;
  let pred = eq_slot(&mut plan, 0, 5)?;
  let root = filter(&mut plan, project_id, pred)?;
  plan.root = root;
  let before = plan.node_li.len();
  assert!(!push_predicate_down(&mut plan));
  assert_eq!(plan.node_li.len(), before);
  assert!(matches!(
    plan.node(plan.root),
    Some(PlanNode::Filter { .. })
  ));

  // SRF projection item blocks the whole projection as well.
  let mut plan = PlanIr::new();
  let input = scan(&mut plan, 2)?;
  let c0 = col(&mut plan, 0, INT8_TY)?;
  let srf = col(&mut plan, 1, INT8_TY)?;
  plan.mark_set_returning(srf)?;
  let project_id = project(&mut plan, input, &[c0, srf])?;
  let pred = eq_slot(&mut plan, 0, 5)?;
  let root = filter(&mut plan, project_id, pred)?;
  plan.root = root;
  let before = plan.node_li.len();
  assert!(!push_predicate_down(&mut plan));
  assert_eq!(plan.node_li.len(), before);
  assert!(matches!(
    plan.node(plan.root),
    Some(PlanNode::Filter { .. })
  ));
  Ok(())
}

#[test]
fn filter_pushes_into_both_union_all_branches() -> TestResult {
  let mut plan = PlanIr::new();
  let left = scan(&mut plan, 2)?;
  let right = scan(&mut plan, 2)?;
  let union_id = setop(&mut plan, left, right, SetOpKind::Union, true)?;
  let p0 = eq_slot(&mut plan, 0, 5)?;
  let p1 = eq_slot(&mut plan, 1, 2)?;
  let pred = and(&mut plan, p0, p1)?;
  let root = filter(&mut plan, union_id, pred)?;
  plan.root = root;

  assert!(push_predicate_down(&mut plan));
  let PlanNode::SetOp { left, right, .. } = plan.node(plan.root).cloned().expect("setop") else {
    panic!("root must be union all after pushdown");
  };
  for branch in [left, right] {
    let PlanNode::Filter { pred, .. } = plan.node(branch).cloned().expect("branch filter") else {
      panic!("branch filter expected");
    };
    assert_eq!(slots_of(&plan, pred), vec![0, 1]);
    assert_eq!(conj_li(&plan, pred).len(), 2);
  }
  let before = plan.node_li.len();
  assert!(!push_predicate_down(&mut plan));
  assert_eq!(plan.node_li.len(), before);
  Ok(())
}

#[test]
fn guard_rejects_non_union_all_and_recursive_setops() -> TestResult {
  for (op, all) in [
    (SetOpKind::Union, false),
    (SetOpKind::Intersect, true),
    (SetOpKind::Intersect, false),
    (SetOpKind::Except, true),
    (SetOpKind::Except, false),
  ] {
    let mut plan = PlanIr::new();
    let left = scan(&mut plan, 1)?;
    let right = scan(&mut plan, 1)?;
    let set = setop(&mut plan, left, right, op, all)?;
    let pred = eq_slot(&mut plan, 0, 5)?;
    let root = filter(&mut plan, set, pred)?;
    plan.root = root;
    let before = plan.node_li.len();
    assert!(
      !push_predicate_down(&mut plan),
      "must reject {op:?} all={all}"
    );
    assert_eq!(plan.node_li.len(), before);
    assert!(matches!(
      plan.node(plan.root),
      Some(PlanNode::Filter { .. })
    ));
  }

  let mut plan = PlanIr::new();
  let left = scan(&mut plan, 1)?;
  let right = scan(&mut plan, 1)?;
  let union_id = setop(&mut plan, left, right, SetOpKind::Union, true)?;
  let cte_ref = plan.push_node(PlanNode::CteRef(union_id))?;
  plan.mark_recursive_cte(union_id, cte_ref);
  let pred = eq_slot(&mut plan, 0, 5)?;
  let root = filter(&mut plan, union_id, pred)?;
  plan.root = root;
  let before = plan.node_li.len();
  assert!(!push_predicate_down(&mut plan));
  assert_eq!(plan.node_li.len(), before);
  assert!(matches!(
    plan.node(plan.root),
    Some(PlanNode::Filter { .. })
  ));
  Ok(())
}

fn agg_item(
  plan: &mut PlanIr,
  func: AggFunc,
  arg: Option<ExprId>,
) -> Result<u32, Box<dyn error::Error>> {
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

fn aggregate(
  plan: &mut PlanIr,
  input: PlanId,
  group_expr_li: &[ExprId],
  grouping_set_li: Vec<Vec<u32>>,
  aggs: &[(AggFunc, Option<ExprId>)],
) -> Result<PlanId, Box<dyn error::Error>> {
  let group_start = plan.mark_expr_ref();
  for &expr in group_expr_li {
    plan.push_expr_ref(expr)?;
  }
  let group_li = plan.range_tail(group_start)?;
  let agg_start = plan.mark_agg_ref();
  for &(func, arg) in aggs {
    let idx = agg_item(plan, func, arg)?;
    plan.push_agg_ref(idx)?;
  }
  let agg_li = plan.agg_range_tail(agg_start)?;
  Ok(plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input,
    group_li,
    agg_li,
    having: None,
    grouping_set_li,
  })))?)
}

#[test]
fn filter_pushes_only_group_key_conjuncts_through_aggregate() -> TestResult {
  let mut plan = PlanIr::new();
  let input = scan(&mut plan, 2)?;
  let g0 = col(&mut plan, 0, INT8_TY)?;
  let g1 = col(&mut plan, 1, INT8_TY)?;
  let agg_id = aggregate(
    &mut plan,
    input,
    &[g0, g1],
    Vec::new(),
    &[(AggFunc::Count, None)],
  )?;
  // Output slots: 0 = group key 0, 1 = group key 1, 2 = aggregate result.
  let p0 = eq_slot(&mut plan, 0, 1)?;
  let agg_val = col(&mut plan, 2, INT8_TY)?;
  let two = lit_i8(&mut plan, 2)?;
  let p2 = compare(&mut plan, BinaryOp::Gt, agg_val, two)?;
  let pred = and(&mut plan, p0, p2)?;
  let root = filter(&mut plan, agg_id, pred)?;
  plan.root = root;

  assert!(push_predicate_down(&mut plan));
  let PlanNode::Filter {
    input: agg_root,
    pred: upper_pred,
  } = plan.node(plan.root).cloned().expect("upper filter")
  else {
    panic!("aggregate-result conjunct must stay above aggregate");
  };
  assert_eq!(slots_of(&plan, upper_pred), vec![2]);
  let PlanNode::Aggregate(agg) = plan.node(agg_root).cloned().expect("aggregate") else {
    panic!("aggregate expected");
  };
  let PlanNode::Filter {
    pred: pushed_pred, ..
  } = plan
    .node(agg.input)
    .cloned()
    .expect("filter under aggregate")
  else {
    panic!("pushed filter expected under aggregate");
  };
  assert_eq!(slots_of(&plan, pushed_pred), vec![0]);
  Ok(())
}

#[test]
fn guard_rejects_grouping_sets_empty_group_and_non_plain_keys() -> TestResult {
  // GROUPING SETS / ROLLUP / CUBE all populate grouping_set_li.
  for grouping_set_li in [
    vec![vec![0, 1], vec![0]],
    vec![vec![0], vec![1], vec![]],
    vec![vec![0, 1], vec![0], vec![1], vec![]],
  ] {
    let mut plan = PlanIr::new();
    let input = scan(&mut plan, 2)?;
    let g0 = col(&mut plan, 0, INT8_TY)?;
    let g1 = col(&mut plan, 1, INT8_TY)?;
    let agg_id = aggregate(
      &mut plan,
      input,
      &[g0, g1],
      grouping_set_li,
      &[(AggFunc::Count, None)],
    )?;
    let pred = eq_slot(&mut plan, 0, 1)?;
    let root = filter(&mut plan, agg_id, pred)?;
    plan.root = root;
    let before = plan.node_li.len();
    assert!(!push_predicate_down(&mut plan));
    assert_eq!(plan.node_li.len(), before);
    assert!(matches!(
      plan.node(plan.root),
      Some(PlanNode::Filter { .. })
    ));
  }

  // Empty grouping set: a global aggregate has no pushable group keys.
  let mut plan = PlanIr::new();
  let input = scan(&mut plan, 1)?;
  let agg_id = aggregate(&mut plan, input, &[], Vec::new(), &[(AggFunc::Count, None)])?;
  let c0 = col(&mut plan, 0, INT8_TY)?;
  let zero = lit_i8(&mut plan, 0)?;
  let pred = compare(&mut plan, BinaryOp::Gt, c0, zero)?;
  let root = filter(&mut plan, agg_id, pred)?;
  plan.root = root;
  let before = plan.node_li.len();
  assert!(!push_predicate_down(&mut plan));
  assert_eq!(plan.node_li.len(), before);

  // Non-plain GROUP BY expression is not a plain column key.
  let mut plan = PlanIr::new();
  let input = scan(&mut plan, 1)?;
  let c0 = col(&mut plan, 0, INT8_TY)?;
  let zero = lit_i8(&mut plan, 0)?;
  let group_expr = compare_or_expr(&mut plan, BinaryOp::Add, c0, zero)?;
  let agg_id = aggregate(
    &mut plan,
    input,
    &[group_expr],
    Vec::new(),
    &[(AggFunc::Count, None)],
  )?;
  let pred = eq_slot(&mut plan, 0, 1)?;
  let root = filter(&mut plan, agg_id, pred)?;
  plan.root = root;
  let before = plan.node_li.len();
  assert!(!push_predicate_down(&mut plan));
  assert_eq!(plan.node_li.len(), before);
  Ok(())
}

#[path = "r7d25_predicate_pushdown_test/window_guard.rs"]
mod window_guard;
