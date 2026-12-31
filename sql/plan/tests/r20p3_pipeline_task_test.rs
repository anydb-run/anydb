//! Regression tests for unified logical optimization pipeline (`r20p3`).

use std::error;

use anydb_base::{ColId, TableId, TierPolicy};
use anydb_expr::{BinaryOp, EvalPolicy, ExprId, ExprNode, FuncId};
use anydb_plan::{
  ExprTy, PlanId, PlanIr, PlanNode, ProjectItem, ScanNode, Slot, SubqueryKind, SubqueryRef,
  ir::CtePlan,
  opt::{OptimizerPipeline, expr_eq},
};
use anydb_spi_type::SqlType;

type TestResult = Result<(), Box<dyn error::Error>>;

const I8: ExprTy = ExprTy {
  sql_type: SqlType::Int8,
  nullable: false,
};
const BOOL: ExprTy = ExprTy {
  sql_type: SqlType::Bool,
  nullable: true,
};

fn add_scan(plan: &mut PlanIr, table_id: u64, col_cnt: u32) -> Result<PlanId, anydb_plan::Error> {
  let start = u32::try_from(plan.col_ref_li.len()).unwrap_or(0);
  for idx in 1..=col_cnt {
    plan.col_ref_li.push(ColId::new(idx));
  }
  let end = u32::try_from(plan.col_ref_li.len()).unwrap_or(0);
  plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(table_id),
    col_li: start..end,
    filter: None,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    order_li: Vec::new(),
    tier_policy: TierPolicy::HOT_ONLY,
    schema_sig: 0,
  })))
}

fn col_eq(plan: &mut PlanIr, slot: u32, value: i64) -> Result<ExprId, anydb_plan::Error> {
  let col = plan.push_expr(ExprNode::Column(slot), I8)?;
  let lit = plan.push_expr(ExprNode::Int8(value), I8)?;
  plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: col,
      right: lit,
    },
    BOOL,
  )
}

fn col_gt(plan: &mut PlanIr, slot: u32, value: i64) -> Result<ExprId, anydb_plan::Error> {
  let col = plan.push_expr(ExprNode::Column(slot), I8)?;
  let lit = plan.push_expr(ExprNode::Int8(value), I8)?;
  plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: col,
      right: lit,
    },
    BOOL,
  )
}

fn case_expr(
  plan: &mut PlanIr,
  slot: u32,
  arm_li: &[(i64, i64)],
  default_val: i64,
) -> Result<ExprId, anydb_plan::Error> {
  let start = plan.mark_expr_arg();
  for &(when_val, then_val) in arm_li {
    let when = col_eq(plan, slot, when_val)?;
    let then = plan.push_expr(ExprNode::Int8(then_val), I8)?;
    plan.push_expr_arg(when)?;
    plan.push_expr_arg(then)?;
  }
  let default = plan.push_expr(ExprNode::Int8(default_val), I8)?;
  let when_li = plan.expr_arg_range_tail(start)?;
  plan.push_expr(ExprNode::Case { when_li, default }, I8)
}

#[test]
fn single_table_pipeline_runs_factor_or_and_predicate_pushdown() -> TestResult {
  let mut plan = PlanIr::new();
  let scan = add_scan(&mut plan, 1, 3)?;
  // Project (col0, col1)
  let c0 = plan.push_expr(ExprNode::Column(0), I8)?;
  let c1 = plan.push_expr(ExprNode::Column(1), I8)?;
  let p0 = u32::try_from(plan.project_item_li.len())?;
  plan.project_item_li.push(ProjectItem {
    expr: c0,
    name_id: 0,
  });
  plan.project_item_li.push(ProjectItem {
    expr: c1,
    name_id: 0,
  });
  let proj = plan.push_node(PlanNode::Project {
    input: scan,
    item_li: p0..p0 + 2,
  })?;
  // (col0 = 1 AND col1 = 10) OR (col0 = 1 AND col1 = 20)
  let a = col_eq(&mut plan, 0, 1)?;
  let b = col_eq(&mut plan, 1, 10)?;
  let c = col_eq(&mut plan, 0, 1)?;
  let d = col_eq(&mut plan, 1, 20)?;
  let ab = plan.push_expr(ExprNode::And(a, b), BOOL)?;
  let cd = plan.push_expr(ExprNode::And(c, d), BOOL)?;
  let pred = plan.push_expr(ExprNode::Or(ab, cd), BOOL)?;
  let filter = plan.push_node(PlanNode::Filter { input: proj, pred })?;
  plan.root = filter;

  assert!(OptimizerPipeline::needs_logical_opt(&plan));
  let changed = OptimizerPipeline::optimize_logical(&mut plan, EvalPolicy::default());
  assert!(changed);

  // After OR factoring + predicate pushdown, the Filter sits below Project.
  assert!(matches!(
    plan.node(plan.root()),
    Some(PlanNode::Project { .. })
  ));
  Ok(())
}

#[test]
fn pipeline_decorrelates_and_pushes_predicates_in_subquery_and_cte() -> TestResult {
  let mut plan = PlanIr::new();

  // Inner subquery: Filter(c0 > 5) -> Project(c0, c1) -> Scan(t2)
  let inner_scan = add_scan(&mut plan, 2, 2)?;
  let ic0 = plan.push_expr(ExprNode::Column(0), I8)?;
  let ic1 = plan.push_expr(ExprNode::Column(1), I8)?;
  let ip0 = u32::try_from(plan.project_item_li.len())?;
  plan.project_item_li.push(ProjectItem {
    expr: ic0,
    name_id: 0,
  });
  plan.project_item_li.push(ProjectItem {
    expr: ic1,
    name_id: 0,
  });
  let inner_proj = plan.push_node(PlanNode::Project {
    input: inner_scan,
    item_li: ip0..ip0 + 2,
  })?;
  let inner_gt = col_gt(&mut plan, 0, 5)?;
  let inner_filter = plan.push_node(PlanNode::Filter {
    input: inner_proj,
    pred: inner_gt,
  })?;

  // Quantified `outer.c0 = ANY (ARRAY(SELECT ...))` -> should decorrelate to `In`
  let sub_slot = u32::try_from(plan.slot_li.len())?;
  plan.slot_li.push(Slot::Subquery(SubqueryRef {
    plan: inner_filter,
    kind: SubqueryKind::Array,
    left_li: 0..0,
    elem_ty: SqlType::Int8,
  }));
  let sub_param = plan.push_expr(ExprNode::Param(sub_slot), I8)?;
  let outer_col = plan.push_expr(ExprNode::Column(0), I8)?;
  let op_code = plan.push_expr(
    ExprNode::Int4(0),
    ExprTy {
      sql_type: SqlType::Int4,
      nullable: false,
    },
  )?;
  let arg_start = u32::try_from(plan.expr_arg_li.len())?;
  plan.expr_arg_li.extend([outer_col, sub_param, op_code]);
  let any_expr = plan.push_expr(
    ExprNode::FuncCall {
      id: FuncId::ArrayAnyOp,
      arg_li: arg_start..arg_start + 3,
    },
    BOOL,
  )?;

  // Outer query reads a CTE whose child has Filter -> Project -> Scan(t3)
  let cte_scan = add_scan(&mut plan, 3, 2)?;
  let cc0 = plan.push_expr(ExprNode::Column(0), I8)?;
  let cp0 = u32::try_from(plan.project_item_li.len())?;
  plan.project_item_li.push(ProjectItem {
    expr: cc0,
    name_id: 0,
  });
  let cte_proj = plan.push_node(PlanNode::Project {
    input: cte_scan,
    item_li: cp0..cp0 + 1,
  })?;
  let cte_gt = col_gt(&mut plan, 0, 7)?;
  let cte_body = plan.push_node(PlanNode::Filter {
    input: cte_proj,
    pred: cte_gt,
  })?;
  plan.cte_li.push(CtePlan {
    body: cte_body,
    materialized: true,
    out_ty: vec![SqlType::Int8],
  });
  let cte_ref = plan.push_node(PlanNode::CteRef(cte_body))?;
  let outer_filter = plan.push_node(PlanNode::Filter {
    input: cte_ref,
    pred: any_expr,
  })?;
  plan.root = outer_filter;

  assert!(OptimizerPipeline::optimize_logical(
    &mut plan,
    EvalPolicy::default()
  ));
  assert!(matches!(
    plan.slot_li.get(sub_slot as usize),
    Some(Slot::Subquery(reference)) if reference.kind == SubqueryKind::In
  ));
  let updated_sub_root = match plan.slot_li.get(sub_slot as usize) {
    Some(Slot::Subquery(reference)) => reference.plan,
    _ => return Err("expected subquery slot".into()),
  };
  assert!(
    matches!(plan.node(updated_sub_root), Some(PlanNode::Project { .. })),
    "expected predicate pushed below subquery Project, got {:?}",
    plan.node(updated_sub_root)
  );
  // CTE root PlanId stays intact for `CteRef` and `cte_li`.
  assert_eq!(plan.cte_li[0].body, cte_body);
  Ok(())
}

#[test]
fn public_expr_eq_matches_equivalent_trees() -> TestResult {
  let mut plan = PlanIr::new();
  let a = col_eq(&mut plan, 1, 42)?;
  let b = col_eq(&mut plan, 1, 42)?;
  let c = col_eq(&mut plan, 1, 43)?;
  assert!(expr_eq(&plan.as_ref(), a, b));
  assert!(!expr_eq(&plan.as_ref(), a, c));
  Ok(())
}

#[test]
fn public_expr_eq_matches_case_with_distinct_expr_ids() -> TestResult {
  let mut plan = PlanIr::new();
  let arms = [(1, 10), (2, 20)];
  let a = case_expr(&mut plan, 1, &arms, 0)?;
  let b = case_expr(&mut plan, 1, &arms, 0)?;
  let then_diff = case_expr(&mut plan, 1, &[(1, 10), (2, 21)], 0)?;
  let default_diff = case_expr(&mut plan, 1, &arms, 1)?;
  let arm_cnt_diff = case_expr(&mut plan, 1, &[(1, 10)], 0)?;
  assert_ne!(a, b);
  assert!(expr_eq(&plan.as_ref(), a, b));
  assert!(!expr_eq(&plan.as_ref(), a, then_diff));
  assert!(!expr_eq(&plan.as_ref(), a, default_diff));
  assert!(!expr_eq(&plan.as_ref(), a, arm_cnt_diff));
  Ok(())
}
