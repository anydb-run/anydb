//! Subquery filter pushdown into join leaves.

use std::error;

use anydb_base::{ColId, SqlType, TableId};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_plan::{
  ExprTy, NoStatsCatalog, OuterRef, PlanId, PlanIr, PlanNode, ProjectItem, ScanNode, Slot,
  StmtKind, SubqueryKind, SubqueryRef, ir::JoinNode, opt::OptimizerPipeline,
};
use anydb_sql_ir::JoinKind;

type TestResult = Result<(), Box<dyn error::Error>>;

const BOOL_TY: ExprTy = ExprTy {
  sql_type: SqlType::Bool,
  nullable: true,
};
const INT_TY: ExprTy = ExprTy {
  sql_type: SqlType::Int8,
  nullable: false,
};

fn push_scan(
  plan: &mut PlanIr,
  table_id: u64,
  col_cnt: u32,
) -> Result<PlanId, Box<dyn error::Error>> {
  let start = u32::try_from(plan.col_ref_li.len())?;
  for idx in 1..=col_cnt {
    plan.push_col_ref(ColId::new(idx))?;
  }
  let end = u32::try_from(plan.col_ref_li.len())?;
  Ok(plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(table_id),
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

fn push_proj(plan: &mut PlanIr, input: PlanId, slot: u32) -> Result<PlanId, Box<dyn error::Error>> {
  let expr = plan.push_expr(ExprNode::Column(slot), INT_TY)?;
  let name_id = plan.push_name("out")?;
  let start = plan.mark_project_item();
  plan.push_project_item(ProjectItem { expr, name_id })?;
  let item_li = plan.project_range_tail(start)?;
  Ok(plan.push_node(PlanNode::Project { input, item_li })?)
}

fn in_subquery_plan(
  plan: &mut PlanIr,
  left_slot: u32,
  sub_proj: PlanId,
) -> Result<ExprId, Box<dyn error::Error>> {
  let left = plan.push_expr(ExprNode::Column(left_slot), INT_TY)?;
  let start = plan.mark_expr_arg();
  plan.push_expr_arg(left)?;
  let left_li = plan.expr_arg_range_tail(start)?;
  let slot = plan.push_slot(Slot::Subquery(SubqueryRef {
    plan: sub_proj,
    kind: SubqueryKind::In,
    left_li,
    elem_ty: SqlType::Int8,
  }))?;
  Ok(plan.push_expr(ExprNode::Param(slot), BOOL_TY)?)
}

fn join_with_filter(
  plan: &mut PlanIr,
  in_pred: ExprId,
  add_outer_ref: bool,
) -> Result<PlanId, Box<dyn error::Error>> {
  plan.stmt_kind = StmtKind::Select;
  let t1 = push_scan(plan, 1, 2)?;
  let t2 = push_scan(plan, 2, 2)?;
  let left = plan.push_expr(ExprNode::Column(1), INT_TY)?;
  let right = plan.push_expr(ExprNode::Column(2), INT_TY)?;
  let edge = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left,
      right,
    },
    BOOL_TY,
  )?;
  let pred = plan.push_expr(ExprNode::And(edge, in_pred), BOOL_TY)?;
  if add_outer_ref {
    let outer = plan.push_slot(Slot::OuterRef(OuterRef {
      depth: 1,
      col_slot: 0,
    }))?;
    plan.push_expr(ExprNode::Param(outer), INT_TY)?;
  }
  let join = plan.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Cross,
    left: t1,
    right: t2,
    on: None,
  }))?;
  let filter = plan.push_node(PlanNode::Filter { input: join, pred })?;
  let root = push_proj(plan, filter, 0)?;
  plan.root = root;
  Ok(filter)
}

#[test]
fn uncorrelated_in_filter_is_pushed_onto_its_leaf() -> TestResult {
  let mut plan = PlanIr::new();
  let inner_scan = push_scan(&mut plan, 2, 2)?;
  let sub_proj = push_proj(&mut plan, inner_scan, 0)?;
  // Build the predicate before the outer join so the left operand slot is 0.
  let left = plan.push_expr(ExprNode::Column(0), INT_TY)?;
  let start = plan.mark_expr_arg();
  plan.push_expr_arg(left)?;
  let left_li = plan.expr_arg_range_tail(start)?;
  let slot = plan.push_slot(Slot::Subquery(SubqueryRef {
    plan: sub_proj,
    kind: SubqueryKind::In,
    left_li,
    elem_ty: SqlType::Int8,
  }))?;
  let in_pred = plan.push_expr(ExprNode::Param(slot), BOOL_TY)?;
  let _ = join_with_filter(&mut plan, in_pred, false)?;
  let _ = OptimizerPipeline::reorder_join(&mut plan, &NoStatsCatalog);

  let mut leaf_filter = None;
  let mut stack = vec![plan.root];
  while let Some(id) = stack.pop() {
    match plan.node(id) {
      Some(PlanNode::Filter { input, pred }) => {
        if matches!(plan.node(*input), Some(PlanNode::Scan(_))) {
          leaf_filter = Some(*pred);
        }
        stack.push(*input);
      }
      Some(PlanNode::Join(join)) => {
        stack.push(join.left);
        stack.push(join.right);
      }
      Some(PlanNode::Project { input, .. }) => stack.push(*input),
      _ => {}
    }
  }
  let pred = leaf_filter.expect("IN filter must move onto a scan leaf");
  let mut slot_idx = None;
  let mut expr_stack = vec![pred];
  while let Some(expr) = expr_stack.pop() {
    match plan.expr_ir().node(expr) {
      Some(ExprNode::Param(slot))
        if matches!(plan.slot_li.get(*slot as usize), Some(Slot::Subquery(_))) =>
      {
        slot_idx = Some(*slot);
        break;
      }
      Some(ExprNode::And(left, right)) => {
        expr_stack.push(*left);
        expr_stack.push(*right);
      }
      Some(ExprNode::Not(arg) | ExprNode::Cast { arg, .. } | ExprNode::Unary { arg, .. }) => {
        expr_stack.push(*arg);
      }
      _ => {}
    }
  }
  let Some(slot_idx) = slot_idx else {
    return Err("leaf filter must hold the IN slot parameter".into());
  };
  let Some(Slot::Subquery(reference)) = plan.slot_li.get(slot_idx as usize) else {
    return Err("leaf filter slot must remain a subquery".into());
  };
  let left_expr = plan
    .expr_arg_li
    .get(reference.left_li.start as usize)
    .copied()
    .ok_or("left operand missing")?;
  assert!(matches!(
    plan.expr_ir().node(left_expr),
    Some(ExprNode::Column(0))
  ));
  Ok(())
}

#[test]
fn correlated_subquery_filter_stays_above_the_join() -> TestResult {
  let mut plan = PlanIr::new();
  let inner_scan = push_scan(&mut plan, 2, 2)?;
  let sub_proj = push_proj(&mut plan, inner_scan, 0)?;
  let in_pred = in_subquery_plan(&mut plan, 0, sub_proj)?;
  let filter = join_with_filter(&mut plan, in_pred, true)?;
  let _ = OptimizerPipeline::reorder_join(&mut plan, &NoStatsCatalog);
  let mut has_top_filter = false;
  let mut cur = plan.root;
  while let Some(PlanNode::Project { input, .. }) = plan.node(cur) {
    cur = *input;
  }
  let mut stack = vec![cur];
  while let Some(id) = stack.pop() {
    if let Some(PlanNode::Filter { input, pred }) = plan.node(id) {
      let above_join = matches!(plan.node(*input), Some(PlanNode::Join(_)));
      if above_join && plan.expr_ir().node(*pred).is_some() {
        has_top_filter = true;
      }
      stack.push(*input);
    }
  }
  assert!(
    has_top_filter,
    "correlated filter must stay above join, filter={filter:?}"
  );
  Ok(())
}
