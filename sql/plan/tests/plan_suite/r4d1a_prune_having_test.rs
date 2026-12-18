//! r4d1a: column pruning keeps `AggregateNode::having` correct.
//!
//! A grouped `HAVING` (the PostgreSQL binder layout) addresses the aggregate
//! output row: slots `0..group_cnt` are the group keys and the aggregate
//! results follow. Pruning must therefore keep `having` remapped against the
//! identity output map while the input below shrinks.

use anydb_base::{ColId, SqlType, TableId, TierPolicy};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, Error, ExprTy, PlanId, PlanIr, PlanNode, ProjectItem, ScanNode,
  StmtKind, opt::prune_columns,
};

fn int_ty() -> ExprTy {
  ExprTy {
    sql_type: SqlType::Int8,
    nullable: true,
  }
}

fn col_expr(plan: &mut PlanIr, slot: u32) -> Result<ExprId, Error> {
  plan.push_expr(ExprNode::Column(slot), int_ty())
}

fn gt(plan: &mut PlanIr, left: ExprId, right: i32) -> Result<ExprId, Error> {
  let bound = plan.push_expr(ExprNode::Int4(right), int_ty())?;
  plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left,
      right: bound,
    },
    int_ty(),
  )
}

fn and(plan: &mut PlanIr, left: ExprId, right: ExprId) -> Result<ExprId, Error> {
  plan.push_expr(ExprNode::And(left, right), int_ty())
}

/// Three-column scan: `a`(slot 0), `b`(slot 1), `c`(slot 2).
fn scan_of_three(plan: &mut PlanIr) -> Result<PlanId, Error> {
  plan.push_col_ref(ColId::new(1))?;
  plan.push_col_ref(ColId::new(2))?;
  plan.push_col_ref(ColId::new(3))?;
  plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(1),
    schema_sig: 1,
    scope_id: None,
    col_li: 0..3,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))
}

/// `SELECT b, sum(c) FROM t GROUP BY b HAVING b > 2 AND sum(c) > 1`.
///
/// `having` reads the aggregate output: slot 0 is the group key, slot 1 the
/// sum. The projection keeps both slots.
fn grouped_with_having() -> Result<(PlanIr, ExprId), Error> {
  let mut plan = PlanIr::new();
  let scan = scan_of_three(&mut plan)?;
  let group = col_expr(&mut plan, 1)?;
  let arg = col_expr(&mut plan, 2)?;
  let group_start = plan.mark_expr_ref();
  plan.push_expr_ref(group)?;
  let group_li = plan.range_tail(group_start)?;
  let agg_index = plan.push_agg_item(AggItem {
    func: AggFunc::Sum,
    arg: Some(arg),
    delim: None,
    distinct: false,
    filter: None,
    order_li: 0..0,
    within_group_dir: None,
  })?;
  let agg_start = plan.mark_agg_ref();
  plan.push_agg_ref(agg_index)?;
  let agg_li = plan.agg_range_tail(agg_start)?;
  let group_out = col_expr(&mut plan, 0)?;
  let key_pred = gt(&mut plan, group_out, 2)?;
  let sum_out = col_expr(&mut plan, 1)?;
  let sum_pred = gt(&mut plan, sum_out, 1)?;
  let having = and(&mut plan, key_pred, sum_pred)?;
  let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: scan,
    group_li,
    agg_li,
    having: Some(having),
    grouping_set_li: Vec::new(),
  })))?;
  let item_start = plan.mark_project_item();
  for (slot, name) in [(0u32, "b"), (1u32, "sum")] {
    let expr = col_expr(&mut plan, slot)?;
    let name_id = plan.push_name(name)?;
    plan.push_project_item(ProjectItem { expr, name_id })?;
  }
  let item_li = plan.project_range_tail(item_start)?;
  let root = plan.push_node(PlanNode::Project {
    input: agg,
    item_li,
  })?;
  plan.root = root;
  plan.stmt_kind = StmtKind::Select;
  Ok((plan, having))
}

/// `SELECT sum(c) FROM t GROUP BY b HAVING b > 2`.
///
/// The projection keeps only the aggregate result, so the group key survives
/// solely through `group_li` and the `having` requirement.
fn having_only_group_reference() -> Result<(PlanIr, ExprId), Error> {
  let mut plan = PlanIr::new();
  let scan = scan_of_three(&mut plan)?;
  let group = col_expr(&mut plan, 1)?;
  let arg = col_expr(&mut plan, 2)?;
  let group_start = plan.mark_expr_ref();
  plan.push_expr_ref(group)?;
  let group_li = plan.range_tail(group_start)?;
  let agg_index = plan.push_agg_item(AggItem {
    func: AggFunc::Sum,
    arg: Some(arg),
    delim: None,
    distinct: false,
    filter: None,
    order_li: 0..0,
    within_group_dir: None,
  })?;
  let agg_start = plan.mark_agg_ref();
  plan.push_agg_ref(agg_index)?;
  let agg_li = plan.agg_range_tail(agg_start)?;
  let group_out = col_expr(&mut plan, 0)?;
  let having = gt(&mut plan, group_out, 2)?;
  let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: scan,
    group_li,
    agg_li,
    having: Some(having),
    grouping_set_li: Vec::new(),
  })))?;
  let item_start = plan.mark_project_item();
  let expr = col_expr(&mut plan, 1)?;
  let name_id = plan.push_name("sum")?;
  plan.push_project_item(ProjectItem { expr, name_id })?;
  let item_li = plan.project_range_tail(item_start)?;
  let root = plan.push_node(PlanNode::Project {
    input: agg,
    item_li,
  })?;
  plan.root = root;
  plan.stmt_kind = StmtKind::Select;
  Ok((plan, having))
}

/// `SELECT count(*) FROM t HAVING count(*) > 1` rooted at the aggregate.
fn root_count_having() -> Result<(PlanIr, ExprId), Error> {
  let mut plan = PlanIr::new();
  let scan = scan_of_three(&mut plan)?;
  let agg_index = plan.push_agg_item(AggItem {
    func: AggFunc::Count,
    arg: None,
    delim: None,
    distinct: false,
    filter: None,
    order_li: 0..0,
    within_group_dir: None,
  })?;
  let agg_start = plan.mark_agg_ref();
  plan.push_agg_ref(agg_index)?;
  let agg_li = plan.agg_range_tail(agg_start)?;
  let count_out = col_expr(&mut plan, 0)?;
  let having = gt(&mut plan, count_out, 1)?;
  let root = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: scan,
    group_li: 0..0,
    agg_li,
    having: Some(having),
    grouping_set_li: Vec::new(),
  })))?;
  plan.root = root;
  plan.stmt_kind = StmtKind::Select;
  Ok((plan, having))
}

fn aggregate_of(plan: &PlanIr) -> &AggregateNode {
  plan
    .node_li
    .iter()
    .find_map(|node| match node {
      PlanNode::Aggregate(agg) => Some(agg.as_ref()),
      _ => None,
    })
    .expect("aggregate node")
}

fn scan_col_li(plan: &PlanIr) -> Vec<ColId> {
  let plan_ref = plan.as_ref();
  plan_ref
    .node_li
    .iter()
    .find_map(|node| match node {
      PlanNode::Scan(scan) => Some(scan.col_li.clone()),
      _ => None,
    })
    .map(|range| plan_ref.col_ref_li[range.start as usize..range.end as usize].to_vec())
    .expect("scan node")
}

/// Column slots addressed by one expression tree.
fn col_slots(plan: &PlanIr, id: ExprId) -> Vec<u32> {
  let plan_ref = plan.as_ref();
  let mut out = Vec::new();
  let mut stack = vec![id];
  while let Some(id) = stack.pop() {
    match plan_ref.expr.node(id) {
      Some(ExprNode::Column(slot)) => out.push(*slot),
      Some(ExprNode::Binary { left, right, .. }) => {
        stack.push(*left);
        stack.push(*right);
      }
      Some(ExprNode::And(left, right)) | Some(ExprNode::Or(left, right)) => {
        stack.push(*left);
        stack.push(*right);
      }
      Some(ExprNode::Unary { arg, .. })
      | Some(ExprNode::Cast { arg, .. })
      | Some(ExprNode::Not(arg)) => stack.push(*arg),
      Some(_) => {}
      None => panic!("expression {id:?} is out of range"),
    }
  }
  out
}

#[test]
fn having_survives_pruning_over_the_output_row() -> Result<(), Error> {
  let (mut plan, having) = grouped_with_having()?;
  assert!(prune_columns(&mut plan));
  // `a` is unreferenced, so the scan shrinks to `b` and `c`.
  assert_eq!(scan_col_li(&plan), vec![ColId::new(2), ColId::new(3)]);
  let agg = aggregate_of(&plan);
  let plan_ref = plan.as_ref();
  let group_expr = plan_ref.expr_ref_li[agg.group_li.start as usize];
  assert_eq!(plan_ref.expr.node(group_expr), Some(&ExprNode::Column(0)));
  let arg = plan_ref.agg_item_li[agg.agg_li.start as usize]
    .arg
    .expect("sum argument");
  assert_eq!(plan_ref.expr.node(arg), Some(&ExprNode::Column(1)));
  // `having` addresses aggregate output slots that never move: pruning must
  // not rewrite it against the shrunken input map.
  assert_eq!(agg.having, Some(having));
  let mut slots = col_slots(&plan, having);
  slots.sort_unstable();
  assert_eq!(slots, vec![0, 1]);
  Ok(())
}

#[test]
fn having_group_reference_keeps_the_key_column() -> Result<(), Error> {
  let (mut plan, having) = having_only_group_reference()?;
  assert!(prune_columns(&mut plan));
  // The group key is required by `group_li` even though the projection only
  // emits the sum, and `having` must not pull `a` into the scan.
  assert_eq!(scan_col_li(&plan), vec![ColId::new(2), ColId::new(3)]);
  assert_eq!(aggregate_of(&plan).having, Some(having));
  Ok(())
}

#[test]
fn root_aggregate_having_prunes_the_scan_to_zero_columns() -> Result<(), Error> {
  let (mut plan, having) = root_count_having()?;
  assert!(prune_columns(&mut plan));
  // `count(*)` reads no column, so the scan shrinks to an empty projection.
  assert!(scan_col_li(&plan).is_empty());
  assert_eq!(aggregate_of(&plan).having, Some(having));
  assert_eq!(col_slots(&plan, having), vec![0]);
  Ok(())
}
