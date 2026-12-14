//! Column pruning across uncorrelated and correlated subquery leaves.

use anydb_base::{ColId, SqlType, TableId, TierPolicy};
use anydb_expr::{ExprId, ExprNode};
use anydb_plan::{
  Error, ExprTy, OuterRef, PlanId, PlanIr, PlanNode, ProjectItem, ScanNode, Slot, StmtKind,
  SubqueryKind, SubqueryRef, opt::prune_columns,
};

/// Appends a two-column scan projected down to its first column.
fn finish(mut plan: PlanIr) -> Result<PlanIr, Error> {
  plan.push_col_ref(ColId::new(1))?;
  plan.push_col_ref(ColId::new(2))?;
  let scan = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(1),
    schema_sig: 1,
    scope_id: None,
    col_li: 0..2,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
  })))?;
  let id_col = plan.push_expr(
    ExprNode::Column(0),
    ExprTy {
      sql_type: SqlType::Int8,
      nullable: false,
    },
  )?;
  let name = plan.push_name("id")?;
  let item_li = plan.push_project_item(ProjectItem {
    expr: id_col,
    name_id: name,
  })?;
  let root = plan.push_node(PlanNode::Project {
    input: scan,
    item_li: item_li..item_li.saturating_add(1),
  })?;
  plan.root = root;
  plan.stmt_kind = StmtKind::Select;
  Ok(plan)
}

fn probe_plan(slot: Slot) -> Result<PlanIr, Error> {
  let mut plan = PlanIr::new();
  plan.push_slot(slot)?;
  finish(plan)
}

fn scan_width(plan: &PlanIr) -> usize {
  match plan.node(PlanId(0)) {
    Some(PlanNode::Scan(scan)) => (scan.col_li.end - scan.col_li.start) as usize,
    other => panic!("expected a scan, got {other:?}"),
  }
}

#[test]
fn a_scalar_subquery_does_not_block_pruning() -> Result<(), Error> {
  let mut plan = probe_plan(Slot::Subquery(SubqueryRef {
    plan: PlanId(0),
    kind: SubqueryKind::Scalar,
    left_li: 0..0,
    elem_ty: SqlType::Int8,
  }))?;
  assert!(prune_columns(&mut plan));
  assert_eq!(scan_width(&plan), 1);
  Ok(())
}

#[test]
fn a_correlated_reference_keeps_every_scan_column() -> Result<(), Error> {
  let mut plan = probe_plan(Slot::OuterRef(OuterRef {
    depth: 1,
    col_slot: 1,
  }))?;
  assert!(!prune_columns(&mut plan));
  assert_eq!(scan_width(&plan), 2);
  Ok(())
}

#[test]
fn an_in_subquery_left_operand_keeps_every_scan_column() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let left = plan.push_expr(
    ExprNode::Column(0),
    ExprTy {
      sql_type: SqlType::Int8,
      nullable: false,
    },
  )?;
  let start = plan.push_expr_arg(left)?;
  plan.push_slot(Slot::Subquery(SubqueryRef {
    plan: PlanId(0),
    kind: SubqueryKind::In,
    left_li: start..start.saturating_add(1),
    elem_ty: SqlType::Int8,
  }))?;
  let mut plan = finish(plan)?;
  // The left operand reads scan slot 0 through `left_li`, which the pruning
  // remap does not rewrite, so pruning must stay off.
  assert!(!prune_columns(&mut plan));
  assert_eq!(scan_width(&plan), 2);
  Ok(())
}

#[test]
fn expression_id_stays_stable_after_pruning() -> Result<(), Error> {
  let mut plan = probe_plan(Slot::Subquery(SubqueryRef {
    plan: PlanId(0),
    kind: SubqueryKind::Exists,
    left_li: 0..0,
    elem_ty: SqlType::Bool,
  }))?;
  let before = plan.expr_node_li.len();
  assert!(prune_columns(&mut plan));
  // The remap appends new expression nodes instead of rewriting old slots.
  assert!(plan.expr_node_li.len() >= before);
  assert!(matches!(
    plan.expr_ir().node(ExprId(0)),
    Some(ExprNode::Column(0))
  ));
  Ok(())
}
