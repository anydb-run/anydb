//! Column pruning keeps set-returning projection items that drive row counts.

use anydb_base::{ColId, SqlType, TableId, TierPolicy};
use anydb_expr::{ExprId, ExprNode, FuncId};
use anydb_plan::{
  Error, ExprTy, PlanId, PlanIr, PlanNode, ProjectItem, ScanNode, StmtKind, opt::prune_columns,
};

/// A three-column scan whose middle column is never referenced.
fn scan_plan() -> Result<(PlanIr, PlanId), Error> {
  let mut plan = PlanIr::new();
  for id in [1, 2, 3] {
    plan.push_col_ref(ColId::new(id))?;
  }
  let scan = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(1),
    schema_sig: 1,
    scope_id: None,
    col_li: 0..3,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  plan.stmt_kind = StmtKind::Select;
  Ok((plan, scan))
}

fn int8_col(plan: &mut PlanIr, slot: u32) -> Result<ExprId, Error> {
  plan.push_expr(
    ExprNode::Column(slot),
    ExprTy {
      sql_type: SqlType::Int8,
      nullable: false,
    },
  )
}

fn push_item(plan: &mut PlanIr, expr: ExprId, name: &str) -> Result<u32, Error> {
  let name_id = plan.push_name(name)?;
  plan.push_project_item(ProjectItem { expr, name_id })
}

/// Builds `SELECT q.id FROM (SELECT id, <make()> x FROM t) q`.
fn srf_plan(
  make: impl FnOnce(&mut PlanIr) -> Result<ExprId, Error>,
) -> Result<(PlanIr, PlanId), Error> {
  let (mut plan, scan) = scan_plan()?;
  let expanded = make(&mut plan)?;
  let id = int8_col(&mut plan, 0)?;
  let id_item = push_item(&mut plan, id, "id")?;
  let x_item = push_item(&mut plan, expanded, "x")?;
  let inner = plan.push_node(PlanNode::Project {
    input: scan,
    item_li: id_item..x_item.saturating_add(1),
  })?;
  let outer_id = int8_col(&mut plan, 0)?;
  let outer_item = push_item(&mut plan, outer_id, "id")?;
  let outer = plan.push_node(PlanNode::Project {
    input: inner,
    item_li: outer_item..outer_item.saturating_add(1),
  })?;
  plan.root = outer;
  Ok((plan, inner))
}

fn unnest_expr(plan: &mut PlanIr) -> Result<ExprId, Error> {
  let arg = plan.push_expr(
    ExprNode::Column(2),
    ExprTy {
      sql_type: SqlType::Int4Array,
      nullable: true,
    },
  )?;
  let start = plan.push_expr_arg(arg)?;
  plan.push_expr(
    ExprNode::FuncCall {
      id: FuncId::Unnest,
      arg_li: start..start.saturating_add(1),
    },
    ExprTy {
      sql_type: SqlType::Int4,
      nullable: true,
    },
  )
}

fn scan_width(plan: &PlanIr, id: PlanId) -> usize {
  match plan.node(id) {
    Some(PlanNode::Scan(scan)) => (scan.col_li.end - scan.col_li.start) as usize,
    other => panic!("expected a scan, got {other:?}"),
  }
}

fn project_width(plan: &PlanIr, id: PlanId) -> usize {
  match plan.node(id) {
    Some(PlanNode::Project { item_li, .. }) => (item_li.end - item_li.start) as usize,
    other => panic!("expected a project, got {other:?}"),
  }
}

fn project_expr(plan: &PlanIr, id: PlanId, slot: usize) -> ExprId {
  match plan.node(id) {
    Some(PlanNode::Project { item_li, .. }) => {
      let index = item_li.start as usize + slot;
      plan
        .project_item_li
        .get(index)
        .map(|item| item.expr)
        .unwrap_or_else(|| panic!("missing projection item {index}"))
    }
    other => panic!("expected a project, got {other:?}"),
  }
}

#[test]
fn unnest_item_survives_pruning_even_when_unreferenced() -> Result<(), Error> {
  let (mut plan, inner) = srf_plan(unnest_expr)?;
  assert!(prune_columns(&mut plan));
  assert_eq!(
    scan_width(&plan, PlanId(0)),
    2,
    "only the unused column is pruned"
  );
  assert_eq!(project_width(&plan, inner), 2, "the expanded column stays");
  assert!(matches!(
    plan.expr_ir().node(project_expr(&plan, inner, 1)),
    Some(ExprNode::FuncCall {
      id: FuncId::Unnest,
      ..
    })
  ));
  Ok(())
}

#[test]
fn flagged_set_returning_item_keeps_its_marker_across_remap() -> Result<(), Error> {
  let (mut plan, inner) = srf_plan(|plan| {
    let arg = plan.push_expr(
      ExprNode::Column(2),
      ExprTy {
        sql_type: SqlType::Int4,
        nullable: true,
      },
    )?;
    let start = plan.push_expr_arg(arg)?;
    let call = plan.push_expr(
      ExprNode::FuncCall {
        id: FuncId::ExtFunc,
        arg_li: start..start.saturating_add(1),
      },
      ExprTy {
        sql_type: SqlType::Int4Array,
        nullable: true,
      },
    )?;
    plan.mark_set_returning(call)?;
    Ok(call)
  })?;

  assert!(prune_columns(&mut plan));
  assert_eq!(scan_width(&plan, PlanId(0)), 2);
  assert_eq!(project_width(&plan, inner), 2);
  let remapped = project_expr(&plan, inner, 1);
  assert!(
    PlanIr::as_ref(&plan).is_set_returning(remapped),
    "remap must copy the marker"
  );
  assert_eq!(plan.expr_set_returning_li.len(), plan.expr_node_li.len());
  Ok(())
}

#[test]
fn repeated_pruning_keeps_items_and_metadata_aligned() -> Result<(), Error> {
  let (mut plan, inner) = srf_plan(unnest_expr)?;
  assert!(prune_columns(&mut plan));
  let expr_len = plan.expr_node_li.len();
  assert!(
    !prune_columns(&mut plan),
    "a second pass has nothing to shrink"
  );
  assert_eq!(plan.expr_node_li.len(), expr_len);
  assert_eq!(plan.expr_set_returning_li.len(), plan.expr_node_li.len());
  assert_eq!(project_width(&plan, inner), 2);
  Ok(())
}
