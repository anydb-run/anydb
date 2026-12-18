//! Column pruning across uncorrelated and correlated subquery leaves.

use anydb_base::{ColId, SqlType, TableId, TierPolicy};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_plan::{
  Error, ExprTy, OuterRef, PlanId, PlanIr, PlanNode, ProjectItem, ScanNode, Slot, StmtKind,
  SubqueryKind, SubqueryRef,
  ir::CtePlan,
  opt::{prune_columns, prune_columns_narrow_filters},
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
    order_li: Vec::new(),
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
fn a_correlated_scalar_subquery_prunes_both_scans_and_remaps_outer_ref() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let int8 = ExprTy {
    sql_type: SqlType::Int8,
    nullable: false,
  };
  let bool_ty = ExprTy {
    sql_type: SqlType::Bool,
    nullable: true,
  };
  for col in 1..=3 {
    plan.push_col_ref(ColId::new(col))?;
  }
  let inner_scan = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(2),
    schema_sig: 1,
    scope_id: None,
    col_li: 0..3,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  let inner_key = plan.push_expr(ExprNode::Column(0), int8)?;
  let outer_value_slot = plan.push_slot(Slot::OuterRef(OuterRef {
    depth: 1,
    col_slot: 2,
  }))?;
  let outer_value = plan.push_expr(ExprNode::Param(outer_value_slot), int8)?;
  let inner_eq = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: inner_key,
      right: outer_value,
    },
    bool_ty,
  )?;
  let inner_filter = plan.push_node(PlanNode::Filter {
    input: inner_scan,
    pred: inner_eq,
  })?;
  let inner_value = plan.push_expr(ExprNode::Column(1), int8)?;
  let inner_name = plan.push_name("v")?;
  let inner_items = plan.push_project_item(ProjectItem {
    expr: inner_value,
    name_id: inner_name,
  })?;
  let inner_root = plan.push_node(PlanNode::Project {
    input: inner_filter,
    item_li: inner_items..inner_items.saturating_add(1),
  })?;

  for col in 1..=3 {
    plan.push_col_ref(ColId::new(col))?;
  }
  let outer_scan = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(1),
    schema_sig: 1,
    scope_id: None,
    col_li: 3..6,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  let sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
    plan: inner_root,
    kind: SubqueryKind::Scalar,
    left_li: 0..0,
    elem_ty: SqlType::Int8,
  }))?;
  let sub_expr = plan.push_expr(ExprNode::Param(sub_slot), int8)?;
  let outer_filter = plan.push_node(PlanNode::Filter {
    input: outer_scan,
    pred: sub_expr,
  })?;
  let out_expr = plan.push_expr(ExprNode::Column(0), int8)?;
  let out_name = plan.push_name("id")?;
  let out_items = plan.push_project_item(ProjectItem {
    expr: out_expr,
    name_id: out_name,
  })?;
  let root = plan.push_node(PlanNode::Project {
    input: outer_filter,
    item_li: out_items..out_items.saturating_add(1),
  })?;
  plan.root = root;
  plan.stmt_kind = StmtKind::Select;

  assert!(prune_columns(&mut plan));
  let Some(PlanNode::Scan(scan)) = plan.node(outer_scan) else {
    panic!("outer scan must remain");
  };
  assert_eq!((scan.col_li.end - scan.col_li.start) as usize, 2);
  let Some(PlanNode::Scan(scan)) = plan.node(inner_scan) else {
    panic!("inner scan must remain");
  };
  assert_eq!((scan.col_li.end - scan.col_li.start) as usize, 2);
  let Some(PlanNode::Filter { pred, .. }) = plan.node(inner_filter) else {
    panic!("inner filter must remain");
  };
  let Some(ExprNode::Binary { right, .. }) = plan.expr_ir().node(*pred) else {
    panic!("inner filter must keep its comparison");
  };
  let Some(ExprNode::Param(slot_idx)) = plan.expr_ir().node(*right) else {
    panic!("inner comparison must keep its outer reference");
  };
  let Some(Slot::OuterRef(outer)) = plan.slot_li.get(*slot_idx as usize) else {
    panic!("inner comparison must reference the outer row");
  };
  assert_eq!(outer.depth, 1);
  assert_eq!(outer.col_slot, 1);
  Ok(())
}

#[test]
fn a_correlated_exists_remaps_every_residual_outer_reference() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let int8 = ExprTy {
    sql_type: SqlType::Int8,
    nullable: false,
  };
  let bool_ty = ExprTy {
    sql_type: SqlType::Bool,
    nullable: true,
  };
  for col in 1..=3 {
    plan.push_col_ref(ColId::new(col))?;
  }
  let inner_scan = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(2),
    schema_sig: 1,
    scope_id: None,
    col_li: 0..3,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  let inner_key = plan.push_expr(ExprNode::Column(0), int8)?;
  let slot = plan.push_slot(Slot::OuterRef(OuterRef {
    depth: 1,
    col_slot: 2,
  }))?;
  let outer_key = plan.push_expr(ExprNode::Param(slot), int8)?;
  let eq = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: inner_key,
      right: outer_key,
    },
    bool_ty,
  )?;
  let inner_value = plan.push_expr(ExprNode::Column(1), int8)?;
  let slot = plan.push_slot(Slot::OuterRef(OuterRef {
    depth: 1,
    col_slot: 2,
  }))?;
  let outer_value = plan.push_expr(ExprNode::Param(slot), int8)?;
  let ne = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Ne,
      left: inner_value,
      right: outer_value,
    },
    bool_ty,
  )?;
  let inner_pred = plan.push_expr(ExprNode::And(eq, ne), bool_ty)?;
  let inner_filter = plan.push_node(PlanNode::Filter {
    input: inner_scan,
    pred: inner_pred,
  })?;
  let inner_out = plan.push_expr(ExprNode::Column(0), int8)?;
  let inner_name = plan.push_name("k")?;
  let inner_items = plan.push_project_item(ProjectItem {
    expr: inner_out,
    name_id: inner_name,
  })?;
  let inner_root = plan.push_node(PlanNode::Project {
    input: inner_filter,
    item_li: inner_items..inner_items.saturating_add(1),
  })?;

  for col in 1..=3 {
    plan.push_col_ref(ColId::new(col))?;
  }
  let outer_scan = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(1),
    schema_sig: 1,
    scope_id: None,
    col_li: 3..6,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  let sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
    plan: inner_root,
    kind: SubqueryKind::Exists,
    left_li: 0..0,
    elem_ty: SqlType::Bool,
  }))?;
  let sub_expr = plan.push_expr(ExprNode::Param(sub_slot), bool_ty)?;
  let outer_filter = plan.push_node(PlanNode::Filter {
    input: outer_scan,
    pred: sub_expr,
  })?;
  let out_expr = plan.push_expr(ExprNode::Column(0), int8)?;
  let out_name = plan.push_name("id")?;
  let out_items = plan.push_project_item(ProjectItem {
    expr: out_expr,
    name_id: out_name,
  })?;
  let root = plan.push_node(PlanNode::Project {
    input: outer_filter,
    item_li: out_items..out_items.saturating_add(1),
  })?;
  plan.root = root;
  plan.stmt_kind = StmtKind::Select;

  assert!(prune_columns(&mut plan));
  let Some(PlanNode::Scan(scan)) = plan.node(outer_scan) else {
    panic!("outer scan must remain");
  };
  assert_eq!((scan.col_li.end - scan.col_li.start) as usize, 2);
  let Some(PlanNode::Scan(scan)) = plan.node(inner_scan) else {
    panic!("inner scan must remain");
  };
  assert_eq!((scan.col_li.end - scan.col_li.start) as usize, 2);
  let Some(PlanNode::Project { item_li, .. }) = plan.node(inner_root) else {
    panic!("inner projection must remain");
  };
  assert_eq!((item_li.end - item_li.start) as usize, 0);
  let Some(PlanNode::Filter { pred, .. }) = plan.node(inner_filter) else {
    panic!("inner filter must remain");
  };
  let Some(ExprNode::And(left, right)) = plan.expr_ir().node(*pred) else {
    panic!("inner predicate must remain a conjunction");
  };
  for expr in [*left, *right] {
    let Some(ExprNode::Binary { right, .. }) = plan.expr_ir().node(expr) else {
      panic!("inner comparison must remain");
    };
    let Some(ExprNode::Param(slot_idx)) = plan.expr_ir().node(*right) else {
      panic!("inner comparison must keep its outer reference");
    };
    let Some(Slot::OuterRef(outer)) = plan.slot_li.get(*slot_idx as usize) else {
      panic!("inner comparison must reference the outer row");
    };
    assert_eq!(outer.depth, 1);
    assert_eq!(outer.col_slot, 1);
  }
  Ok(())
}

#[test]
fn a_materialized_cte_keeps_its_output_layout_while_pruning_inputs() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  plan.push_col_ref(ColId::new(1))?;
  plan.push_col_ref(ColId::new(2))?;
  let int8 = ExprTy {
    sql_type: SqlType::Int8,
    nullable: false,
  };
  let body_scan = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(1),
    schema_sig: 1,
    scope_id: None,
    col_li: 0..2,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  let body_col = plan.push_expr(ExprNode::Column(0), int8)?;
  let body_name = plan.push_name("b")?;
  let body_items = plan.push_project_item(ProjectItem {
    expr: body_col,
    name_id: body_name,
  })?;
  let body_items2 = plan.push_project_item(ProjectItem {
    expr: body_col,
    name_id: body_name,
  })?;
  let body = plan.push_node(PlanNode::Project {
    input: body_scan,
    item_li: body_items..body_items2.saturating_add(1),
  })?;
  plan.push_cte_plan(CtePlan {
    body,
    out_ty: vec![SqlType::Int8, SqlType::Int8],
    materialized: true,
  })?;

  let sub_item_expr = plan.push_expr(ExprNode::Column(1), int8)?;
  let sub_item = plan.push_project_item(ProjectItem {
    expr: sub_item_expr,
    name_id: body_name,
  })?;
  let sub_root = plan.push_node(PlanNode::Project {
    input: body,
    item_li: sub_item..sub_item.saturating_add(1),
  })?;
  plan.push_slot(Slot::Subquery(SubqueryRef {
    plan: sub_root,
    kind: SubqueryKind::Scalar,
    left_li: 0..0,
    elem_ty: SqlType::Int8,
  }))?;

  let main_expr = plan.push_expr(ExprNode::Column(1), int8)?;
  let main_item = plan.push_project_item(ProjectItem {
    expr: main_expr,
    name_id: body_name,
  })?;
  let root = plan.push_node(PlanNode::Project {
    input: body,
    item_li: main_item..main_item.saturating_add(1),
  })?;
  plan.root = root;

  assert!(prune_columns(&mut plan));
  let Some(PlanNode::Project { item_li, .. }) = plan.node(body) else {
    panic!("materialized CTE body must remain a project");
  };
  assert_eq!(item_li.end - item_li.start, 2);
  let Some(PlanNode::Scan(scan)) = plan.node(body_scan) else {
    panic!("CTE body scan must remain");
  };
  assert_eq!((scan.col_li.end - scan.col_li.start) as usize, 1);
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
  // The left operand reads a kept scan slot, so pruning still narrows the
  // scan even when the subquery slot itself is not referenced by an expression.
  assert!(prune_columns(&mut plan));
  assert_eq!(scan_width(&plan), 1);
  Ok(())
}

#[test]
fn an_in_subquery_left_operand_is_remapped_when_pruning() -> Result<(), Error> {
  let mut plan = PlanIr::new();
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
    order_li: Vec::new(),
  })))?;
  let int8 = ExprTy {
    sql_type: SqlType::Int8,
    nullable: false,
  };
  let left = plan.push_expr(ExprNode::Column(1), int8)?;
  let start = plan.push_expr_arg(left)?;
  let slot = plan.push_slot(Slot::Subquery(SubqueryRef {
    plan: scan,
    kind: SubqueryKind::In,
    left_li: start..start.saturating_add(1),
    elem_ty: SqlType::Int8,
  }))?;
  let pred = plan.push_expr(
    ExprNode::Param(slot),
    ExprTy {
      sql_type: SqlType::Bool,
      nullable: true,
    },
  )?;
  let filter = plan.push_node(PlanNode::Filter { input: scan, pred })?;
  let item_expr = plan.push_expr(ExprNode::Column(1), int8)?;
  let name = plan.push_name("amount")?;
  let item_li = plan.push_project_item(ProjectItem {
    expr: item_expr,
    name_id: name,
  })?;
  let root = plan.push_node(PlanNode::Project {
    input: filter,
    item_li: item_li..item_li.saturating_add(1),
  })?;
  plan.root = root;
  plan.stmt_kind = StmtKind::Select;

  assert!(prune_columns(&mut plan));
  assert_eq!(scan_width(&plan), 1);
  assert!(matches!(
    plan.expr_ir().node(item_expr),
    Some(ExprNode::Column(1))
  ));
  let Some(PlanNode::Project { item_li, .. }) = plan.node(root) else {
    panic!("root must stay a projection");
  };
  let remapped_item = plan
    .project_item_li
    .get(item_li.start as usize)
    .map(|item| item.expr)
    .expect("project item");
  assert!(matches!(
    plan.expr_ir().node(remapped_item),
    Some(ExprNode::Column(0))
  ));
  let Some(PlanNode::Filter { pred, .. }) = plan.node(filter) else {
    panic!("filter must stay a filter");
  };
  let Some(ExprNode::Param(slot_idx)) = plan.expr_ir().node(*pred) else {
    panic!("filter predicate must remain a slot parameter");
  };
  let Some(Slot::Subquery(reference)) = plan.slot_li.get(*slot_idx as usize) else {
    panic!("slot must remain a subquery reference");
  };
  let remapped_left = plan
    .expr_arg_li
    .get(reference.left_li.start as usize)
    .copied()
    .expect("left operand");
  assert!(matches!(
    plan.expr_ir().node(remapped_left),
    Some(ExprNode::Column(0))
  ));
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

#[test]
fn an_uncorrelated_subquery_plan_is_pruned_to_its_output() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  plan.push_col_ref(ColId::new(1))?;
  plan.push_col_ref(ColId::new(2))?;
  let inner_scan = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(2),
    schema_sig: 1,
    scope_id: None,
    col_li: 0..2,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  let int8 = ExprTy {
    sql_type: SqlType::Int8,
    nullable: false,
  };
  let inner_expr = plan.push_expr(ExprNode::Column(0), int8)?;
  let inner_name = plan.push_name("k")?;
  let inner_items = plan.push_project_item(ProjectItem {
    expr: inner_expr,
    name_id: inner_name,
  })?;
  let sub_root = plan.push_node(PlanNode::Project {
    input: inner_scan,
    item_li: inner_items..inner_items.saturating_add(1),
  })?;

  plan.push_col_ref(ColId::new(1))?;
  plan.push_col_ref(ColId::new(2))?;
  let outer_scan = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(1),
    schema_sig: 1,
    scope_id: None,
    col_li: 2..4,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  let left = plan.push_expr(ExprNode::Column(0), int8)?;
  let start = plan.push_expr_arg(left)?;
  let slot = plan.push_slot(Slot::Subquery(SubqueryRef {
    plan: sub_root,
    kind: SubqueryKind::In,
    left_li: start..start.saturating_add(1),
    elem_ty: SqlType::Int8,
  }))?;
  let pred = plan.push_expr(
    ExprNode::Param(slot),
    ExprTy {
      sql_type: SqlType::Bool,
      nullable: true,
    },
  )?;
  let filter = plan.push_node(PlanNode::Filter {
    input: outer_scan,
    pred,
  })?;
  let out_expr = plan.push_expr(ExprNode::Column(0), int8)?;
  let out_name = plan.push_name("id")?;
  let out_items = plan.push_project_item(ProjectItem {
    expr: out_expr,
    name_id: out_name,
  })?;
  let root = plan.push_node(PlanNode::Project {
    input: filter,
    item_li: out_items..out_items.saturating_add(1),
  })?;
  plan.root = root;
  plan.stmt_kind = StmtKind::Select;

  assert!(prune_columns(&mut plan));
  let Some(PlanNode::Scan(scan)) = plan.node(inner_scan) else {
    panic!("inner scan must remain");
  };
  assert_eq!((scan.col_li.end - scan.col_li.start) as usize, 1);
  let Some(PlanNode::Scan(scan)) = plan.node(outer_scan) else {
    panic!("outer scan must remain");
  };
  assert_eq!((scan.col_li.end - scan.col_li.start) as usize, 1);
  Ok(())
}

#[test]
fn filter_output_narrows_to_columns_required_above() -> Result<(), Error> {
  let int8 = ExprTy {
    sql_type: SqlType::Int8,
    nullable: false,
  };
  let text = ExprTy {
    sql_type: SqlType::Text,
    nullable: true,
  };
  let bool_ty = ExprTy {
    sql_type: SqlType::Bool,
    nullable: true,
  };
  let mut plan = PlanIr::new();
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
    order_li: Vec::new(),
  })))?;
  let left = plan.push_expr(ExprNode::Column(1), text)?;
  let right = plan.push_expr(ExprNode::Column(1), text)?;
  let pred = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left,
      right,
    },
    bool_ty,
  )?;
  let filter = plan.push_node(PlanNode::Filter { input: scan, pred })?;
  let out = plan.push_expr(ExprNode::Column(0), int8)?;
  let name = plan.push_name("id")?;
  let items = plan.push_project_item(ProjectItem {
    expr: out,
    name_id: name,
  })?;
  let root = plan.push_node(PlanNode::Project {
    input: filter,
    item_li: items..items.saturating_add(1),
  })?;
  plan.root = root;
  plan.stmt_kind = StmtKind::Select;

  let lookup = |table_id: TableId, col_id: ColId| -> Option<ExprTy> {
    if table_id != TableId::new(1) {
      return None;
    }
    match col_id.get() {
      1 => Some(int8),
      2 => Some(text),
      _ => None,
    }
  };
  assert!(prune_columns_narrow_filters(&mut plan, &lookup));
  assert_eq!(scan_width(&plan), 2);
  let new_filter = PlanId(u32::try_from(plan.node_li.len() - 1).unwrap_or(u32::MAX));
  let Some(PlanNode::Filter { input, .. }) = plan.node(new_filter) else {
    panic!("narrowed filter must stay below the inserted projection");
  };
  assert_eq!(*input, scan);
  let Some(PlanNode::Project { input, item_li }) = plan.node(filter) else {
    panic!("filter output must be wrapped in a projection");
  };
  assert_eq!(*input, new_filter);
  assert_eq!(item_li.end - item_li.start, 1);
  let item = plan
    .project_item_li
    .get(item_li.start as usize)
    .copied()
    .ok_or(Error::Internal("project item vanished"))?;
  assert_eq!(plan.expr_ty(item.expr).sql_type, SqlType::Int8);
  assert_eq!(
    plan.expr_node_li.get(item.expr.index()),
    Some(&ExprNode::Column(0))
  );
  Ok(())
}

#[test]
fn subquery_filters_keep_their_shape_when_narrowing() -> Result<(), Error> {
  let int8 = ExprTy {
    sql_type: SqlType::Int8,
    nullable: false,
  };
  let text = ExprTy {
    sql_type: SqlType::Text,
    nullable: true,
  };
  let bool_ty = ExprTy {
    sql_type: SqlType::Bool,
    nullable: true,
  };
  let mut plan = PlanIr::new();
  for col in 1..=2 {
    plan.push_col_ref(ColId::new(col))?;
  }
  let sub_scan = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(2),
    schema_sig: 1,
    scope_id: None,
    col_li: 0..2,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  let left = plan.push_expr(ExprNode::Column(1), text)?;
  let right = plan.push_expr(ExprNode::Column(1), text)?;
  let pred = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left,
      right,
    },
    bool_ty,
  )?;
  let sub_filter = plan.push_node(PlanNode::Filter {
    input: sub_scan,
    pred,
  })?;
  let sub_out = plan.push_expr(ExprNode::Column(0), int8)?;
  let sub_name = plan.push_name("id")?;
  let sub_items = plan.push_project_item(ProjectItem {
    expr: sub_out,
    name_id: sub_name,
  })?;
  let sub_root = plan.push_node(PlanNode::Project {
    input: sub_filter,
    item_li: sub_items..sub_items.saturating_add(1),
  })?;
  let sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
    plan: sub_root,
    kind: SubqueryKind::Scalar,
    left_li: 0..0,
    elem_ty: SqlType::Int8,
  }))?;
  let main_expr = plan.push_expr(ExprNode::Param(sub_slot), int8)?;
  let main_name = plan.push_name("v")?;
  let main_items = plan.push_project_item(ProjectItem {
    expr: main_expr,
    name_id: main_name,
  })?;
  let single = plan.push_node(PlanNode::SingleRow)?;
  let main_root = plan.push_node(PlanNode::Project {
    input: single,
    item_li: main_items..main_items.saturating_add(1),
  })?;
  plan.root = main_root;
  plan.stmt_kind = StmtKind::Select;

  let lookup = |table_id: TableId, col_id: ColId| -> Option<ExprTy> {
    if table_id != TableId::new(2) {
      return None;
    }
    match col_id.get() {
      1 => Some(int8),
      2 => Some(text),
      _ => None,
    }
  };
  let node_cnt = plan.node_li.len();
  assert!(!prune_columns_narrow_filters(&mut plan, &lookup));
  assert_eq!(plan.node_li.len(), node_cnt);
  assert!(matches!(
    plan.node(sub_filter),
    Some(PlanNode::Filter { .. })
  ));
  Ok(())
}
