//! Narrow-filter and uncorrelated subquery column pruning tests.

use super::*;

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
