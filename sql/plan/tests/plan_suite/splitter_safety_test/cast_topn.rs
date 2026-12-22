//! Cast, top-N, float/locale sort, and RLS precedence splitter tests.

use super::*;

fn cast_predicate(
  from: SqlType,
  to: SqlType,
  right_node: ExprNode,
  right_ty: SqlType,
) -> Result<PlanIr, Error> {
  let mut plan = PlanIr::new();
  let col = expr(&mut plan, ExprNode::Column(0), from)?;
  let cast = expr(
    &mut plan,
    ExprNode::Cast {
      arg: col,
      to,
      type_mod: -1,
    },
    to,
  )?;
  let right = expr(&mut plan, right_node, right_ty)?;
  let filter = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: cast,
      right,
    },
    SqlType::Bool,
  )?;
  let scan = build_scan(&mut plan, 1, Some(filter))?;
  Ok(plan.with_root(scan))
}

fn assert_local_filter(plan: &PlanIr, hint: ColumnHint) -> Result<(), Error> {
  let split = split_plan(
    plan,
    SplitterCtx {
      col_hint_li: vec![hint],
      ..SplitterCtx::default()
    },
  )?;
  assert!(!split.has_exec(|exec| matches!(exec, ScanPushdown::Selection { .. })));
  assert!(split.has_local(|local| matches!(local, LocalExec::LocalFilter { .. })));
  Ok(())
}

#[test]
fn r9p5a_cast_to_float_numeric_and_error_targets_stay_local() -> Result<(), Error> {
  // A cast to float8 produces a derived float that can carry infinity/NaN.
  let float_plan = cast_predicate(
    SqlType::Int4,
    SqlType::Float8,
    ExprNode::Float8(5.0),
    SqlType::Float8,
  )?;
  assert_local_filter(&float_plan, ColumnHint::new(SqlType::Int4))?;

  // A cast to numeric has no declared precision and may exceed MyDecimal.
  let numeric_plan = cast_predicate(
    SqlType::Int4,
    SqlType::Numeric,
    ExprNode::Int8(5),
    SqlType::Int8,
  )?;
  assert_local_filter(&numeric_plan, ColumnHint::new(SqlType::Int4))?;

  // Date and uuid conversions parse text and can raise at run time.
  let date_plan = cast_predicate(
    SqlType::Int4,
    SqlType::Date,
    ExprNode::Text("2024-01-01"),
    SqlType::Date,
  )?;
  assert_local_filter(&date_plan, ColumnHint::new(SqlType::Int4))?;

  let uuid_plan = cast_predicate(
    SqlType::Int4,
    SqlType::Uuid,
    ExprNode::Text("00000000-0000-0000-0000-000000000000"),
    SqlType::Uuid,
  )?;
  assert_local_filter(&uuid_plan, ColumnHint::new(SqlType::Int4))?;
  Ok(())
}

#[test]
fn r9p5a_derived_float_and_numeric_predicates_stay_local() -> Result<(), Error> {
  // A CASE expression whose output type is float8 requires the finite guard
  // even when every branch is a finite literal.
  let mut plan = PlanIr::new();
  let cond = expr(&mut plan, ExprNode::Column(0), SqlType::Bool)?;
  let one = expr(&mut plan, ExprNode::Float8(1.0), SqlType::Float8)?;
  let two = expr(&mut plan, ExprNode::Float8(2.0), SqlType::Float8)?;
  let arg_start = plan.mark_expr_arg();
  plan.push_expr_arg(cond)?;
  plan.push_expr_arg(one)?;
  let when_li = plan.expr_arg_range_tail(arg_start)?;
  let derived_float = expr(
    &mut plan,
    ExprNode::Case {
      when_li,
      default: two,
    },
    SqlType::Float8,
  )?;
  let bound = expr(&mut plan, ExprNode::Float8(1.5), SqlType::Float8)?;
  let filter = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: derived_float,
      right: bound,
    },
    SqlType::Bool,
  )?;
  let scan = build_scan(&mut plan, 1, Some(filter))?;
  let plan = plan.with_root(scan);
  assert_local_filter(&plan, ColumnHint::new(SqlType::Bool))?;

  // A cast-derived numeric operand nested in arithmetic still reaches the
  // unsafe numeric guard.
  let mut plan = PlanIr::new();
  let col = expr(&mut plan, ExprNode::Column(0), SqlType::Int4)?;
  let cast = expr(
    &mut plan,
    ExprNode::Cast {
      arg: col,
      to: SqlType::Numeric,
      type_mod: -1,
    },
    SqlType::Numeric,
  )?;
  let one = expr(&mut plan, ExprNode::Int4(1), SqlType::Int4)?;
  let derived_numeric = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: cast,
      right: one,
    },
    SqlType::Numeric,
  )?;
  let bound = expr(&mut plan, ExprNode::Int8(5), SqlType::Int8)?;
  let filter = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: derived_numeric,
      right: bound,
    },
    SqlType::Bool,
  )?;
  let scan = build_scan(&mut plan, 1, Some(filter))?;
  let plan = plan.with_root(scan);
  assert_local_filter(&plan, ColumnHint::new(SqlType::Int4))?;
  Ok(())
}

#[test]
fn r9p5a_safe_widening_and_literals_still_push() -> Result<(), Error> {
  // Widening integer casts keep pushing.
  let widening = cast_filter(SqlType::Int1, SqlType::Int8)?;
  let split = split_plan(
    &widening,
    SplitterCtx {
      col_hint_li: vec![ColumnHint::new(SqlType::Int1)],
      ..SplitterCtx::default()
    },
  )?;
  assert!(split.has_exec(|exec| matches!(exec, ScanPushdown::Selection { .. })));

  // Comparing an integer column with a finite float literal stays exact.
  let mut plan = PlanIr::new();
  let col = expr(&mut plan, ExprNode::Column(0), SqlType::Int4)?;
  let literal = expr(&mut plan, ExprNode::Float8(1.5), SqlType::Float8)?;
  let filter = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: col,
      right: literal,
    },
    SqlType::Bool,
  )?;
  let scan = build_scan(&mut plan, 1, Some(filter))?;
  let plan = plan.with_root(scan);
  let split = split_plan(
    &plan,
    SplitterCtx {
      col_hint_li: vec![ColumnHint::new(SqlType::Int4)],
      ..SplitterCtx::default()
    },
  )?;
  assert!(split.has_exec(|exec| matches!(exec, ScanPushdown::Selection { .. })));

  // Rendering an integer as text is total and keeps pushing.
  let text_cast = cast_predicate(
    SqlType::Int4,
    SqlType::Text,
    ExprNode::Text("5"),
    SqlType::Text,
  )?;
  let split = split_plan(
    &text_cast,
    SplitterCtx {
      col_hint_li: vec![ColumnHint::new(SqlType::Int4)],
      ..SplitterCtx::default()
    },
  )?;
  assert!(split.has_exec(|exec| matches!(exec, ScanPushdown::Selection { .. })));
  Ok(())
}

fn projection_sort_limit_plan(
  sort_item: &str,
  multi_project: bool,
) -> Result<PlanIr, Error> {
  let mut plan = PlanIr::new();
  let scan = build_scan(&mut plan, 2, None)?;
  let name_k = plan.push_name("k")?;
  let name_x = plan.push_name("x")?;
  let start = plan.mark_project_item();
  // Projection emits (k, v + 1 AS x).
  let k = expr(&mut plan, ExprNode::Column(0), SqlType::Int8)?;
  let v = expr(&mut plan, ExprNode::Column(1), SqlType::Int8)?;
  let one = expr(&mut plan, ExprNode::Int8(1), SqlType::Int8)?;
  let x = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: v,
      right: one,
    },
    SqlType::Int8,
  )?;
  plan.push_project_item(ProjectItem {
    expr: k,
    name_id: name_k,
  })?;
  plan.push_project_item(ProjectItem {
    expr: x,
    name_id: name_x,
  })?;
  let item_li = plan.project_range_tail(start)?;
  let mut proj = plan.push_node(PlanNode::Project {
    input: scan,
    item_li,
  })?;
  if multi_project {
    let outer_k = expr(&mut plan, ExprNode::Column(0), SqlType::Int8)?;
    let outer_start = plan.mark_project_item();
    plan.push_project_item(ProjectItem {
      expr: outer_k,
      name_id: name_k,
    })?;
    let outer_li = plan.project_range_tail(outer_start)?;
    proj = plan.push_node(PlanNode::Project {
      input: proj,
      item_li: outer_li,
    })?;
  } else {
    let x_col = expr(&mut plan, ExprNode::Column(1), SqlType::Int8)?;
    let hundred = expr(&mut plan, ExprNode::Int8(100), SqlType::Int8)?;
    let pred = expr(
      &mut plan,
      ExprNode::Binary {
        op: BinaryOp::Gt,
        left: x_col,
        right: hundred,
      },
      SqlType::Bool,
    )?;
    proj = plan.push_node(PlanNode::Filter {
      input: proj,
      pred,
    })?;
  }
  let sort_expr = if sort_item == "composite" {
    let col = expr(&mut plan, ExprNode::Column(0), SqlType::Int8)?;
    let one = expr(&mut plan, ExprNode::Int8(1), SqlType::Int8)?;
    expr(
      &mut plan,
      ExprNode::Binary {
        op: BinaryOp::Add,
        left: col,
        right: one,
      },
      SqlType::Int8,
    )?
  } else {
    expr(&mut plan, ExprNode::Column(0), SqlType::Int8)?
  };
  let key = plan.push_sort_key(SortKey {
    expr: sort_expr,
    dir: SortDir::Asc,
    null_order: NullOrder::First,
  })?;
  let sort = plan.push_node(PlanNode::Sort {
    input: proj,
    key_li: key..key.saturating_add(1),
  })?;
  let five = expr(&mut plan, ExprNode::Int8(5), SqlType::Int8)?;
  let root = plan.push_node(PlanNode::Limit {
    input: sort,
    limit: Some(five),
    offset: None,
    ties: None,
  })?;
  Ok(plan.with_root(root))
}

#[test]
fn r10p2_topn_rejects_filter_above_projection_and_ambiguous_sorts() -> Result<(), Error> {
  let ctx = || SplitterCtx {
    col_hint_li: vec![ColumnHint::new(SqlType::Int8); 2],
    ..SplitterCtx::default()
  };
  let split = split_plan(&projection_sort_limit_plan("plain", false)?, ctx())?;
  assert!(
    !split.has_exec(|exec| matches!(exec, ScanPushdown::TopN { .. })),
    "filter above projection must keep top-N local: {:?}",
    split.exec_li
  );
  assert!(split.has_local(|local| matches!(local, LocalExec::Sort)));
  assert!(split.has_local(|local| matches!(local, LocalExec::LocalFilter { .. })));

  let composite = split_plan(&projection_sort_limit_plan("composite", false)?, ctx())?;
  assert!(
    !composite.has_exec(|exec| matches!(exec, ScanPushdown::TopN { .. })),
    "composite projected sort key must stay local: {:?}",
    composite.exec_li
  );

  let multi = split_plan(&projection_sort_limit_plan("plain", true)?, ctx())?;
  assert!(
    !multi.has_exec(|exec| matches!(exec, ScanPushdown::TopN { .. })),
    "multi-layer projection must stay local: {:?}",
    multi.exec_li
  );
  Ok(())
}

#[test]
fn r10p2_project_over_window_does_not_trigger_partition_top_n() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let scan = build_scan(&mut plan, 2, None)?;
  let partition_col = expr(&mut plan, ExprNode::Column(0), SqlType::Int8)?;
  let order_col = expr(&mut plan, ExprNode::Column(0), SqlType::Int8)?;
  let partition = plan.push_expr_ref(partition_col)?;
  let order_key = plan.push_sort_key(SortKey {
    expr: order_col,
    dir: SortDir::Asc,
    null_order: NullOrder::First,
  })?;
  let window_item = plan.push_window_item(WindowItem {
    func: WindowFunc::RowNumber,
    arg: None,
    offset: None,
    default: None,
    filter: None,
    partition_li: partition..partition.saturating_add(1),
    order_li: order_key..order_key.saturating_add(1),
    frame: None,
  })?;
  let window_ref = plan.push_window_ref(window_item)?;
  let window = plan.push_node(PlanNode::Window(WindowNode {
    input: scan,
    window_li: window_ref..window_ref.saturating_add(1),
    input_col_len: 2,
    qualify: None,
  }))?;
  // Projection orders (k, row_number, d); output slot 2 is the unrelated d.
  let name_k = plan.push_name("k")?;
  let name_rn = plan.push_name("rn")?;
  let name_d = plan.push_name("d")?;
  let start = plan.mark_project_item();
  for (slot, name) in [(0u32, name_k), (2, name_rn), (1, name_d)] {
    let item_expr = expr(&mut plan, ExprNode::Column(slot), SqlType::Int8)?;
    plan.push_project_item(ProjectItem {
      expr: item_expr,
      name_id: name,
    })?;
  }
  let item_li = plan.project_range_tail(start)?;
  let project = plan.push_node(PlanNode::Project {
    input: window,
    item_li,
  })?;
  // d <= 5 references project output slot 2, which equals the old ambiguous
  // row-number slot check.
  let d_col = expr(&mut plan, ExprNode::Column(2), SqlType::Int8)?;
  let five = expr(&mut plan, ExprNode::Int8(5), SqlType::Int8)?;
  let bound = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Le,
      left: d_col,
      right: five,
    },
    SqlType::Bool,
  )?;
  let root = plan.push_node(PlanNode::Filter {
    input: project,
    pred: bound,
  })?;
  let plan = plan.with_root(root);
  let split = split_plan(
    &plan,
    SplitterCtx {
      col_hint_li: vec![ColumnHint::new(SqlType::Int8); 2],
      ..SplitterCtx::default()
    },
  )?;
  assert!(
    !split.has_exec(|exec| matches!(exec, ScanPushdown::TopN { .. })),
    "projection over window must not trigger partition top-N: {:?}",
    split.exec_li
  );
  assert!(!split.has_local(|local| matches!(local, LocalExec::PartitionTopN)));
  Ok(())
}

#[test]
fn r10p2_float_and_locale_sort_keys_stay_local() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let col = expr(&mut plan, ExprNode::Column(0), SqlType::Float8)?;
  let scan = build_scan(&mut plan, 1, None)?;
  let key = plan.push_sort_key(SortKey {
    expr: col,
    dir: SortDir::Desc,
    null_order: NullOrder::Last,
  })?;
  let sort = plan.push_node(PlanNode::Sort {
    input: scan,
    key_li: key..key.saturating_add(1),
  })?;
  let one = expr(&mut plan, ExprNode::Int8(1), SqlType::Int8)?;
  let root = plan.push_node(PlanNode::Limit {
    input: sort,
    limit: Some(one),
    offset: None,
    ties: None,
  })?;
  let plan = plan.with_root(root);
  let split = split_plan(
    &plan,
    SplitterCtx {
      col_hint_li: vec![ColumnHint::new(SqlType::Float8)],
      ..SplitterCtx::default()
    },
  )?;
  assert!(!split.has_exec(|exec| matches!(exec, ScanPushdown::TopN { .. })));
  assert!(split.has_local(|local| matches!(local, LocalExec::Sort)));

  let mut plan = PlanIr::new();
  let col = expr(&mut plan, ExprNode::Column(0), SqlType::Text)?;
  let scan = build_scan(&mut plan, 1, None)?;
  let key = plan.push_sort_key(SortKey {
    expr: col,
    dir: SortDir::Asc,
    null_order: NullOrder::First,
  })?;
  let sort = plan.push_node(PlanNode::Sort {
    input: scan,
    key_li: key..key.saturating_add(1),
  })?;
  let five = expr(&mut plan, ExprNode::Int8(5), SqlType::Int8)?;
  let root = plan.push_node(PlanNode::Limit {
    input: sort,
    limit: Some(five),
    offset: None,
    ties: None,
  })?;
  let plan = plan.with_root(root);
  let mut hint = ColumnHint::new(SqlType::Text);
  hint.collation = CollationHint::Locale;
  let split = split_plan(
    &plan,
    SplitterCtx {
      col_hint_li: vec![hint],
      ..SplitterCtx::default()
    },
  )?;
  assert!(!split.has_exec(|exec| matches!(exec, ScanPushdown::TopN { .. })));
  assert!(split.has_local(|local| matches!(local, LocalExec::Sort)));
  Ok(())
}

#[test]
fn r10p2_rls_predicate_precedes_above_user_filter() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let col = expr(&mut plan, ExprNode::Column(0), SqlType::Text)?;
  let cast = expr(
    &mut plan,
    ExprNode::Cast {
      arg: col,
      to: SqlType::Date,
      type_mod: -1,
    },
    SqlType::Date,
  )?;
  let date = expr(&mut plan, ExprNode::Text("2024-01-01"), SqlType::Date)?;
  let policy = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: cast,
      right: date,
    },
    SqlType::Bool,
  )?;
  let scan = build_scan(&mut plan, 1, Some(policy))?;
  plan.mark_rls_scan(scan);
  let name = plan.push_name("v")?;
  let col = expr(&mut plan, ExprNode::Column(0), SqlType::Text)?;
  let item = plan.push_project_item(ProjectItem {
    expr: col,
    name_id: name,
  })?;
  let project = plan.push_node(PlanNode::Project {
    input: scan,
    item_li: item..item.saturating_add(1),
  })?;
  let ucol = expr(&mut plan, ExprNode::Column(0), SqlType::Text)?;
  let ulit = expr(&mut plan, ExprNode::Text("x"), SqlType::Text)?;
  let user = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: ucol,
      right: ulit,
    },
    SqlType::Bool,
  )?;
  let root = plan.push_node(PlanNode::Filter {
    input: project,
    pred: user,
  })?;
  let plan = plan.with_root(root);
  let split = split_plan(
    &plan,
    SplitterCtx {
      col_hint_li: vec![ColumnHint::new(SqlType::Text)],
      ..SplitterCtx::default()
    },
  )?;
  let pred_li = split
    .local_li
    .iter()
    .find_map(|local| match local {
      LocalExec::LocalFilter { pred_li } => Some(pred_li.clone()),
      _ => None,
    })
    .ok_or(Error::InvalidPlan("missing local filter"))?;
  assert!(
    pred_li.len() >= 2 && pred_li[0] == policy && pred_li[1] == user,
    "RLS predicate must precede user filter: {pred_li:?}"
  );
  Ok(())
}
