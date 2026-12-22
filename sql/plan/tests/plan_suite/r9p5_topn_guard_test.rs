//! r9p5: window partition and vector top-N must pass the shared pushdown guard.

use anydb_base::SqlType;
use anydb_expr::{BinaryOp, ColumnHint, ExprNode, FuncId};
use anydb_plan::{
  Error, PlanIr, PlanNode, SortKey, WindowFunc, WindowItem, WindowNode,
  opt::{LocalExec, PushdownPlan, SplitterCtx, ScanPushdown},
};
use anydb_sql_ir::{NullOrder, SortDir};

use crate::support::{build_scan, expr, split_plan};

fn window_partition_top_n_plan(
  order_dir: SortDir,
  null_order: NullOrder,
  partition_slot: u32,
  scan_col_cnt: u32,
) -> Result<PlanIr, Error> {
  let mut plan = PlanIr::new();
  let partition_col = expr(&mut plan, ExprNode::Column(partition_slot), SqlType::Int8)?;
  let order_col = expr(&mut plan, ExprNode::Column(0), SqlType::Int8)?;
  let scan = build_scan(&mut plan, scan_col_cnt, None)?;
  let partition = plan.push_expr_ref(partition_col)?;
  let order_key = plan.push_sort_key(SortKey {
    expr: order_col,
    dir: order_dir,
    null_order,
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
    input_col_len: scan_col_cnt,
    qualify: None,
  }))?;
  let rn = expr(&mut plan, ExprNode::Column(scan_col_cnt), SqlType::Int8)?;
  let five = expr(&mut plan, ExprNode::Int8(5), SqlType::Int8)?;
  let bound = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Le,
      left: rn,
      right: five,
    },
    SqlType::Bool,
  )?;
  let root = plan.push_node(PlanNode::Filter {
    input: window,
    pred: bound,
  })?;
  Ok(plan.with_root(root))
}

fn vector_top_n_plan(null_order: NullOrder, rls: bool) -> Result<PlanIr, Error> {
  let mut plan = PlanIr::new();
  let left = expr(&mut plan, ExprNode::Column(0), SqlType::Vector)?;
  let right = expr(&mut plan, ExprNode::Column(1), SqlType::Vector)?;
  let policy = rls
    .then(|| expr(&mut plan, ExprNode::Bool(true), SqlType::Bool))
    .transpose()?;
  let scan = build_scan(&mut plan, 2, policy)?;
  if rls {
    plan.mark_rls_scan(scan);
  }
  let arg_start = plan.mark_expr_arg();
  plan.push_expr_arg(left)?;
  plan.push_expr_arg(right)?;
  let arg_li = plan.expr_arg_range_tail(arg_start)?;
  let metric = expr(
    &mut plan,
    ExprNode::FuncCall {
      id: FuncId::VecL2Distance,
      arg_li,
    },
    SqlType::Float8,
  )?;
  let key = plan.push_sort_key(SortKey {
    expr: metric,
    dir: SortDir::Asc,
    null_order,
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
  Ok(plan.with_root(root))
}

fn has_topn(split: &PushdownPlan) -> bool {
  split.has_exec(|exec| matches!(exec, ScanPushdown::TopN { .. }))
}

#[test]
fn r9p5_window_partition_top_n_checks_null_order_and_projections() -> Result<(), Error> {
  // PG ASC defaults to NULLS LAST, while TiKV's forward scan places NULLs first.
  let plan = window_partition_top_n_plan(SortDir::Asc, NullOrder::Default, 0, 2)?;
  let split = split_plan(&plan, SplitterCtx::default())?;
  assert!(!has_topn(&split));
  assert!(!split.has_local(|local| matches!(local, LocalExec::PartitionTopN)));
  assert!(split.has_local(|local| matches!(local, LocalExec::WindowAgg)));

  let plan = window_partition_top_n_plan(SortDir::Asc, NullOrder::First, 0, 2)?;
  let split = split_plan(&plan, SplitterCtx::default())?;
  assert!(has_topn(&split));
  assert!(split.has_local(|local| matches!(local, LocalExec::PartitionTopN)));

  // A NOT NULL key never yields a NULL, so the requested NULLS LAST is exact.
  let plan = window_partition_top_n_plan(SortDir::Asc, NullOrder::Last, 0, 2)?;
  let ctx = SplitterCtx {
    col_hint_li: vec![ColumnHint::new(SqlType::Int8).with_not_null()],
    ..SplitterCtx::default()
  };
  let split = split_plan(&plan, ctx)?;
  assert!(has_topn(&split));
  Ok(())
}

#[test]
fn r9p5_window_partition_top_n_rejects_unsafe_partition_and_rls_keys() -> Result<(), Error> {
  // Partition slot 5 is outside the two-column scan row.
  let plan = window_partition_top_n_plan(SortDir::Asc, NullOrder::First, 5, 2)?;
  let split = split_plan(&plan, SplitterCtx::default())?;
  assert!(!has_topn(&split));
  assert!(!split.has_local(|local| matches!(local, LocalExec::PartitionTopN)));

  // A cast sort key can raise and is not leakproof across a row-security barrier.
  let mut plan = PlanIr::new();
  let partition_col = expr(&mut plan, ExprNode::Column(1), SqlType::Int8)?;
  let order_col = expr(&mut plan, ExprNode::Column(0), SqlType::Int8)?;
  let cast = expr(
    &mut plan,
    ExprNode::Cast {
      arg: order_col,
      to: SqlType::Float8,
      type_mod: -1,
    },
    SqlType::Float8,
  )?;
  let zero = expr(&mut plan, ExprNode::Int8(0), SqlType::Int8)?;
  let policy = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Ge,
      left: order_col,
      right: zero,
    },
    SqlType::Bool,
  )?;
  let scan = build_scan(&mut plan, 2, Some(policy))?;
  plan.mark_rls_scan(scan);
  let partition = plan.push_expr_ref(partition_col)?;
  let order_key = plan.push_sort_key(SortKey {
    expr: cast,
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
  let rn = expr(&mut plan, ExprNode::Column(2), SqlType::Int8)?;
  let five = expr(&mut plan, ExprNode::Int8(5), SqlType::Int8)?;
  let bound = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Le,
      left: rn,
      right: five,
    },
    SqlType::Bool,
  )?;
  let root = plan.push_node(PlanNode::Filter {
    input: window,
    pred: bound,
  })?;
  let plan = plan.with_root(root);
  let split = split_plan(&plan, SplitterCtx::default())?;
  assert!(!has_topn(&split));
  Ok(())
}

#[test]
fn r9p5_vector_top_n_checks_null_order_and_rls() -> Result<(), Error> {
  let plan = vector_top_n_plan(NullOrder::Default, false)?;
  let split = split_plan(&plan, SplitterCtx::default())?;
  assert!(!has_topn(&split));
  assert!(split.has_local(|local| matches!(local, LocalExec::Sort)));

  let plan = vector_top_n_plan(NullOrder::First, false)?;
  let split = split_plan(&plan, SplitterCtx::default())?;
  assert!(has_topn(&split));

  let plan = vector_top_n_plan(NullOrder::First, true)?;
  let split = split_plan(&plan, SplitterCtx::default())?;
  assert!(!has_topn(&split));
  Ok(())
}


fn project_top_n_plan(null_order: NullOrder, swap: bool) -> Result<PlanIr, Error> {
  use anydb_plan::ProjectItem;
  let mut plan = PlanIr::new();
  let col0 = expr(&mut plan, ExprNode::Column(0), SqlType::Int8)?;
  let col1 = expr(&mut plan, ExprNode::Column(1), SqlType::Int8)?;
  let scan = build_scan(&mut plan, 2, None)?;
  let item_start = plan.mark_project_item();
  if swap {
    plan.push_project_item(ProjectItem {
      expr: col1,
      name_id: 0,
    })?;
    plan.push_project_item(ProjectItem {
      expr: col0,
      name_id: 0,
    })?;
  } else {
    plan.push_project_item(ProjectItem {
      expr: col0,
      name_id: 0,
    })?;
    plan.push_project_item(ProjectItem {
      expr: col1,
      name_id: 0,
    })?;
  }
  let item_li = plan.project_range_tail(item_start)?;
  let project = plan.push_node(PlanNode::Project {
    input: scan,
    item_li,
  })?;
  let key = plan.push_sort_key(SortKey {
    expr: col0,
    dir: SortDir::Asc,
    null_order,
  })?;
  let sort = plan.push_node(PlanNode::Sort {
    input: project,
    key_li: key..key.saturating_add(1),
  })?;
  let limit = expr(&mut plan, ExprNode::Int8(3), SqlType::Int8)?;
  let root = plan.push_node(PlanNode::Limit {
    input: sort,
    limit: Some(limit),
    offset: None,
    ties: None,
  })?;
  Ok(plan.with_root(root))
}

#[test]
fn identity_projection_keeps_not_null_top_n_pushdown() -> Result<(), Error> {
  let plan = project_top_n_plan(NullOrder::Last, false)?;
  let split = split_plan(
    &plan,
    SplitterCtx {
      col_hint_li: vec![
        ColumnHint::new(SqlType::Int8).with_not_null(),
        ColumnHint::new(SqlType::Int8),
      ],
      ..SplitterCtx::default()
    },
  )?;
  assert!(has_topn(&split), "{:?}", split.exec_li);

  let plan = project_top_n_plan(NullOrder::Last, false)?;
  let split = split_plan(&plan, SplitterCtx::default())?;
  assert!(!has_topn(&split));

  // A direct reordering projection resolves the key to scan slot 1, so the
  // NOT NULL hint of the underlying scan column still applies.
  let plan = project_top_n_plan(NullOrder::Last, true)?;
  let split = split_plan(
    &plan,
    SplitterCtx {
      col_hint_li: vec![
        ColumnHint::new(SqlType::Int8),
        ColumnHint::new(SqlType::Int8).with_not_null(),
      ],
      ..SplitterCtx::default()
    },
  )?;
  assert!(has_topn(&split), "{:?}", split.exec_li);
  Ok(())
}
