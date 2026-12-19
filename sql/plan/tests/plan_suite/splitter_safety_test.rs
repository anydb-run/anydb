//! Pushdown safety: fallbacks, index projections, top-N, casts and row security.

use anydb_base::{
  ColId, IndexId, ScopeId, SqlType, StorageEpoch, StorageTier, TableId, TierPolicy,
  TierWritePolicy, Tso,
};
use anydb_catalog::IndexMeta;
use anydb_expr::{BinaryOp, CollationHint, ColumnHint, ExprNode, FuncId};
use anydb_plan::{
  AggregateNode, Error, IndexScanNode, JoinNode, OuterRef, PlanId, PlanIr, PlanNode, ProjectItem,
  ScanNode, ScanRoute, Slot, SortKey, SubqueryKind, SubqueryRef, WindowFunc, WindowItem,
  WindowNode,
  opt::{LocalExec, SplitterCtx, TiKvExec, detect_vector_top_n, scope_range},
};
use anydb_sql_ir::{JoinKind, NullOrder, SortDir};

use crate::support::{build_scan, expr, split_plan};

const HOT: TierPolicy = TierPolicy::HOT_ONLY;
const HYBRID: TierPolicy = TierPolicy {
  tier: StorageTier::Hybrid,
  write_policy: TierWritePolicy::ReadWrite,
  cold_after_sec: 60,
  cold_watermark_ts: Tso::new(77),
  cold_epoch: StorageEpoch::new(2),
};

#[test]
fn non_covering_index_fallback_keeps_every_upper_operator() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let col = expr(&mut plan, ExprNode::Column(0), SqlType::Int8)?;
  let five = expr(&mut plan, ExprNode::Int8(5), SqlType::Int8)?;
  let filter = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Ge,
      left: col,
      right: five,
    },
    SqlType::Bool,
  )?;
  let index = plan.push_node(PlanNode::IndexScan(Box::new(IndexScanNode {
    table_id: TableId::new(1),
    index_id: IndexId::new(1),
    schema_sig: 1,
    scope_id: None,
    col_li: 0..1,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    index_only: true,
    filter: Some(filter),
    tier_policy: HOT,
    order_li: Vec::new(),
  })))?;
  let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: index,
    group_li: 0..0,
    agg_li: 0..0,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let key = plan.push_sort_key(SortKey {
    expr: col,
    dir: SortDir::Asc,
    null_order: NullOrder::First,
  })?;
  let sort = plan.push_node(PlanNode::Sort {
    input: agg,
    key_li: key..key.saturating_add(1),
  })?;
  let limit = expr(&mut plan, ExprNode::Int8(3), SqlType::Int8)?;
  let root = plan.push_node(PlanNode::Limit {
    input: sort,
    limit: Some(limit),
    offset: Some(five),
    ties: None,
  })?;
  let plan = plan.with_root(root);
  let mut meta = IndexMeta::new(IndexId::new(1), "idx", 1, vec![ColId::new(1)]);
  meta.include_col_li = vec![ColId::new(2)];
  let ctx = SplitterCtx {
    index_meta: Some(meta),
    ..SplitterCtx::default()
  };
  let split = split_plan(&plan, ctx)?;
  assert!(!split.has_tikv());
  for expected in [
    LocalExec::KvScan,
    LocalExec::LocalFilter {
      pred_li: vec![filter],
    },
    LocalExec::FinalAgg,
    LocalExec::Sort,
  ] {
    assert!(
      split.local_li.contains(&expected),
      "missing {expected:?} in {:?}",
      split.local_li
    );
  }
  assert!(split.has_local(|local| matches!(local, LocalExec::Limit)));
  Ok(())
}
#[test]
fn nested_projection_is_not_pushed_but_a_direct_one_is() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let col = expr(&mut plan, ExprNode::Column(0), SqlType::Int8)?;
  let scan = build_scan(&mut plan, 1, None)?;
  let name = plan.push_name("v")?;
  let inner_item = plan.push_project_item(ProjectItem {
    expr: col,
    name_id: name,
  })?;
  let inner = plan.push_node(PlanNode::Project {
    input: scan,
    item_li: inner_item..inner_item.saturating_add(1),
  })?;
  let outer_item = plan.push_project_item(ProjectItem {
    expr: col,
    name_id: name,
  })?;
  let outer = plan.push_node(PlanNode::Project {
    input: inner,
    item_li: outer_item..outer_item.saturating_add(1),
  })?;
  let plan = plan.with_root(outer);
  let split = split_plan(&plan, SplitterCtx::default())?;
  assert!(!split.has_exec(|exec| matches!(exec, TiKvExec::Projection { .. })));

  let mut plan = PlanIr::new();
  let col = expr(&mut plan, ExprNode::Column(0), SqlType::Int8)?;
  let scan = build_scan(&mut plan, 1, None)?;
  let name = plan.push_name("v")?;
  let item = plan.push_project_item(ProjectItem {
    expr: col,
    name_id: name,
  })?;
  let root = plan.push_node(PlanNode::Project {
    input: scan,
    item_li: item..item.saturating_add(1),
  })?;
  let plan = plan.with_root(root);
  let split = split_plan(&plan, SplitterCtx::default())?;
  assert!(split.has_exec(|exec| matches!(exec, TiKvExec::Projection { .. })));
  Ok(())
}

#[test]
fn text_literal_predicate_is_pushed() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let col = expr(&mut plan, ExprNode::Column(0), SqlType::Text)?;
  let literal = expr(&mut plan, ExprNode::Text("abc"), SqlType::Text)?;
  let filter = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: col,
      right: literal,
    },
    SqlType::Bool,
  )?;
  let scan = build_scan(&mut plan, 1, Some(filter))?;
  let plan = plan.with_root(scan);
  let ctx = SplitterCtx {
    col_hint_li: vec![ColumnHint::new(SqlType::Text)],
    ..SplitterCtx::default()
  };
  let split = split_plan(&plan, ctx)?;
  assert!(split.has_exec(|exec| matches!(exec, TiKvExec::Selection { .. })));
  Ok(())
}

#[test]
fn order_by_limit_pushes_a_generic_top_n() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let col = expr(&mut plan, ExprNode::Column(0), SqlType::Int8)?;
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
  let limit = expr(&mut plan, ExprNode::Int8(3), SqlType::Int8)?;
  let root = plan.push_node(PlanNode::Limit {
    input: sort,
    limit: Some(limit),
    offset: None,
    ties: None,
  })?;
  let plan = plan.with_root(root);
  let split = split_plan(&plan, SplitterCtx::default())?;
  let topn = split.exec_li.iter().find_map(|exec| match exec {
    TiKvExec::TopN {
      k,
      vector_metric,
      paging_size,
      ..
    } => Some((*k, *vector_metric, *paging_size)),
    _ => None,
  });
  assert_eq!(topn, Some((3, None, 0)));
  assert_eq!(split.paging_size, 0);
  Ok(())
}

#[test]
fn partition_top_n_reads_the_row_number_filter_above_the_window() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let col = expr(&mut plan, ExprNode::Column(0), SqlType::Int8)?;
  let scan = build_scan(&mut plan, 2, None)?;
  let partition = plan.push_expr_ref(col)?;
  let order_key = plan.push_sort_key(SortKey {
    expr: col,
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
  assert!(split.has_exec(|exec| matches!(
    exec,
    TiKvExec::TopN {
      k: 5,
      vector_metric: None,
      ..
    }
  )));
  assert!(split.has_local(|local| matches!(local, LocalExec::PartitionTopN)));
  assert!(split.has_local(|local| matches!(local, LocalExec::WindowAgg)));
  Ok(())
}

#[test]
fn partition_top_n_qualify_allows_outer_projection() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let col = expr(&mut plan, ExprNode::Column(0), SqlType::Int8)?;
  let scan = build_scan(&mut plan, 2, None)?;
  let partition = plan.push_expr_ref(col)?;
  let order_key = plan.push_sort_key(SortKey {
    expr: col,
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
  let rn_slot = plan.push_slot(Slot::Window(0))?;
  let rn = expr(&mut plan, ExprNode::Param(rn_slot), SqlType::Int8)?;
  let five = expr(&mut plan, ExprNode::Int8(5), SqlType::Int8)?;
  let qualify = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Le,
      left: rn,
      right: five,
    },
    SqlType::Bool,
  )?;
  let window = plan.push_node(PlanNode::Window(WindowNode {
    input: scan,
    window_li: window_ref..window_ref.saturating_add(1),
    input_col_len: 2,
    qualify: Some(qualify),
  }))?;
  let name = plan.push_name("v")?;
  let item_expr = expr(&mut plan, ExprNode::Column(0), SqlType::Int8)?;
  let start = plan.mark_project_item();
  plan.push_project_item(ProjectItem {
    expr: item_expr,
    name_id: name,
  })?;
  let item_li = plan.project_range_tail(start)?;
  let root = plan.push_node(PlanNode::Project {
    input: window,
    item_li,
  })?;
  let plan = plan.with_root(root);
  let split = split_plan(
    &plan,
    SplitterCtx {
      col_hint_li: vec![ColumnHint::new(SqlType::Int8); 2],
      ..SplitterCtx::default()
    },
  )?;
  assert!(split.has_exec(|exec| matches!(
    exec,
    TiKvExec::TopN {
      k: 5,
      vector_metric: None,
      ..
    }
  )));
  assert!(split.has_local(|local| matches!(local, LocalExec::PartitionTopN)));
  Ok(())
}

#[test]
fn non_covering_index_pushes_index_look_up() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let root = plan.push_node(PlanNode::IndexScan(Box::new(IndexScanNode {
    table_id: TableId::new(1),
    index_id: IndexId::new(1),
    schema_sig: 1,
    scope_id: None,
    col_li: 0..2,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    index_only: false,
    filter: None,
    tier_policy: HOT,
    order_li: Vec::new(),
  })))?;
  let plan = plan.with_root(root);
  let ctx = SplitterCtx {
    index_meta: Some(IndexMeta::new(
      IndexId::new(1),
      "idx",
      1,
      vec![ColId::new(1)],
    )),
    col_hint_li: vec![
      ColumnHint::new(SqlType::Int8),
      ColumnHint::new(SqlType::Int8),
    ],
    ..SplitterCtx::default()
  };
  let split = split_plan(&plan, ctx)?;
  assert!(split.has_exec(|exec| matches!(
    exec,
    TiKvExec::IndexLookUp {
      primary_col_id_len: 1,
      ..
    }
  )));
  Ok(())
}

fn cast_filter(from: SqlType, to: SqlType) -> Result<PlanIr, Error> {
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
  let five = expr(&mut plan, ExprNode::Int8(5), SqlType::Int8)?;
  let filter = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: cast,
      right: five,
    },
    SqlType::Bool,
  )?;
  let scan = build_scan(&mut plan, 1, Some(filter))?;
  Ok(plan.with_root(scan))
}

#[test]
fn narrowing_cast_guard_stays_local_and_widening_pushes() -> Result<(), Error> {
  let narrowing = cast_filter(SqlType::Int4, SqlType::Int1)?;
  let ctx = SplitterCtx {
    col_hint_li: vec![ColumnHint::new(SqlType::Int4)],
    ..SplitterCtx::default()
  };
  let split = split_plan(&narrowing, ctx)?;
  assert!(!split.has_exec(|exec| matches!(exec, TiKvExec::Selection { .. })));
  assert!(split.has_local(|local| matches!(local, LocalExec::LocalFilter { .. })));

  let widening = cast_filter(SqlType::Int1, SqlType::Int8)?;
  let ctx = SplitterCtx {
    col_hint_li: vec![ColumnHint::new(SqlType::Int1)],
    ..SplitterCtx::default()
  };
  let split = split_plan(&widening, ctx)?;
  assert!(split.has_exec(|exec| matches!(exec, TiKvExec::Selection { .. })));
  Ok(())
}

#[test]
fn outer_reference_is_not_leakproof_across_a_row_security_barrier() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let col = expr(&mut plan, ExprNode::Column(0), SqlType::Int8)?;
  let forty_two = expr(&mut plan, ExprNode::Int8(42), SqlType::Int8)?;
  let policy = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Ge,
      left: col,
      right: forty_two,
    },
    SqlType::Bool,
  )?;
  let scan = build_scan(&mut plan, 1, Some(policy))?;
  plan.mark_rls_scan(scan);
  let slot = plan.push_slot(Slot::OuterRef(OuterRef {
    depth: 1,
    col_slot: 0,
  }))?;
  let outer = expr(&mut plan, ExprNode::Param(slot), SqlType::Bool)?;
  let root = plan.push_node(PlanNode::Filter {
    input: scan,
    pred: outer,
  })?;
  let plan = plan.with_root(root);
  let split = split_plan(&plan, SplitterCtx::default())?;
  assert!(split.has_exec(|exec| matches!(exec, TiKvExec::Selection { .. })));
  assert!(split.has_local(|local| matches!(
    local,
    LocalExec::LocalFilter { pred_li } if pred_li.contains(&outer)
  )));
  Ok(())
}

#[test]
fn subquery_reference_is_not_leakproof_across_the_barrier() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let col = expr(&mut plan, ExprNode::Column(0), SqlType::Int8)?;
  let forty_two = expr(&mut plan, ExprNode::Int8(42), SqlType::Int8)?;
  let policy = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Ge,
      left: col,
      right: forty_two,
    },
    SqlType::Bool,
  )?;
  let scan = build_scan(&mut plan, 1, Some(policy))?;
  plan.mark_rls_scan(scan);
  let slot = plan.push_slot(Slot::Subquery(SubqueryRef {
    plan: PlanId(0),
    kind: SubqueryKind::Scalar,
    left_li: 0..0,
    elem_ty: SqlType::Int8,
  }))?;
  let subquery = expr(&mut plan, ExprNode::Param(slot), SqlType::Bool)?;
  let root = plan.push_node(PlanNode::Filter {
    input: scan,
    pred: subquery,
  })?;
  let plan = plan.with_root(root);
  let split = split_plan(&plan, SplitterCtx::default())?;
  assert!(split.has_local(|local| matches!(
    local,
    LocalExec::LocalFilter { pred_li } if pred_li.contains(&subquery)
  )));
  Ok(())
}

#[test]
fn join_subtree_propagates_scope_and_tier_route() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let left = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(1),
    schema_sig: 1,
    scope_id: Some(ScopeId::new(3)),
    col_li: 0..1,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: HYBRID,
    order_li: Vec::new(),
  })))?;
  let right = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(2),
    schema_sig: 1,
    scope_id: Some(ScopeId::new(3)),
    col_li: 0..1,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: HYBRID,
    order_li: Vec::new(),
  })))?;
  let root = plan.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Inner,
    left,
    right,
    on: None,
  }))?;
  let plan = plan.with_root(root);
  let split = split_plan(&plan, SplitterCtx::default())?;
  assert_eq!(split.scope_id, Some(ScopeId::new(3)));
  assert_eq!(split.range_li, vec![scope_range(ScopeId::new(3))]);
  assert_eq!(
    split.scan_route,
    ScanRoute::HybridUnion {
      cold_watermark_ts: Tso::new(77)
    }
  );
  assert!(split.has_local(|local| matches!(local, LocalExec::Join)));
  Ok(())
}

#[test]
fn vector_top_n_accepts_the_default_sort_direction() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let metric = expr(
    &mut plan,
    ExprNode::FuncCall {
      id: FuncId::VecL2Distance,
      arg_li: 0..0,
    },
    SqlType::Float8,
  )?;
  let key = SortKey {
    expr: metric,
    dir: SortDir::Default,
    null_order: NullOrder::Default,
  };
  assert!(detect_vector_top_n(&plan.as_ref(), &[key], Some(5)).is_some());
  Ok(())
}

#[test]
fn top_n_accepts_any_null_placement_only_for_a_not_null_key() -> Result<(), Error> {
  for not_null in [false, true] {
    let mut plan = PlanIr::new();
    let col = expr(&mut plan, ExprNode::Column(0), SqlType::Int8)?;
    let scan = build_scan(&mut plan, 1, None)?;
    // Ascending order naturally places NULLs first; the query asks for last.
    let key = plan.push_sort_key(SortKey {
      expr: col,
      dir: SortDir::Asc,
      null_order: NullOrder::Last,
    })?;
    let sort = plan.push_node(PlanNode::Sort {
      input: scan,
      key_li: key..key.saturating_add(1),
    })?;
    let limit = expr(&mut plan, ExprNode::Int8(3), SqlType::Int8)?;
    let root = plan.push_node(PlanNode::Limit {
      input: sort,
      limit: Some(limit),
      offset: None,
      ties: None,
    })?;
    let plan = plan.with_root(root);
    let hint = if not_null {
      ColumnHint::new(SqlType::Int8).with_not_null()
    } else {
      ColumnHint::new(SqlType::Int8)
    };
    let ctx = SplitterCtx {
      col_hint_li: vec![hint],
      ..SplitterCtx::default()
    };
    let split = split_plan(&plan, ctx)?;
    let has_topn = split
      .exec_li
      .iter()
      .any(|exec| matches!(exec, TiKvExec::TopN { .. }));
    assert_eq!(has_topn, not_null);
    // A nullable key cannot ignore the requested placement, so it sorts locally.
    assert_eq!(
      split.has_local(|local| matches!(local, LocalExec::Sort)),
      !not_null
    );
  }
  Ok(())
}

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
  assert!(!split.has_exec(|exec| matches!(exec, TiKvExec::Selection { .. })));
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
  assert!(split.has_exec(|exec| matches!(exec, TiKvExec::Selection { .. })));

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
  assert!(split.has_exec(|exec| matches!(exec, TiKvExec::Selection { .. })));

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
  assert!(split.has_exec(|exec| matches!(exec, TiKvExec::Selection { .. })));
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
    !split.has_exec(|exec| matches!(exec, TiKvExec::TopN { .. })),
    "filter above projection must keep top-N local: {:?}",
    split.exec_li
  );
  assert!(split.has_local(|local| matches!(local, LocalExec::Sort)));
  assert!(split.has_local(|local| matches!(local, LocalExec::LocalFilter { .. })));

  let composite = split_plan(&projection_sort_limit_plan("composite", false)?, ctx())?;
  assert!(
    !composite.has_exec(|exec| matches!(exec, TiKvExec::TopN { .. })),
    "composite projected sort key must stay local: {:?}",
    composite.exec_li
  );

  let multi = split_plan(&projection_sort_limit_plan("plain", true)?, ctx())?;
  assert!(
    !multi.has_exec(|exec| matches!(exec, TiKvExec::TopN { .. })),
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
    !split.has_exec(|exec| matches!(exec, TiKvExec::TopN { .. })),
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
  assert!(!split.has_exec(|exec| matches!(exec, TiKvExec::TopN { .. })));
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
  assert!(!split.has_exec(|exec| matches!(exec, TiKvExec::TopN { .. })));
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
