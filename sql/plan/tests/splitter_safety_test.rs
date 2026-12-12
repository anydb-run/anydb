//! Pushdown safety: fallbacks, aggregate validation, projections and top-N.

use anydb_base::{
  ColId, IndexId, ScopeId, SqlType, StorageEpoch, StorageTier, TableId, TierPolicy,
  TierWritePolicy, Tso,
};
use anydb_catalog::IndexMeta;
use anydb_expr::{BinaryOp, ColumnHint, ExprId, ExprNode, FuncId};
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, BoundValue, Error, ExprTy, IndexScanNode, JoinNode, OuterRef,
  PlanId, PlanIr, PlanNode, ProjectItem, ScanNode, ScanRoute, Slot, SortKey, SubqueryKind,
  SubqueryRef, WindowFunc, WindowItem, WindowNode,
  opt::{
    LocalExec, PartialAggKind, PushdownPlan, SplitterCtx, TiKvExec, TiKvPushdownSplitter,
    analyze_aggregate, detect_vector_top_n, scope_range,
  },
};
use anydb_sql_dialect::PgDialect;
use anydb_sql_ir::{JoinKind, NullOrder, SortDir};

const HOT: TierPolicy = TierPolicy::HOT_ONLY;
const HYBRID: TierPolicy = TierPolicy {
  tier: StorageTier::Hybrid,
  write_policy: TierWritePolicy::ReadWrite,
  cold_after_sec: 60,
  cold_watermark_ts: Tso::new(77),
  cold_epoch: StorageEpoch::new(2),
};

fn expr(plan: &mut PlanIr, node: ExprNode, sql_type: SqlType) -> Result<ExprId, Error> {
  plan.push_expr(
    node,
    ExprTy {
      sql_type,
      nullable: true,
    },
  )
}

fn build_scan(plan: &mut PlanIr, col_cnt: u32, filter: Option<ExprId>) -> Result<PlanId, Error> {
  plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(1),
    schema_sig: 1,
    scope_id: None,
    col_li: 0..col_cnt,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter,
    tier_policy: HOT,
  })))
}

fn split_plan(plan: &PlanIr, ctx: SplitterCtx) -> Result<PushdownPlan, Error> {
  TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), ctx).split(plan.root())
}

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
  })))?;
  let agg = plan.push_node(PlanNode::Aggregate(AggregateNode {
    input: index,
    group_li: 0..0,
    agg_li: 0..0,
    having: None,
    grouping_set_li: Vec::new(),
  }))?;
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

fn count_sum_plan() -> Result<PlanIr, Error> {
  let mut plan = PlanIr::new();
  let col = expr(&mut plan, ExprNode::Column(0), SqlType::Int8)?;
  let scan = build_scan(&mut plan, 1, None)?;
  let count = plan.push_agg_item(AggItem {
    func: AggFunc::Count,
    arg: None,
    delim: None,
    distinct: false,
    filter: None,
    order_li: 0..0,
    within_group_dir: None,
  })?;
  let sum = plan.push_agg_item(AggItem {
    func: AggFunc::Sum,
    arg: Some(col),
    delim: None,
    distinct: false,
    filter: None,
    order_li: 0..0,
    within_group_dir: None,
  })?;
  let count_ref = plan.push_agg_ref(count)?;
  let sum_ref = plan.push_agg_ref(sum)?;
  let agg = plan.push_node(PlanNode::Aggregate(AggregateNode {
    input: scan,
    group_li: 0..0,
    agg_li: count_ref..sum_ref.saturating_add(1),
    having: None,
    grouping_set_li: Vec::new(),
  }))?;
  Ok(plan.with_root(agg))
}

#[test]
fn several_plain_aggregates_share_one_partial_pass() -> Result<(), Error> {
  let plan = count_sum_plan()?;
  let agg = plan
    .node_li
    .iter()
    .find_map(|node| match node {
      PlanNode::Aggregate(agg) => Some(agg),
      _ => None,
    })
    .ok_or(Error::InvalidPlan("missing aggregate"))?;
  let analysis = analyze_aggregate(&plan.as_ref(), agg, &[]);
  assert!(analysis.pushable);
  assert_eq!(analysis.partial, Some(PartialAggKind::PlainList));
  let ctx = SplitterCtx {
    col_hint_li: vec![ColumnHint::new(SqlType::Int8)],
    ..SplitterCtx::default()
  };
  let split = split_plan(&plan, ctx)?;
  assert!(split.has_exec(|exec| matches!(
    exec,
    TiKvExec::PartialAgg { agg_li, .. } if agg_li.len() == 2
  )));
  assert!(split.has_local(|local| matches!(local, LocalExec::FinalAgg)));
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

/// `SUM(arg)` over a scan, with `arg` built on the same plan.
fn decimal_sum_plan(
  col_cnt: u32,
  build: impl FnOnce(&mut PlanIr) -> Result<ExprId, Error>,
) -> Result<PlanIr, Error> {
  let mut plan = PlanIr::new();
  let arg = build(&mut plan)?;
  let scan = build_scan(&mut plan, col_cnt, None)?;
  let item = plan.push_agg_item(AggItem {
    func: AggFunc::Sum,
    arg: Some(arg),
    delim: None,
    distinct: false,
    filter: None,
    order_li: 0..0,
    within_group_dir: None,
  })?;
  let agg_ref = plan.push_agg_ref(item)?;
  let agg = plan.push_node(PlanNode::Aggregate(AggregateNode {
    input: scan,
    group_li: 0..0,
    agg_li: agg_ref..agg_ref.saturating_add(1),
    having: None,
    grouping_set_li: Vec::new(),
  }))?;
  Ok(plan.with_root(agg))
}

/// `SUM(price * qty)` over two decimal columns.
fn decimal_product_sum_plan() -> Result<PlanIr, Error> {
  decimal_sum_plan(2, |plan| {
    let price = expr(plan, ExprNode::Column(0), SqlType::Numeric)?;
    let qty = expr(plan, ExprNode::Column(1), SqlType::Numeric)?;
    expr(
      plan,
      ExprNode::Binary {
        op: BinaryOp::Mul,
        left: price,
        right: qty,
      },
      SqlType::Numeric,
    )
  })
}

/// `SUM(col + $1)` with one bound decimal literal.
fn decimal_literal_sum_plan(text: &str) -> Result<PlanIr, Error> {
  let owned = text.to_owned();
  decimal_sum_plan(1, move |plan| {
    let col = expr(plan, ExprNode::Column(0), SqlType::Numeric)?;
    let slot = plan.push_slot(Slot::Literal(BoundValue::Numeric(owned)))?;
    let literal = expr(plan, ExprNode::Param(slot), SqlType::Numeric)?;
    expr(
      plan,
      ExprNode::Binary {
        op: BinaryOp::Add,
        left: col,
        right: literal,
      },
      SqlType::Numeric,
    )
  })
}

fn has_partial_agg(split: &PushdownPlan) -> bool {
  split.has_exec(|exec| matches!(exec, TiKvExec::PartialAgg { .. }))
}

#[test]
fn bounded_decimal_arithmetic_pushes_and_unbounded_stays_local() -> Result<(), Error> {
  let plan = decimal_product_sum_plan()?;
  // Both operands stay inside the 38-digit precision and 30-digit scale, so
  // the product keeps its exact `MyDecimal` semantics inside TiKV.
  let bounded = SplitterCtx {
    col_hint_li: vec![ColumnHint::numeric(20, 10), ColumnHint::numeric(20, 5)],
    ..SplitterCtx::default()
  };
  let split = split_plan(&plan, bounded)?;
  assert!(has_partial_agg(&split), "{:?}", split.exec_li);

  // A product scale of 40 exceeds the TiKV `MyDecimal` scale limit.
  let wide_scale = SplitterCtx {
    col_hint_li: vec![ColumnHint::numeric(20, 20), ColumnHint::numeric(20, 20)],
    ..SplitterCtx::default()
  };
  let split = split_plan(&plan, wide_scale)?;
  assert!(!has_partial_agg(&split), "{:?}", split.exec_li);

  // An unbounded decimal column cannot be proven inside `MyDecimal`.
  let unbounded = SplitterCtx {
    col_hint_li: vec![
      ColumnHint::new(SqlType::Numeric),
      ColumnHint::new(SqlType::Numeric),
    ],
    ..SplitterCtx::default()
  };
  let split = split_plan(&plan, unbounded)?;
  assert!(!has_partial_agg(&split), "{:?}", split.exec_li);
  Ok(())
}

#[test]
fn decimal_literal_boundary_decides_the_arithmetic_guard() -> Result<(), Error> {
  // 8 integer digits + 30 fractional digits sit exactly on the MyDecimal
  // precision and scale boundary.
  let at_bound = format!("12345678.{}", "1".repeat(30));
  let ctx = SplitterCtx {
    col_hint_li: vec![ColumnHint::numeric(10, 0)],
    ..SplitterCtx::default()
  };
  let split = split_plan(&decimal_literal_sum_plan(&at_bound)?, ctx)?;
  assert!(has_partial_agg(&split), "{:?}", split.exec_li);

  // One extra integer digit pushes the literal precision to 39.
  let over_bound = format!("123456789.{}", "1".repeat(30));
  let ctx = SplitterCtx {
    col_hint_li: vec![ColumnHint::numeric(10, 0)],
    ..SplitterCtx::default()
  };
  let split = split_plan(&decimal_literal_sum_plan(&over_bound)?, ctx)?;
  assert!(!has_partial_agg(&split), "{:?}", split.exec_li);
  Ok(())
}
