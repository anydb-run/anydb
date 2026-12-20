//! Tests for `r20p4`: explicit `PhysicalProperty` propagation, mixed-direction
//! group prefix streaming, multi-column composite PK/index `Sort` elimination,
//! and order-preserving chain penetration across `Sort`/`StreamAgg`/`MergeJoin`/`IndexJoin`.

use std::error;

use anydb_base::{ColId, IndexId, SqlType, TableId, TierPolicy};
use anydb_catalog::IndexMeta;
use anydb_expr::{ColumnHint, ExprId, ExprNode};
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, ExprTy, IndexScanNode, JoinNode, PlanId, PlanIr, PlanNode,
  ProjectItem, ScanNode,
  ir::{ScanOrder, ScanOrderKey, SortKey},
  opt::{
    JoinKindPlan, LocalExec, ReorderReport, SplitterCtx, TiKvExec, TiKvPushdownSplitter,
    order::{
      PhysicalProperty, SortItem, derive_physical_property, elide_redundant_sort, input_sorted,
      order_satisfies_group, resolve_group_order_with_report, resolve_sort_with_report,
    },
  },
};
use anydb_sql_dialect::PgDialect;
use anydb_sql_ir::{JoinKind, NullOrder, SortDir};

type TestResult = Result<(), Box<dyn error::Error>>;

const fn ty(sql_type: SqlType, nullable: bool) -> ExprTy {
  ExprTy { sql_type, nullable }
}

fn key(col: u32, dir: SortDir, null_order: NullOrder, nullable: bool) -> ScanOrderKey {
  ScanOrderKey { col_id: ColId::new(col), dir, null_order, nullable }
}

fn push_scan(
  plan: &mut PlanIr,
  cols: &[u32],
  key_slot: Option<u32>,
  filter: Option<ExprId>,
  order_li: Vec<ScanOrder>,
) -> Result<PlanId, Box<dyn error::Error>> {
  let start = u32::try_from(plan.col_ref_li.len())?;
  for &c in cols {
    plan.push_col_ref(ColId::new(c))?;
  }
  let end = u32::try_from(plan.col_ref_li.len())?;
  Ok(plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(1),
    schema_sig: 0,
    scope_id: None,
    col_li: start..end,
    key_slot,
    sys_col_li: Vec::new(),
    filter,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li,
  })))?)
}

fn push_index_scan(
  plan: &mut PlanIr,
  cols: &[u32],
  index_only: bool,
  filter: Option<ExprId>,
  order_li: Vec<ScanOrder>,
) -> Result<PlanId, Box<dyn error::Error>> {
  let start = u32::try_from(plan.col_ref_li.len())?;
  for &c in cols {
    plan.push_col_ref(ColId::new(c))?;
  }
  let end = u32::try_from(plan.col_ref_li.len())?;
  Ok(plan.push_node(PlanNode::IndexScan(Box::new(IndexScanNode {
    table_id: TableId::new(1),
    index_id: IndexId::new(7),
    schema_sig: 0,
    scope_id: None,
    col_li: start..end,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    index_only,
    filter,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li,
  })))?)
}

fn push_agg(
  plan: &mut PlanIr,
  input: PlanId,
  group_expr_li: &[ExprId],
) -> Result<PlanId, Box<dyn error::Error>> {
  let g_start = u32::try_from(plan.expr_ref_li.len())?;
  for &expr in group_expr_li {
    plan.push_expr_ref(expr)?;
  }
  let g_end = u32::try_from(plan.expr_ref_li.len())?;
  let item_idx = u32::try_from(plan.agg_item_li.len())?;
  plan.agg_item_li.push(AggItem {
    func: AggFunc::Count,
    arg: None,
    delim: None,
    distinct: false,
    filter: None,
    order_li: 0..0,
    within_group_dir: None,
  });
  let a_start = u32::try_from(plan.agg_ref_li.len())?;
  plan.agg_ref_li.push(item_idx);
  let a_end = u32::try_from(plan.agg_ref_li.len())?;
  Ok(plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input,
    group_li: g_start..g_end,
    agg_li: a_start..a_end,
    having: None,
    grouping_set_li: Vec::new(),
  })))?)
}

#[test]
fn physical_property_satisfies_mixed_dir_group_and_fixed_cols() {
  let provided = PhysicalProperty {
    sort_item_li: vec![
      SortItem { col_id: ColId::new(1), dir: SortDir::Asc, null_order: NullOrder::First, nullable: false },
      SortItem { col_id: ColId::new(2), dir: SortDir::Desc, null_order: NullOrder::Last, nullable: true },
      SortItem { col_id: ColId::new(3), dir: SortDir::Asc, null_order: NullOrder::First, nullable: false },
    ],
    group_prefix_li: Vec::new(),
    fixed_li: vec![ColId::new(1)],
  };

  // Mixed-direction group prefix and permutation both satisfy.
  let req_group = PhysicalProperty::with_group_prefix(vec![ColId::new(3), ColId::new(2)], Vec::new());
  assert!(provided.satisfies(&req_group));

  // Uncovered column beyond a gap does not satisfy.
  let req_gap = PhysicalProperty::with_group_prefix(vec![ColId::new(2), ColId::new(4)], Vec::new());
  assert!(!provided.satisfies(&req_gap));

  // Equality-fixed leading column skips col 1 so sort on (col 2 DESC NULLS LAST, col 3 ASC) satisfies.
  let req_sort = PhysicalProperty {
    sort_item_li: vec![
      SortItem { col_id: ColId::new(2), dir: SortDir::Desc, null_order: NullOrder::Last, nullable: true },
      SortItem { col_id: ColId::new(3), dir: SortDir::Asc, null_order: NullOrder::First, nullable: false },
    ],
    group_prefix_li: Vec::new(),
    fixed_li: Vec::new(),
  };
  assert!(provided.satisfies(&req_sort));

  // Nullable column with mismatched null order must not satisfy.
  let req_bad_null = PhysicalProperty {
    sort_item_li: vec![SortItem {
      col_id: ColId::new(2),
      dir: SortDir::Desc,
      null_order: NullOrder::First,
      nullable: true,
    }],
    group_prefix_li: Vec::new(),
    fixed_li: Vec::new(),
  };
  assert!(!provided.satisfies(&req_bad_null));

  // Mixed-direction ScanOrder satisfies grouping.
  let mixed_order = ScanOrder {
    key_li: vec![
      key(1, SortDir::Asc, NullOrder::First, false),
      key(2, SortDir::Desc, NullOrder::Last, true),
    ],
  };
  assert!(order_satisfies_group(&mixed_order, &[ColId::new(1), ColId::new(2)], &[]));
  assert!(order_satisfies_group(&mixed_order, &[ColId::new(2), ColId::new(1)], &[]));
}

#[test]
fn order_chain_penetrates_sort_stream_agg_and_merge_or_index_join() -> TestResult {
  // Sort(outer: c0 ASC) -> Sort(inner: c0 ASC, c1 DESC) -> Scan
  let mut plan = PlanIr::new();
  let scan = push_scan(&mut plan, &[1, 2], Some(0), None, Vec::new())?;
  let c0 = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, false))?;
  let c1 = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int8, false))?;
  let s_in = plan.mark_sort_key();
  plan.push_sort_key(SortKey { expr: c0, dir: SortDir::Asc, null_order: NullOrder::First })?;
  plan.push_sort_key(SortKey { expr: c1, dir: SortDir::Desc, null_order: NullOrder::Last })?;
  let inner_keys = plan.sort_range_tail(s_in)?;
  let inner_sort = plan.push_node(PlanNode::Sort { input: scan, key_li: inner_keys })?;
  let s_out = plan.mark_sort_key();
  plan.push_sort_key(SortKey { expr: c0, dir: SortDir::Asc, null_order: NullOrder::First })?;
  let outer_keys = plan.sort_range_tail(s_out)?;
  let outer_sort = plan.push_node(PlanNode::Sort { input: inner_sort, key_li: outer_keys.clone() })?;
  plan.root = outer_sort;

  // Derived property keeps mixed directions from inner Sort.
  let prop = derive_physical_property(&plan.as_ref(), inner_sort, None, &|_| NullOrder::Last)
    .ok_or("expected derived property from Sort")?;
  assert_eq!(prop.sort_item_li.len(), 2);
  assert_eq!(prop.sort_item_li[0].dir, SortDir::Asc);
  assert_eq!(prop.sort_item_li[1].dir, SortDir::Desc);

  // Outer Sort is elided while inner Sort stays intact.
  elide_redundant_sort(&mut plan, |_| NullOrder::Last);
  assert_eq!(plan.root, inner_sort);

  // GroupOrderContract over mixed-direction Sort is guaranteed.
  let grp_contract = resolve_group_order_with_report(&plan.as_ref(), inner_sort, &[c0, c1], None)
    .ok_or("expected guaranteed GroupOrderContract")?;
  assert!(grp_contract.is_guaranteed());

  // Sort -> StreamAgg -> Scan(pk: c1, c2) penetrates Aggregate and verifies both.
  let mut plan = PlanIr::new();
  let pk_asc = ScanOrder {
    key_li: vec![
      key(1, SortDir::Asc, NullOrder::First, false),
      key(2, SortDir::Asc, NullOrder::First, false),
    ],
  };
  let scan = push_scan(&mut plan, &[1, 2], Some(0), None, vec![pk_asc.clone()])?;
  let c0 = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, false))?;
  let c1 = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int8, false))?;
  let agg = push_agg(&mut plan, scan, &[c0, c1])?;
  let sort_start = plan.mark_sort_key();
  plan.push_sort_key(SortKey { expr: c0, dir: SortDir::Asc, null_order: NullOrder::Last })?;
  let keys = plan.sort_range_tail(sort_start)?;
  let key_slice = plan.sort_key_li[keys.start as usize..keys.end as usize].to_vec();
  assert!(input_sorted(&plan.as_ref(), agg, &key_slice, &|_| NullOrder::Last));
  // Wrong leading column must not bypass Sort.
  let bad_start = plan.mark_sort_key();
  plan.push_sort_key(SortKey { expr: c1, dir: SortDir::Asc, null_order: NullOrder::Last })?;
  let bad_keys = plan.sort_range_tail(bad_start)?;
  let bad_slice = plan.sort_key_li[bad_keys.start as usize..bad_keys.end as usize].to_vec();
  assert!(!input_sorted(&plan.as_ref(), agg, &bad_slice, &|_| NullOrder::Last));

  // MergeJoin / IndexJoin in ReorderReport propagate left order; HashJoin does not.
  let mut plan = PlanIr::new();
  let left = push_scan(&mut plan, &[1, 2], Some(0), None, vec![pk_asc.clone()])?;
  let right = push_scan(&mut plan, &[10], Some(0), None, Vec::new())?;
  let join_id = plan.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Left,
    left,
    right,
    on: None,
  }))?;
  let c0 = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, false))?;
  let p0 = plan.push_project_item(ProjectItem { expr: c0, name_id: 0 })?;
  let proj = plan.push_node(PlanNode::Project { input: join_id, item_li: p0..p0 + 1 })?;
  let sort_key = SortKey { expr: c0, dir: SortDir::Asc, null_order: NullOrder::Last };

  // Without report (possible HashJoin), propagation is refused.
  assert!(resolve_sort_with_report(&plan.as_ref(), proj, &[sort_key], None, &|_| NullOrder::Last).is_none());

  let mut merge_report = ReorderReport::default();
  merge_report.join_kind_li.insert(join_id, JoinKindPlan::MergeJoin);
  let contract = resolve_sort_with_report(&plan.as_ref(), proj, &[sort_key], Some(&merge_report), &|_| NullOrder::Last)
    .ok_or("expected MergeJoin sort propagation")?;
  assert_eq!(contract.leaf(), left);
  assert!(contract.accepts(&pk_asc));

  let mut index_report = ReorderReport::default();
  index_report.index_join_li.insert(join_id);
  let contract = resolve_sort_with_report(&plan.as_ref(), proj, &[sort_key], Some(&index_report), &|_| NullOrder::Last)
    .ok_or("expected IndexJoin sort propagation")?;
  assert_eq!(contract.leaf(), left);
  assert!(contract.accepts(&pk_asc));
  Ok(())
}

#[test]
fn splitter_eliminates_sort_for_composite_pk_and_index_scans() -> TestResult {
  let hints = vec![
    ColumnHint::new(SqlType::Int8).with_not_null(),
    ColumnHint::new(SqlType::Int8).with_not_null(),
  ];

  // Composite PK DESC eliminates local Sort and sets TableScan.desc = true.
  let mut plan = PlanIr::new();
  let scan = push_scan(
    &mut plan,
    &[1, 2],
    Some(0),
    None,
    vec![
      ScanOrder { key_li: vec![key(1, SortDir::Asc, NullOrder::First, false), key(2, SortDir::Asc, NullOrder::First, false)] },
      ScanOrder { key_li: vec![key(1, SortDir::Desc, NullOrder::Last, false), key(2, SortDir::Desc, NullOrder::Last, false)] },
    ],
  )?;
  let c0 = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, false))?;
  let c1 = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int8, false))?;
  let s_start = plan.mark_sort_key();
  plan.push_sort_key(SortKey { expr: c0, dir: SortDir::Desc, null_order: NullOrder::Last })?;
  plan.push_sort_key(SortKey { expr: c1, dir: SortDir::Desc, null_order: NullOrder::Last })?;
  let keys = plan.sort_range_tail(s_start)?;
  let sort = plan.push_node(PlanNode::Sort { input: scan, key_li: keys })?;
  let plan = plan.with_root(sort);
  let ctx = SplitterCtx { col_hint_li: hints.clone(), ..SplitterCtx::default() };
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), ctx).split(plan.root)?;
  assert!(matches!(split.exec_li.first(), Some(TiKvExec::TableScan { desc: true, .. })));
  assert!(!split.local_li.iter().any(|op| matches!(op, LocalExec::Sort)));

  // Mixed-direction ORDER BY (c0 ASC, c1 DESC) keeps local Sort.
  let mut mixed_plan = PlanIr::new();
  let scan = push_scan(
    &mut mixed_plan,
    &[1, 2],
    Some(0),
    None,
    vec![
      ScanOrder { key_li: vec![key(1, SortDir::Asc, NullOrder::First, false), key(2, SortDir::Asc, NullOrder::First, false)] },
      ScanOrder { key_li: vec![key(1, SortDir::Desc, NullOrder::Last, false), key(2, SortDir::Desc, NullOrder::Last, false)] },
    ],
  )?;
  let c0 = mixed_plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, false))?;
  let c1 = mixed_plan.push_expr(ExprNode::Column(1), ty(SqlType::Int8, false))?;
  let s_start = mixed_plan.mark_sort_key();
  mixed_plan.push_sort_key(SortKey { expr: c0, dir: SortDir::Asc, null_order: NullOrder::First })?;
  mixed_plan.push_sort_key(SortKey { expr: c1, dir: SortDir::Desc, null_order: NullOrder::Last })?;
  let keys = mixed_plan.sort_range_tail(s_start)?;
  let sort = mixed_plan.push_node(PlanNode::Sort { input: scan, key_li: keys })?;
  let mixed_plan = mixed_plan.with_root(sort);
  let ctx = SplitterCtx { col_hint_li: hints.clone(), ..SplitterCtx::default() };
  let split = TiKvPushdownSplitter::<PgDialect>::new(mixed_plan.as_ref(), ctx).split(mixed_plan.root)?;
  assert!(split.local_li.iter().any(|op| matches!(op, LocalExec::Sort)));

  // Composite IndexScan (no order_li, relying on IndexMeta) eliminates Sort on DESC composite prefix.
  let mut idx_plan = PlanIr::new();
  let idx_scan = push_index_scan(&mut idx_plan, &[1, 2], true, None, Vec::new())?;
  let c0 = idx_plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, false))?;
  let c1 = idx_plan.push_expr(ExprNode::Column(1), ty(SqlType::Int8, false))?;
  let s_start = idx_plan.mark_sort_key();
  idx_plan.push_sort_key(SortKey { expr: c0, dir: SortDir::Desc, null_order: NullOrder::Last })?;
  idx_plan.push_sort_key(SortKey { expr: c1, dir: SortDir::Desc, null_order: NullOrder::Last })?;
  let keys = idx_plan.sort_range_tail(s_start)?;
  let sort = idx_plan.push_node(PlanNode::Sort { input: idx_scan, key_li: keys })?;
  let idx_plan = idx_plan.with_root(sort);
  let index_meta = IndexMeta::new(
    IndexId::new(7),
    "idx_ab",
    1,
    vec![ColId::new(1), ColId::new(2)],
  );
  let ctx = SplitterCtx {
    col_hint_li: hints,
    index_meta: Some(index_meta),
    ..SplitterCtx::default()
  };
  let split = TiKvPushdownSplitter::<PgDialect>::new(idx_plan.as_ref(), ctx).split(idx_plan.root)?;
  assert!(matches!(split.exec_li.first(), Some(TiKvExec::IndexScan { desc: true, .. })));
  assert!(!split.local_li.iter().any(|op| matches!(op, LocalExec::Sort)));
  Ok(())
}

#[test]
fn splitter_partial_agg_streamed_accepts_mixed_direction_prefix() -> TestResult {
  let mut plan = PlanIr::new();
  let scan = push_scan(
    &mut plan,
    &[1, 2],
    Some(0),
    None,
    vec![ScanOrder {
      key_li: vec![
        key(1, SortDir::Asc, NullOrder::First, false),
        key(2, SortDir::Desc, NullOrder::Last, false),
      ],
    }],
  )?;
  let c0 = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8, false))?;
  let c1 = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int8, false))?;
  let agg = push_agg(&mut plan, scan, &[c0, c1])?;
  let plan = plan.with_root(agg);
  let ctx = SplitterCtx {
    col_hint_li: vec![
      ColumnHint::new(SqlType::Int8).with_not_null(),
      ColumnHint::new(SqlType::Int8).with_not_null(),
    ],
    ..SplitterCtx::default()
  };
  let split = TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), ctx).split(plan.root)?;
  assert!(split.exec_li.iter().any(|op| matches!(op, TiKvExec::PartialAgg { streamed: true, .. })));
  Ok(())
}
