//! r22p6: recursive `Project` arithmetic expression inlining and unified
//! mixed `AVG`/`SUM`/`COUNT`/`MIN`/`MAX` `PartialAgg` pushdown.

use anydb_base::{ColId, SqlType, TableId, TierPolicy};
use anydb_expr::{BinaryOp, ColumnHint, ExprId, ExprNode, FuncId};
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, BoundValue, Error, ExprTy, ParamInfo, PlanId, PlanIr, PlanNode,
  ProjectItem, ScanNode, Slot, SortKey,
  opt::{
    LocalExec, PartialAggKind, PushdownPlan, PushdownSplitter, ScanPushdown, SplitterCtx,
    analyze_aggregate,
  },
};
use anydb_sql_dialect::PgDialect;
use anydb_sql_ir::{NullOrder, SortDir};

fn ty(sql_type: SqlType) -> ExprTy {
  ExprTy {
    sql_type,
    nullable: true,
  }
}

fn push_scan(plan: &mut PlanIr, col_cnt: u32) -> Result<PlanId, Error> {
  let start = u32::try_from(plan.col_ref_li.len()).map_err(|_| Error::InvalidPlan("overflow"))?;
  for id in 1..=col_cnt {
    plan.col_ref_li.push(ColId::new(id));
  }
  let end = u32::try_from(plan.col_ref_li.len()).map_err(|_| Error::InvalidPlan("overflow"))?;
  plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(1),
    schema_sig: 0,
    col_li: start..end,
    key_slot: None,
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))
}

fn push_project(plan: &mut PlanIr, input: PlanId, expr_li: &[ExprId]) -> Result<PlanId, Error> {
  let start =
    u32::try_from(plan.project_item_li.len()).map_err(|_| Error::InvalidPlan("overflow"))?;
  for &expr in expr_li {
    plan.project_item_li.push(ProjectItem { expr, name_id: 0 });
  }
  let end =
    u32::try_from(plan.project_item_li.len()).map_err(|_| Error::InvalidPlan("overflow"))?;
  plan.push_node(PlanNode::Project {
    input,
    item_li: start..end,
  })
}

fn push_agg_item(
  plan: &mut PlanIr,
  func: AggFunc,
  arg: Option<ExprId>,
  distinct: bool,
) -> Result<u32, Error> {
  let item = plan.push_agg_item(AggItem {
    func,
    arg,
    delim: None,
    distinct,
    filter: None,
    order_li: 0..0,
    within_group_dir: None,
  })?;
  plan.push_agg_ref(item)
}

fn push_bin(
  plan: &mut PlanIr,
  op: BinaryOp,
  left: ExprId,
  right: ExprId,
  sql_type: SqlType,
) -> Result<ExprId, Error> {
  plan.push_expr(ExprNode::Binary { op, left, right }, ty(sql_type))
}

fn split(plan: &PlanIr, col_hint_li: Vec<ColumnHint>) -> Result<PushdownPlan, Error> {
  let ctx = SplitterCtx {
    col_hint_li,
    ..SplitterCtx::default()
  };
  PushdownSplitter::<PgDialect>::new(plan.as_ref(), ctx).split(plan.root)
}

fn has_partial_agg(split: &PushdownPlan) -> bool {
  split.has_exec(|exec| matches!(exec, ScanPushdown::PartialAgg { .. }))
}

fn q1_scan_hints() -> Vec<ColumnHint> {
  // [shipdate, returnflag, linestatus, qty, extprice, discount, tax]
  vec![
    ColumnHint::new(SqlType::Date),
    ColumnHint::new(SqlType::Text),
    ColumnHint::new(SqlType::Text),
    ColumnHint::numeric(15, 2),
    ColumnHint::numeric(15, 2),
    ColumnHint::numeric(15, 2),
    ColumnHint::numeric(15, 2),
  ]
}

#[test]
fn q1_shape_over_remapped_project_pushes_partial_agg() -> Result<(), Error> {
  // Scan exposes [shipdate(0), flag(1), status(2), qty(3), price(4), disc(5), tax(6)].
  // Project drops shipdate so every slot shifts by 1.
  let mut plan = PlanIr::new();
  let scan = push_scan(&mut plan, 7)?;
  let shipdate = plan.push_expr(ExprNode::Column(0), ty(SqlType::Date))?;
  let cutoff_slot = plan.push_slot(Slot::Literal(BoundValue::Date(10_471)))?;
  let cutoff = plan.push_expr(ExprNode::Param(cutoff_slot), ty(SqlType::Date))?;
  let pred = push_bin(&mut plan, BinaryOp::Le, shipdate, cutoff, SqlType::Bool)?;
  let filter = plan.push_node(PlanNode::Filter { input: scan, pred })?;

  let s_flag = plan.push_expr(ExprNode::Column(1), ty(SqlType::Text))?;
  let s_status = plan.push_expr(ExprNode::Column(2), ty(SqlType::Text))?;
  let s_qty = plan.push_expr(ExprNode::Column(3), ty(SqlType::Numeric))?;
  let s_price = plan.push_expr(ExprNode::Column(4), ty(SqlType::Numeric))?;
  let s_disc = plan.push_expr(ExprNode::Column(5), ty(SqlType::Numeric))?;
  let s_tax = plan.push_expr(ExprNode::Column(6), ty(SqlType::Numeric))?;
  let proj = push_project(
    &mut plan,
    filter,
    &[s_flag, s_status, s_qty, s_price, s_disc, s_tax],
  )?;

  let p_flag = plan.push_expr(ExprNode::Column(0), ty(SqlType::Text))?;
  let p_status = plan.push_expr(ExprNode::Column(1), ty(SqlType::Text))?;
  let p_qty = plan.push_expr(ExprNode::Column(2), ty(SqlType::Numeric))?;
  let p_price = plan.push_expr(ExprNode::Column(3), ty(SqlType::Numeric))?;
  let p_disc = plan.push_expr(ExprNode::Column(4), ty(SqlType::Numeric))?;
  let p_tax = plan.push_expr(ExprNode::Column(5), ty(SqlType::Numeric))?;
  let one = plan.push_expr(ExprNode::Int4(1), ty(SqlType::Int4))?;
  let one_minus_disc = push_bin(&mut plan, BinaryOp::Sub, one, p_disc, SqlType::Numeric)?;
  let disc_price = push_bin(
    &mut plan,
    BinaryOp::Mul,
    p_price,
    one_minus_disc,
    SqlType::Numeric,
  )?;
  let one_plus_tax = push_bin(&mut plan, BinaryOp::Add, one, p_tax, SqlType::Numeric)?;
  let charge = push_bin(
    &mut plan,
    BinaryOp::Mul,
    disc_price,
    one_plus_tax,
    SqlType::Numeric,
  )?;

  let g0 = plan.push_expr_ref(p_flag)?;
  let g1 = plan.push_expr_ref(p_status)?;
  let a0 = push_agg_item(&mut plan, AggFunc::Sum, Some(p_qty), false)?;
  let _a1 = push_agg_item(&mut plan, AggFunc::Sum, Some(p_price), false)?;
  let _a2 = push_agg_item(&mut plan, AggFunc::Sum, Some(disc_price), false)?;
  let _a3 = push_agg_item(&mut plan, AggFunc::Sum, Some(charge), false)?;
  let _a4 = push_agg_item(&mut plan, AggFunc::Avg, Some(p_qty), false)?;
  let _a5 = push_agg_item(&mut plan, AggFunc::Avg, Some(p_price), false)?;
  let _a6 = push_agg_item(&mut plan, AggFunc::Avg, Some(p_disc), false)?;
  let a7 = push_agg_item(&mut plan, AggFunc::Count, None, false)?;
  let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: proj,
    group_li: g0..g1 + 1,
    agg_li: a0..a7 + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let k0 = plan.push_sort_key(SortKey {
    expr: p_flag,
    dir: SortDir::Asc,
    null_order: NullOrder::Default,
  })?;
  let k1 = plan.push_sort_key(SortKey {
    expr: p_status,
    dir: SortDir::Asc,
    null_order: NullOrder::Default,
  })?;
  let sort = plan.push_node(PlanNode::Sort {
    input: agg,
    key_li: k0..k1 + 1,
  })?;
  let plan = plan.with_root(sort);

  let split = split(&plan, q1_scan_hints())?;
  let partial = split
    .exec_li
    .iter()
    .find_map(|exec| match exec {
      ScanPushdown::PartialAgg {
        group_by_li,
        agg_li,
        streamed,
      } => Some((group_by_li, agg_li, *streamed)),
      _ => None,
    })
    .ok_or(Error::InvalidPlan("expected PartialAgg for Q1 shape"))?;
  assert_eq!(partial.0.as_slice(), &[s_flag, s_status]);
  assert_eq!(partial.1.len(), 8);
  assert!(!partial.2);
  assert!(split.has_exec(|exec| matches!(exec, ScanPushdown::Selection { .. })));
  assert!(split.has_local(|local| matches!(local, LocalExec::FinalAgg)));
  assert!(split.has_local(|local| matches!(local, LocalExec::Sort)));
  Ok(())
}

#[test]
fn q1_shape_with_computed_project_items_pushes_partial_agg() -> Result<(), Error> {
  // Project computes `price * (1 - disc)` and `price * (1 - disc) * (1 + tax)` directly.
  let mut plan = PlanIr::new();
  let scan = push_scan(&mut plan, 7)?;
  let s_flag = plan.push_expr(ExprNode::Column(1), ty(SqlType::Text))?;
  let s_status = plan.push_expr(ExprNode::Column(2), ty(SqlType::Text))?;
  let s_qty = plan.push_expr(ExprNode::Column(3), ty(SqlType::Numeric))?;
  let s_price = plan.push_expr(ExprNode::Column(4), ty(SqlType::Numeric))?;
  let s_disc = plan.push_expr(ExprNode::Column(5), ty(SqlType::Numeric))?;
  let s_tax = plan.push_expr(ExprNode::Column(6), ty(SqlType::Numeric))?;
  let one = plan.push_expr(ExprNode::Int4(1), ty(SqlType::Int4))?;
  let one_minus_disc = push_bin(&mut plan, BinaryOp::Sub, one, s_disc, SqlType::Numeric)?;
  let disc_price = push_bin(
    &mut plan,
    BinaryOp::Mul,
    s_price,
    one_minus_disc,
    SqlType::Numeric,
  )?;
  let one_plus_tax = push_bin(&mut plan, BinaryOp::Add, one, s_tax, SqlType::Numeric)?;
  let charge = push_bin(
    &mut plan,
    BinaryOp::Mul,
    disc_price,
    one_plus_tax,
    SqlType::Numeric,
  )?;
  let proj = push_project(
    &mut plan,
    scan,
    &[s_flag, s_status, s_qty, disc_price, charge],
  )?;

  let p_flag = plan.push_expr(ExprNode::Column(0), ty(SqlType::Text))?;
  let p_status = plan.push_expr(ExprNode::Column(1), ty(SqlType::Text))?;
  let p_qty = plan.push_expr(ExprNode::Column(2), ty(SqlType::Numeric))?;
  let p_disc_price = plan.push_expr(ExprNode::Column(3), ty(SqlType::Numeric))?;
  let p_charge = plan.push_expr(ExprNode::Column(4), ty(SqlType::Numeric))?;
  let g0 = plan.push_expr_ref(p_flag)?;
  let g1 = plan.push_expr_ref(p_status)?;
  let a0 = push_agg_item(&mut plan, AggFunc::Sum, Some(p_disc_price), false)?;
  let _a1 = push_agg_item(&mut plan, AggFunc::Sum, Some(p_charge), false)?;
  let _a2 = push_agg_item(&mut plan, AggFunc::Avg, Some(p_qty), false)?;
  let _a3 = push_agg_item(&mut plan, AggFunc::Min, Some(p_qty), false)?;
  let _a4 = push_agg_item(&mut plan, AggFunc::Max, Some(p_qty), false)?;
  let a5 = push_agg_item(&mut plan, AggFunc::Count, None, false)?;
  let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: proj,
    group_li: g0..g1 + 1,
    agg_li: a0..a5 + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let plan = plan.with_root(agg);

  let split = split(&plan, q1_scan_hints())?;
  assert!(split.has_exec(|exec| matches!(
    exec,
    ScanPushdown::PartialAgg { group_by_li, agg_li, streamed: false }
      if group_by_li.as_slice() == [s_flag, s_status] && agg_li.len() == 6
  )));
  Ok(())
}

#[test]
fn mixed_avg_sum_count_min_max_unifies_partial_kind_in_any_order() -> Result<(), Error> {
  type Combo = (&'static [AggFunc], PartialAggKind, bool);
  let combos: &[Combo] = &[
    (&[AggFunc::Avg], PartialAggKind::Avg, true),
    (&[AggFunc::Avg, AggFunc::Avg], PartialAggKind::Avg, true),
    (
      &[AggFunc::Avg, AggFunc::Sum],
      PartialAggKind::PlainList,
      true,
    ),
    (
      &[AggFunc::Sum, AggFunc::Avg],
      PartialAggKind::PlainList,
      true,
    ),
    (
      &[
        AggFunc::Avg,
        AggFunc::Sum,
        AggFunc::Count,
        AggFunc::Min,
        AggFunc::Max,
      ],
      PartialAggKind::PlainList,
      true,
    ),
    (
      &[AggFunc::Sum, AggFunc::Count, AggFunc::Min, AggFunc::Max],
      PartialAggKind::PlainList,
      false,
    ),
  ];
  let hints = [ColumnHint::numeric(15, 2)];
  for (funcs, expected_partial, expected_two_stage) in combos {
    let mut plan = PlanIr::new();
    let scan = push_scan(&mut plan, 1)?;
    let col = plan.push_expr(ExprNode::Column(0), ty(SqlType::Numeric))?;
    let start = u32::try_from(plan.agg_ref_li.len()).map_err(|_| Error::InvalidPlan("overflow"))?;
    for &func in *funcs {
      let arg = (func != AggFunc::Count).then_some(col);
      push_agg_item(&mut plan, func, arg, false)?;
    }
    let end = u32::try_from(plan.agg_ref_li.len()).map_err(|_| Error::InvalidPlan("overflow"))?;
    let agg_node = AggregateNode {
      input: scan,
      group_li: 0..0,
      agg_li: start..end,
      having: None,
      grouping_set_li: Vec::new(),
    };
    let analysis = analyze_aggregate(&plan.as_ref(), &agg_node, &hints);
    assert!(analysis.pushable, "{funcs:?}");
    assert_eq!(analysis.partial, Some(*expected_partial), "{funcs:?}");
    assert_eq!(analysis.two_stage, *expected_two_stage, "{funcs:?}");
  }
  Ok(())
}

#[test]
fn inlined_project_declines_unsafe_numeric_float_volatile_and_div() -> Result<(), Error> {
  // Helper: scan(2) -> Project([col1, col0]) -> SUM(p0 * (1 - p1)).
  let build_mul_sub = |plan: &mut PlanIr, sql_type: SqlType| -> Result<PlanId, Error> {
    let scan = push_scan(plan, 2)?;
    let s0 = plan.push_expr(ExprNode::Column(0), ty(sql_type))?;
    let s1 = plan.push_expr(ExprNode::Column(1), ty(sql_type))?;
    let proj = push_project(plan, scan, &[s1, s0])?;
    let p0 = plan.push_expr(ExprNode::Column(0), ty(sql_type))?;
    let p1 = plan.push_expr(ExprNode::Column(1), ty(sql_type))?;
    let one = plan.push_expr(ExprNode::Int4(1), ty(SqlType::Int4))?;
    let sub = push_bin(plan, BinaryOp::Sub, one, p1, sql_type)?;
    let mul = push_bin(plan, BinaryOp::Mul, p0, sub, sql_type)?;
    let a0 = push_agg_item(plan, AggFunc::Sum, Some(mul), false)?;
    plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
      input: proj,
      group_li: 0..0,
      agg_li: a0..a0 + 1,
      having: None,
      grouping_set_li: Vec::new(),
    })))
  };

  // Unbounded numeric.
  let mut p = PlanIr::new();
  let root = build_mul_sub(&mut p, SqlType::Numeric)?;
  let p = p.with_root(root);
  assert!(!has_partial_agg(&split(
    &p,
    vec![ColumnHint::new(SqlType::Numeric); 2]
  )?));

  // Non-finite numeric.
  assert!(!has_partial_agg(&split(
    &p,
    vec![ColumnHint::numeric(15, 2).with_non_finite_numeric(); 2]
  )?));

  // Product scale exceeds MyDecimal limit (20 + 20 = 40 > 30).
  assert!(!has_partial_agg(&split(
    &p,
    vec![ColumnHint::numeric(20, 20); 2]
  )?));

  // Float column inside remapped Project.
  let mut pf = PlanIr::new();
  let root = build_mul_sub(&mut pf, SqlType::Float8)?;
  let pf = pf.with_root(root);
  assert!(!has_partial_agg(&split(
    &pf,
    vec![ColumnHint::new(SqlType::Float8); 2]
  )?));

  // Volatile function inside Project-backed aggregate expression.
  let mut pv = PlanIr::new();
  let scan = push_scan(&mut pv, 2)?;
  let s1 = pv.push_expr(ExprNode::Column(1), ty(SqlType::Numeric))?;
  let proj = push_project(&mut pv, scan, &[s1])?;
  let p0 = pv.push_expr(ExprNode::Column(0), ty(SqlType::Numeric))?;
  let rand = pv.push_expr(
    ExprNode::FuncCall {
      id: FuncId::Random,
      arg_li: 0..0,
    },
    ty(SqlType::Float8),
  )?;
  let expr = push_bin(&mut pv, BinaryOp::Mul, p0, rand, SqlType::Float8)?;
  let a0 = push_agg_item(&mut pv, AggFunc::Sum, Some(expr), false)?;
  let root = pv.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: proj,
    group_li: 0..0,
    agg_li: a0..a0 + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let pv = pv.with_root(root);
  assert!(!has_partial_agg(&split(
    &pv,
    vec![ColumnHint::numeric(15, 2); 2]
  )?));

  // Unbound runtime parameter inside remapped expression.
  let mut pp = PlanIr::new();
  let scan = push_scan(&mut pp, 2)?;
  let s1 = pp.push_expr(ExprNode::Column(1), ty(SqlType::Numeric))?;
  let proj = push_project(&mut pp, scan, &[s1])?;
  let p0 = pp.push_expr(ExprNode::Column(0), ty(SqlType::Numeric))?;
  let slot = u32::try_from(pp.slot_li.len()).map_err(|_| Error::InvalidPlan("overflow"))?;
  pp.slot_li.push(Slot::Param(0));
  pp.param_li.push(ParamInfo {
    id: 0,
    name_id: None,
    sql_type: SqlType::Numeric,
    nullable: true,
  });
  let param = pp.push_expr(ExprNode::Param(slot), ty(SqlType::Numeric))?;
  let expr = push_bin(&mut pp, BinaryOp::Mul, p0, param, SqlType::Numeric)?;
  let a0 = push_agg_item(&mut pp, AggFunc::Sum, Some(expr), false)?;
  let root = pp.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: proj,
    group_li: 0..0,
    agg_li: a0..a0 + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let pp = pp.with_root(root);
  assert!(!has_partial_agg(&split(
    &pp,
    vec![ColumnHint::numeric(15, 2); 2]
  )?));

  // Division under PgDialect stays local.
  let mut pd = PlanIr::new();
  let scan = push_scan(&mut pd, 2)?;
  let s0 = pd.push_expr(ExprNode::Column(0), ty(SqlType::Numeric))?;
  let s1 = pd.push_expr(ExprNode::Column(1), ty(SqlType::Numeric))?;
  let proj = push_project(&mut pd, scan, &[s1, s0])?;
  let p0 = pd.push_expr(ExprNode::Column(0), ty(SqlType::Numeric))?;
  let p1 = pd.push_expr(ExprNode::Column(1), ty(SqlType::Numeric))?;
  let div = push_bin(&mut pd, BinaryOp::Div, p0, p1, SqlType::Numeric)?;
  let a0 = push_agg_item(&mut pd, AggFunc::Sum, Some(div), false)?;
  let root = pd.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: proj,
    group_li: 0..0,
    agg_li: a0..a0 + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let pd = pd.with_root(root);
  assert!(!has_partial_agg(&split(
    &pd,
    vec![ColumnHint::numeric(15, 2); 2]
  )?));
  Ok(())
}

#[test]
fn inlined_project_declines_excessive_depth_and_diamond_dag_blowup() -> Result<(), Error> {
  // Depth > MAX_AGG_INLINE_DEPTH (16).
  let mut deep = PlanIr::new();
  let scan = push_scan(&mut deep, 2)?;
  let s1 = deep.push_expr(ExprNode::Column(1), ty(SqlType::Int2))?;
  let proj = push_project(&mut deep, scan, &[s1])?;
  let mut cur = deep.push_expr(ExprNode::Column(0), ty(SqlType::Int2))?;
  let zero = deep.push_expr(ExprNode::Int2(0), ty(SqlType::Int2))?;
  for _ in 0..18 {
    cur = push_bin(&mut deep, BinaryOp::Add, cur, zero, SqlType::Int2)?;
  }
  let a0 = push_agg_item(&mut deep, AggFunc::Sum, Some(cur), false)?;
  let root = deep.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: proj,
    group_li: 0..0,
    agg_li: a0..a0 + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let deep = deep.with_root(root);
  assert!(!has_partial_agg(&split(
    &deep,
    vec![ColumnHint::new(SqlType::Int2); 2]
  )?));

  // Diamond DAG: depth is only 7, but expanded tree size is 2^8 - 1 = 255 > 128.
  let mut dag = PlanIr::new();
  let scan = push_scan(&mut dag, 2)?;
  let s1 = dag.push_expr(ExprNode::Column(1), ty(SqlType::Int2))?;
  let proj = push_project(&mut dag, scan, &[s1])?;
  let mut cur = dag.push_expr(ExprNode::Column(0), ty(SqlType::Int2))?;
  for _ in 0..7 {
    cur = push_bin(&mut dag, BinaryOp::Add, cur, cur, SqlType::Int2)?;
  }
  let a0 = push_agg_item(&mut dag, AggFunc::Sum, Some(cur), false)?;
  let root = dag.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: proj,
    group_li: 0..0,
    agg_li: a0..a0 + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let dag = dag.with_root(root);
  assert!(!has_partial_agg(&split(
    &dag,
    vec![ColumnHint::new(SqlType::Int2); 2]
  )?));
  Ok(())
}
