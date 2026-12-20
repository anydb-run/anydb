//! r17p2: functional-dependency grouping key reduction for `PartialAgg` pushdown.

use anydb_base::{ColId, SqlType, TableId, TierPolicy};
use anydb_expr::{BinaryOp, ColumnHint, ExprId, ExprNode, FuncId};
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, Error, ExprTy, PlanId, PlanIr, PlanNode, ProjectItem, ScanNode,
  Slot, SubqueryKind, SubqueryRef,
  opt::{PushdownPlan, SplitterCtx, TiKvExec, TiKvPushdownSplitter},
};
use anydb_sql_dialect::PgDialect;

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
    scope_id: None,
    col_li: start..end,
    key_slot: None,
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))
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

fn push_sub_const(plan: &mut PlanIr, col_expr: ExprId, rhs: i32) -> Result<ExprId, Error> {
  let c = plan.push_expr(ExprNode::Int4(rhs), ty(SqlType::Int4))?;
  plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Sub,
      left: col_expr,
      right: c,
    },
    ty(SqlType::Int4),
  )
}

fn push_agg_root(
  plan: &mut PlanIr,
  input: PlanId,
  group_expr_li: &[ExprId],
  agg_ref_li: &[u32],
) -> Result<PlanId, Error> {
  let g_start =
    u32::try_from(plan.expr_ref_li.len()).map_err(|_| Error::InvalidPlan("overflow"))?;
  for &expr in group_expr_li {
    plan.push_expr_ref(expr)?;
  }
  let g_end =
    u32::try_from(plan.expr_ref_li.len()).map_err(|_| Error::InvalidPlan("overflow"))?;
  let a_start = agg_ref_li.first().copied().unwrap_or(0);
  let a_end = agg_ref_li.last().map_or(0, |last| last + 1);
  plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input,
    group_li: g_start..g_end,
    agg_li: a_start..a_end,
    having: None,
    grouping_set_li: Vec::new(),
  })))
}

fn split(plan: &PlanIr, col_hint_li: Vec<ColumnHint>) -> Result<PushdownPlan, Error> {
  let ctx = SplitterCtx {
    col_hint_li,
    ..SplitterCtx::default()
  };
  TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), ctx).split(plan.root)
}

type PartialAggView<'a> = (&'a [ExprId], &'a [u32], bool);

fn find_partial_agg(pushdown: &PushdownPlan) -> Option<PartialAggView<'_>> {
  pushdown.exec_li.iter().find_map(|exec| match exec {
    TiKvExec::PartialAgg {
      group_by_li,
      agg_li,
      streamed,
    } => Some((group_by_li.as_slice(), agg_li.as_slice(), *streamed)),
    _ => None,
  })
}

#[test]
fn q36_group_by_ip_and_subtractions_reduces_to_base_ip() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let scan = push_scan(&mut plan, 1)?;
  let ip = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int4))?;
  let s1 = push_sub_const(&mut plan, ip, 1)?;
  let s2 = push_sub_const(&mut plan, ip, 2)?;
  let s3 = push_sub_const(&mut plan, ip, 3)?;
  let a0 = push_agg_item(&mut plan, AggFunc::Count, None, false)?;
  let agg = push_agg_root(&mut plan, scan, &[ip, s1, s2, s3], &[a0])?;
  let plan = plan.with_root(agg);

  let pushdown = split(&plan, vec![ColumnHint::new(SqlType::Int4)])?;
  let (group_by_li, agg_li, streamed) =
    find_partial_agg(&pushdown).ok_or(Error::InvalidPlan("expected PartialAgg"))?;
  assert_eq!(group_by_li, &[ip]);
  assert_eq!(agg_li, &[a0]);
  assert!(!streamed);
  Ok(())
}

#[test]
fn reversed_order_and_duplicate_base_keys_reduce_cleanly() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let scan = push_scan(&mut plan, 1)?;
  let ip_a = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int4))?;
  let ip_b = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int4))?;
  let s1 = push_sub_const(&mut plan, ip_a, 1)?;
  let s2 = push_sub_const(&mut plan, ip_b, 2)?;
  let a0 = push_agg_item(&mut plan, AggFunc::Count, None, false)?;
  let agg = push_agg_root(&mut plan, scan, &[s1, ip_a, ip_b, s2], &[a0])?;
  let plan = plan.with_root(agg);

  let pushdown = split(&plan, vec![ColumnHint::new(SqlType::Int4)])?;
  let (group_by_li, agg_li, streamed) =
    find_partial_agg(&pushdown).ok_or(Error::InvalidPlan("expected PartialAgg"))?;
  assert_eq!(group_by_li, &[ip_a]);
  assert_eq!(agg_li, &[a0]);
  assert!(!streamed);
  Ok(())
}

#[test]
fn inlined_project_with_shifted_scan_col_and_distinct_reduces() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let scan = push_scan(&mut plan, 3)?;
  let ip_scan = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int4))?;
  let s1 = push_sub_const(&mut plan, ip_scan, 1)?;
  let s2 = push_sub_const(&mut plan, ip_scan, 2)?;
  let user_scan = plan.push_expr(ExprNode::Column(2), ty(SqlType::Int8))?;
  plan.project_item_li.push(ProjectItem {
    expr: ip_scan,
    name_id: 0,
  });
  plan.project_item_li.push(ProjectItem {
    expr: s1,
    name_id: 0,
  });
  plan.project_item_li.push(ProjectItem {
    expr: s2,
    name_id: 0,
  });
  plan.project_item_li.push(ProjectItem {
    expr: user_scan,
    name_id: 0,
  });
  let proj = plan.push_node(PlanNode::Project {
    input: scan,
    item_li: 0..4,
  })?;
  let g0 = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int4))?;
  let g1 = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int4))?;
  let g2 = plan.push_expr(ExprNode::Column(2), ty(SqlType::Int4))?;
  let user = plan.push_expr(ExprNode::Column(3), ty(SqlType::Int8))?;
  let a0 = push_agg_item(&mut plan, AggFunc::Count, None, false)?;
  let a1 = push_agg_item(&mut plan, AggFunc::Count, Some(user), true)?;
  let agg = push_agg_root(&mut plan, proj, &[g0, g1, g2], &[a0, a1])?;
  let plan = plan.with_root(agg);

  let pushdown = split(
    &plan,
    vec![
      ColumnHint::new(SqlType::Int4),
      ColumnHint::new(SqlType::Int4),
      ColumnHint::new(SqlType::Int8),
    ],
  )?;
  let (group_by_li, agg_li, streamed) =
    find_partial_agg(&pushdown).ok_or(Error::InvalidPlan("expected PartialAgg"))?;
  assert_eq!(group_by_li, &[ip_scan, user_scan]);
  assert_eq!(agg_li, &[a0]);
  assert!(!streamed);
  Ok(())
}

#[test]
fn float_cast_derived_key_and_mixed_pushable_key_reduce() -> Result<(), Error> {
  // Derived `ip::float8` is blocked by `group_key_blacklist`, while `ip` and
  // `DATE_TRUNC('minute', ts)` are both pushable.
  let mut plan = PlanIr::new();
  let scan = push_scan(&mut plan, 2)?;
  let ip = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int4))?;
  let as_float = plan.push_expr(
    ExprNode::Cast {
      arg: ip,
      to: SqlType::Float8,
      type_mod: -1,
    },
    ty(SqlType::Float8),
  )?;
  let unit = plan.push_expr(ExprNode::Text("minute"), ty(SqlType::Text))?;
  let ts = plan.push_expr(ExprNode::Column(1), ty(SqlType::Timestamp))?;
  let start = u32::try_from(plan.expr_arg_li.len()).map_err(|_| Error::InvalidPlan("overflow"))?;
  plan.expr_arg_li.push(unit);
  plan.expr_arg_li.push(ts);
  let end = u32::try_from(plan.expr_arg_li.len()).map_err(|_| Error::InvalidPlan("overflow"))?;
  let trunc = plan.push_expr(
    ExprNode::FuncCall {
      id: FuncId::DateTruncTs,
      arg_li: start..end,
    },
    ty(SqlType::Timestamp),
  )?;
  let a0 = push_agg_item(&mut plan, AggFunc::Count, None, false)?;
  let agg = push_agg_root(&mut plan, scan, &[ip, as_float, trunc], &[a0])?;
  let plan = plan.with_root(agg);

  let pushdown = split(
    &plan,
    vec![
      ColumnHint::new(SqlType::Int4),
      ColumnHint::new(SqlType::Timestamp),
    ],
  )?;
  let (group_by_li, agg_li, _) =
    find_partial_agg(&pushdown).ok_or(Error::InvalidPlan("expected PartialAgg"))?;
  assert_eq!(group_by_li, &[ip, trunc]);
  assert_eq!(agg_li, &[a0]);
  Ok(())
}

#[test]
fn uncovered_column_in_derived_key_stays_local() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let scan = push_scan(&mut plan, 2)?;
  let ip = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int4))?;
  let other = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int4))?;
  let mix = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: ip,
      right: other,
    },
    ty(SqlType::Int4),
  )?;
  let a0 = push_agg_item(&mut plan, AggFunc::Count, None, false)?;
  let agg = push_agg_root(&mut plan, scan, &[ip, mix], &[a0])?;
  let plan = plan.with_root(agg);

  let pushdown = split(
    &plan,
    vec![
      ColumnHint::new(SqlType::Int4),
      ColumnHint::new(SqlType::Int4),
    ],
  )?;
  assert!(find_partial_agg(&pushdown).is_none());
  Ok(())
}

#[test]
fn volatile_func_and_subquery_in_derived_key_stay_local() -> Result<(), Error> {
  // Volatile `random()`.
  let mut vol_plan = PlanIr::new();
  let scan = push_scan(&mut vol_plan, 1)?;
  let ip = vol_plan.push_expr(ExprNode::Column(0), ty(SqlType::Int4))?;
  let rand = vol_plan.push_expr(
    ExprNode::FuncCall {
      id: FuncId::Random,
      arg_li: 0..0,
    },
    ty(SqlType::Float8),
  )?;
  let ip_f = vol_plan.push_expr(
    ExprNode::Cast {
      arg: ip,
      to: SqlType::Float8,
      type_mod: -1,
    },
    ty(SqlType::Float8),
  )?;
  let add = vol_plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: ip_f,
      right: rand,
    },
    ty(SqlType::Float8),
  )?;
  let a0 = push_agg_item(&mut vol_plan, AggFunc::Count, None, false)?;
  let agg = push_agg_root(&mut vol_plan, scan, &[ip, add], &[a0])?;
  let vol_plan = vol_plan.with_root(agg);
  assert!(find_partial_agg(&split(&vol_plan, vec![ColumnHint::new(SqlType::Int4)])?).is_none());

  // Constant volatile `random()` with 0 column refs.
  let mut const_vol = PlanIr::new();
  let scan = push_scan(&mut const_vol, 1)?;
  let ip = const_vol.push_expr(ExprNode::Column(0), ty(SqlType::Int4))?;
  let rand = const_vol.push_expr(
    ExprNode::FuncCall {
      id: FuncId::Random,
      arg_li: 0..0,
    },
    ty(SqlType::Float8),
  )?;
  let a0 = push_agg_item(&mut const_vol, AggFunc::Count, None, false)?;
  let agg = push_agg_root(&mut const_vol, scan, &[ip, rand], &[a0])?;
  let const_vol = const_vol.with_root(agg);
  assert!(find_partial_agg(&split(&const_vol, vec![ColumnHint::new(SqlType::Int4)])?).is_none());

  // Subquery inside derived expression.
  let mut subq_plan = PlanIr::new();
  let scan = push_scan(&mut subq_plan, 1)?;
  let single = subq_plan.push_node(PlanNode::SingleRow)?;
  let slot_id = u32::try_from(subq_plan.slot_li.len()).map_err(|_| Error::InvalidPlan("overflow"))?;
  subq_plan.slot_li.push(Slot::Subquery(SubqueryRef {
    plan: single,
    kind: SubqueryKind::Scalar,
    left_li: 0..0,
    elem_ty: SqlType::Unknown,
  }));
  let ip = subq_plan.push_expr(ExprNode::Column(0), ty(SqlType::Int4))?;
  let param = subq_plan.push_expr(ExprNode::Param(slot_id), ty(SqlType::Int4))?;
  let sum = subq_plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: ip,
      right: param,
    },
    ty(SqlType::Int4),
  )?;
  let a0 = push_agg_item(&mut subq_plan, AggFunc::Count, None, false)?;
  let agg = push_agg_root(&mut subq_plan, scan, &[ip, sum], &[a0])?;
  let subq_plan = subq_plan.with_root(agg);
  assert!(find_partial_agg(&split(&subq_plan, vec![ColumnHint::new(SqlType::Int4)])?).is_none());
  Ok(())
}

#[test]
fn unrelated_float_column_prevents_reduction() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let scan = push_scan(&mut plan, 2)?;
  let ip = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int4))?;
  let s1 = push_sub_const(&mut plan, ip, 1)?;
  let flt = plan.push_expr(ExprNode::Column(1), ty(SqlType::Float8))?;
  let a0 = push_agg_item(&mut plan, AggFunc::Count, None, false)?;
  let agg = push_agg_root(&mut plan, scan, &[ip, s1, flt], &[a0])?;
  let plan = plan.with_root(agg);

  let pushdown = split(
    &plan,
    vec![
      ColumnHint::new(SqlType::Int4),
      ColumnHint::new(SqlType::Float8),
    ],
  )?;
  assert!(find_partial_agg(&pushdown).is_none());
  Ok(())
}
