//! r16p4: `Aggregate -> Project -> Filter -> Scan` expression inlining,
//! `DATE_TRUNC`/`EXTRACT` grouping pushdown, and two-stage `COUNT(DISTINCT)`.

use anydb_base::{ColId, SqlType, TableId, TierPolicy};
use anydb_expr::{BinaryOp, ColumnHint, ExprId, ExprNode, FuncId};
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, Error, ExprTy, PlanId, PlanIr, PlanNode, ProjectItem, ScanNode,
  opt::{LocalExec, PushdownPlan, PushdownSplitter, ScanPushdown, SplitterCtx},
};
use anydb_sql_dialect::PgDialect;

fn ty(sql_type: SqlType) -> ExprTy {
  ExprTy {
    sql_type,
    nullable: true,
  }
}

fn push_scan(plan: &mut PlanIr, col_cnt: u32, filter: Option<ExprId>) -> Result<PlanId, Error> {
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
    filter,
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

fn push_func_ts(
  plan: &mut PlanIr,
  func: FuncId,
  unit: &'static str,
  col_slot: u32,
) -> Result<ExprId, Error> {
  let u = plan.push_expr(ExprNode::Text(unit), ty(SqlType::Text))?;
  let c = plan.push_expr(ExprNode::Column(col_slot), ty(SqlType::Timestamp))?;
  let start = u32::try_from(plan.expr_arg_li.len()).map_err(|_| Error::InvalidPlan("overflow"))?;
  plan.expr_arg_li.push(u);
  plan.expr_arg_li.push(c);
  let end = u32::try_from(plan.expr_arg_li.len()).map_err(|_| Error::InvalidPlan("overflow"))?;
  let ret_ty = match func {
    FuncId::ExtractTs => SqlType::Numeric,
    _ => SqlType::Timestamp,
  };
  plan.push_expr(
    ExprNode::FuncCall {
      id: func,
      arg_li: start..end,
    },
    ty(ret_ty),
  )
}

fn split(plan: &PlanIr, col_hint_li: Vec<ColumnHint>) -> Result<PushdownPlan, Error> {
  let ctx = SplitterCtx {
    col_hint_li,
    ..SplitterCtx::default()
  };
  PushdownSplitter::<PgDialect>::new(plan.as_ref(), ctx).split(plan.root)
}

#[test]
fn agg_over_project_filter_scan_inlines_date_trunc_even_with_outer_project() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let scan = push_scan(&mut plan, 2, None)?;
  let cid = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int4))?;
  let c62 = plan.push_expr(ExprNode::Int4(62), ty(SqlType::Int4))?;
  let pred = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: cid,
      right: c62,
    },
    ty(SqlType::Bool),
  )?;
  let filter = plan.push_node(PlanNode::Filter { input: scan, pred })?;

  let trunc = push_func_ts(&mut plan, FuncId::DateTruncTs, "minute", 1)?;
  let p_start =
    u32::try_from(plan.project_item_li.len()).map_err(|_| Error::InvalidPlan("overflow"))?;
  plan.project_item_li.push(ProjectItem {
    expr: trunc,
    name_id: 0,
  });
  let p_end =
    u32::try_from(plan.project_item_li.len()).map_err(|_| Error::InvalidPlan("overflow"))?;
  let inner_proj = plan.push_node(PlanNode::Project {
    input: filter,
    item_li: p_start..p_end,
  })?;

  let grp = plan.push_expr(ExprNode::Column(0), ty(SqlType::Timestamp))?;
  let g_ref = plan.push_expr_ref(grp)?;
  let a_ref = push_agg_item(&mut plan, AggFunc::Count, None, false)?;
  let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: inner_proj,
    group_li: g_ref..g_ref + 1,
    agg_li: a_ref..a_ref + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;

  // Outer Project must not overwrite the inner Project snapshot.
  let out0 = plan.push_expr(ExprNode::Column(0), ty(SqlType::Timestamp))?;
  let out1 = plan.push_expr(ExprNode::Column(1), ty(SqlType::Uint8))?;
  let op_start =
    u32::try_from(plan.project_item_li.len()).map_err(|_| Error::InvalidPlan("overflow"))?;
  plan.project_item_li.push(ProjectItem {
    expr: out0,
    name_id: 0,
  });
  plan.project_item_li.push(ProjectItem {
    expr: out1,
    name_id: 0,
  });
  let op_end =
    u32::try_from(plan.project_item_li.len()).map_err(|_| Error::InvalidPlan("overflow"))?;
  let outer_proj = plan.push_node(PlanNode::Project {
    input: agg,
    item_li: op_start..op_end,
  })?;
  let plan = plan.with_root(outer_proj);

  let pushdown = split(
    &plan,
    vec![
      ColumnHint::new(SqlType::Int4),
      ColumnHint::new(SqlType::Timestamp),
    ],
  )?;
  assert!(pushdown.has_exec(|e| matches!(e, ScanPushdown::Selection { .. })));
  let partial = pushdown
    .exec_li
    .iter()
    .find_map(|e| match e {
      ScanPushdown::PartialAgg {
        group_by_li,
        agg_li,
        streamed,
      } => Some((group_by_li, agg_li, *streamed)),
      _ => None,
    })
    .ok_or(Error::InvalidPlan("expected PartialAgg"))?;
  assert_eq!(partial.0.as_slice(), &[trunc]);
  assert_eq!(partial.1.len(), 1);
  assert!(!partial.2);
  assert!(pushdown.has_local(|l| matches!(l, LocalExec::FinalAgg)));
  Ok(())
}

#[test]
fn agg_over_project_rejects_unsupported_unit_and_remapped_agg_arg() -> Result<(), Error> {
  // Unsupported calendar unit `month` stays local.
  let mut bad_unit = PlanIr::new();
  let scan = push_scan(&mut bad_unit, 1, None)?;
  let trunc = push_func_ts(&mut bad_unit, FuncId::DateTruncTs, "month", 0)?;
  bad_unit.project_item_li.push(ProjectItem {
    expr: trunc,
    name_id: 0,
  });
  let proj = bad_unit.push_node(PlanNode::Project {
    input: scan,
    item_li: 0..1,
  })?;
  let grp = bad_unit.push_expr(ExprNode::Column(0), ty(SqlType::Timestamp))?;
  let g_ref = bad_unit.push_expr_ref(grp)?;
  let a_ref = push_agg_item(&mut bad_unit, AggFunc::Count, None, false)?;
  let agg = bad_unit.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: proj,
    group_li: g_ref..g_ref + 1,
    agg_li: a_ref..a_ref + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let bad_unit = bad_unit.with_root(agg);
  let res = split(&bad_unit, vec![ColumnHint::new(SqlType::Timestamp)])?;
  assert!(!res.has_exec(|e| matches!(e, ScanPushdown::PartialAgg { .. })));

  // Remapped SUM(col(0)) where Project slot 0 points to scan col 1 is now
  // inlined onto raw scan slot 1 and pushed as PartialAgg.
  let mut remapped = PlanIr::new();
  let scan = push_scan(&mut remapped, 2, None)?;
  let s1 = remapped.push_expr(ExprNode::Column(1), ty(SqlType::Int8))?;
  remapped.project_item_li.push(ProjectItem {
    expr: s1,
    name_id: 0,
  });
  let proj = remapped.push_node(PlanNode::Project {
    input: scan,
    item_li: 0..1,
  })?;
  let arg0 = remapped.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
  let a_ref = push_agg_item(&mut remapped, AggFunc::Sum, Some(arg0), false)?;
  let agg = remapped.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: proj,
    group_li: 0..0,
    agg_li: a_ref..a_ref + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let remapped = remapped.with_root(agg);
  let res = split(
    &remapped,
    vec![
      ColumnHint::new(SqlType::Int8),
      ColumnHint::new(SqlType::Int8),
    ],
  )?;
  assert!(res.has_exec(|e| matches!(e, ScanPushdown::PartialAgg { .. })));
  Ok(())
}

#[test]
fn extract_minute_group_by_pushes_to_partial_agg() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let scan = push_scan(&mut plan, 2, None)?;
  let uid = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
  let minute = push_func_ts(&mut plan, FuncId::ExtractTs, "minute", 1)?;
  let g0 = plan.push_expr_ref(uid)?;
  let g1 = plan.push_expr_ref(minute)?;
  let a0 = push_agg_item(&mut plan, AggFunc::Count, None, false)?;
  let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: scan,
    group_li: g0..g1 + 1,
    agg_li: a0..a0 + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let plan = plan.with_root(agg);
  let pushdown = split(
    &plan,
    vec![
      ColumnHint::new(SqlType::Int8),
      ColumnHint::new(SqlType::Timestamp),
    ],
  )?;
  assert!(pushdown.has_exec(|e| matches!(
    e,
    ScanPushdown::PartialAgg { group_by_li, agg_li, streamed: false }
      if group_by_li.len() == 2 && group_by_li[1] == minute && agg_li.len() == 1
  )));
  Ok(())
}

#[test]
fn two_stage_count_distinct_pushdown_shapes() -> Result<(), Error> {
  // Q10 shape: RegionID, SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth), COUNT(DISTINCT UserID)
  let mut plan = PlanIr::new();
  let scan = push_scan(&mut plan, 4, None)?;
  let region = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int4))?;
  let adv = plan.push_expr(ExprNode::Column(1), ty(SqlType::Int2))?;
  let res_w = plan.push_expr(ExprNode::Column(2), ty(SqlType::Int2))?;
  let user = plan.push_expr(ExprNode::Column(3), ty(SqlType::Int8))?;
  let g0 = plan.push_expr_ref(region)?;
  let a0 = push_agg_item(&mut plan, AggFunc::Sum, Some(adv), false)?;
  let a1 = push_agg_item(&mut plan, AggFunc::Count, None, false)?;
  let a2 = push_agg_item(&mut plan, AggFunc::Avg, Some(res_w), false)?;
  let a3 = push_agg_item(&mut plan, AggFunc::Count, Some(user), true)?;
  let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: scan,
    group_li: g0..g0 + 1,
    agg_li: a0..a3 + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let plan = plan.with_root(agg);
  let pushdown = split(
    &plan,
    vec![
      ColumnHint::new(SqlType::Int4),
      ColumnHint::new(SqlType::Int2),
      ColumnHint::new(SqlType::Int2),
      ColumnHint::new(SqlType::Int8),
    ],
  )?;
  assert!(pushdown.has_exec(|e| matches!(
    e,
    ScanPushdown::PartialAgg { group_by_li, agg_li, streamed: false }
      if group_by_li.as_slice() == [region, user] && agg_li.as_slice() == [a0, a1, a2]
  )));

  // Pure global COUNT(DISTINCT UserID): group_by_li = [UserID], agg_li = [], streamed = false.
  let mut pure_global = PlanIr::new();
  let scan = push_scan(&mut pure_global, 1, None)?;
  let u = pure_global.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
  let a0 = push_agg_item(&mut pure_global, AggFunc::Count, Some(u), true)?;
  let agg = pure_global.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: scan,
    group_li: 0..0,
    agg_li: a0..a0 + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let pure_global = pure_global.with_root(agg);
  let pushdown = split(&pure_global, vec![ColumnHint::new(SqlType::Int8)])?;
  assert!(pushdown.has_exec(|e| matches!(
    e,
    ScanPushdown::PartialAgg { group_by_li, agg_li, streamed: false }
      if group_by_li.as_slice() == [u] && agg_li.is_empty()
  )));

  // Distinct column already in GROUP BY is not duplicated.
  let mut in_group = PlanIr::new();
  let scan = push_scan(&mut in_group, 1, None)?;
  let u1 = in_group.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
  let u2 = in_group.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
  let g0 = in_group.push_expr_ref(u1)?;
  let a0 = push_agg_item(&mut in_group, AggFunc::Count, Some(u2), true)?;
  let agg = in_group.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: scan,
    group_li: g0..g0 + 1,
    agg_li: a0..a0 + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let in_group = in_group.with_root(agg);
  let pushdown = split(&in_group, vec![ColumnHint::new(SqlType::Int8)])?;
  assert!(pushdown.has_exec(|e| matches!(
    e,
    ScanPushdown::PartialAgg { group_by_li, agg_li, streamed: false }
      if group_by_li.len() == 1 && agg_li.is_empty()
  )));

  // Multiple distinct columns stay local.
  let mut multi = PlanIr::new();
  let scan = push_scan(&mut multi, 2, None)?;
  let c0 = multi.push_expr(ExprNode::Column(0), ty(SqlType::Int8))?;
  let c1 = multi.push_expr(ExprNode::Column(1), ty(SqlType::Int8))?;
  let a0 = push_agg_item(&mut multi, AggFunc::Count, Some(c0), true)?;
  let a1 = push_agg_item(&mut multi, AggFunc::Count, Some(c1), true)?;
  let agg = multi.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: scan,
    group_li: 0..0,
    agg_li: a0..a1 + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let multi = multi.with_root(agg);
  let pushdown = split(
    &multi,
    vec![
      ColumnHint::new(SqlType::Int8),
      ColumnHint::new(SqlType::Int8),
    ],
  )?;
  assert!(!pushdown.has_exec(|e| matches!(e, ScanPushdown::PartialAgg { .. })));
  Ok(())
}

#[test]
fn int4_subtraction_in_group_by_stays_local_on_i32_min_overflow() -> Result<(), Error> {
  // Q36: `ClientIP - 1` has no lower-bound guard and TiKV MinusInt evaluates in
  // i64 without raising PostgreSQL's `int4` out-of-range error at `i32::MIN`.
  let mut plan = PlanIr::new();
  let scan = push_scan(&mut plan, 1, None)?;
  let ip = plan.push_expr(ExprNode::Column(0), ty(SqlType::Int4))?;
  let one = plan.push_expr(ExprNode::Int4(1), ty(SqlType::Int4))?;
  let sub = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Sub,
      left: ip,
      right: one,
    },
    ty(SqlType::Int4),
  )?;
  let g0 = plan.push_expr_ref(sub)?;
  let a0 = push_agg_item(&mut plan, AggFunc::Count, None, false)?;
  let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: scan,
    group_li: g0..g0 + 1,
    agg_li: a0..a0 + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let plan = plan.with_root(agg);
  let pushdown = split(&plan, vec![ColumnHint::new(SqlType::Int4)])?;
  assert!(!pushdown.has_exec(|e| matches!(e, ScanPushdown::PartialAgg { .. })));
  Ok(())
}
