//! r10p29: correlated scalar aggregate inner scans push a region-side partial
//! aggregate grouped by the correlation keys.

use anydb_base::SqlType;
use anydb_expr::{BinaryOp, ExprNode};
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, Error, OuterRef, PlanId, PlanIr, PlanNode, Slot,
  SubqueryKind, SubqueryRef,
  opt::{LocalExec, SplitterCtx, ScanPushdown},
};

use crate::support::{build_scan, expr, split_plan};

fn column(plan: &mut PlanIr, slot: u32, sql_type: SqlType) -> Result<anydb_expr::ExprId, Error> {
  expr(plan, ExprNode::Column(slot), sql_type)
}

fn outer_ref(plan: &mut PlanIr, col_slot: u32) -> Result<anydb_expr::ExprId, Error> {
  let slot = plan.push_slot(Slot::OuterRef(OuterRef {
    depth: 1,
    col_slot,
  }))?;
  expr(plan, ExprNode::Param(slot), SqlType::Int8)
}

fn corr_eq(
  plan: &mut PlanIr,
  inner_col: u32,
  outer_col: u32,
) -> Result<anydb_expr::ExprId, Error> {
  let inner = column(plan, inner_col, SqlType::Int8)?;
  let outer = outer_ref(plan, outer_col)?;
  expr(
    plan,
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: inner,
      right: outer,
    },
    SqlType::Bool,
  )
}

fn scalar_agg_plan(
  func: AggFunc,
  distinct: bool,
  with_local_filter: bool,
) -> Result<(PlanIr, PlanId), Error> {
  let mut plan = PlanIr::new();
  let scan = build_scan(&mut plan, 3, None)?;
  let eq1 = corr_eq(&mut plan, 0, 1)?;
  let eq2 = corr_eq(&mut plan, 1, 2)?;
  let corr_pred = expr(&mut plan, ExprNode::And(eq1, eq2), SqlType::Bool)?;
  let pred = if with_local_filter {
    let qty = column(&mut plan, 2, SqlType::Int8)?;
    let zero = expr(&mut plan, ExprNode::Int8(0), SqlType::Int8)?;
    let local = expr(
      &mut plan,
      ExprNode::Binary {
        op: BinaryOp::Gt,
        left: qty,
        right: zero,
      },
      SqlType::Bool,
    )?;
    expr(&mut plan, ExprNode::And(corr_pred, local), SqlType::Bool)?
  } else {
    corr_pred
  };
  let filter = plan.push_node(PlanNode::Filter { input: scan, pred })?;
  let arg = column(&mut plan, 2, SqlType::Int8)?;
  let item = plan.push_agg_item(AggItem {
    func,
    arg: Some(arg),
    delim: None,
    order_li: 0..0,
    distinct,
    filter: None,
    within_group_dir: None,
  })?;
  let agg_start = u32::try_from(plan.agg_ref_li.len()).map_err(|_| Error::InvalidPlan("overflow"))?;
  plan.agg_ref_li.push(item);
  let agg_end = u32::try_from(plan.agg_ref_li.len()).map_err(|_| Error::InvalidPlan("overflow"))?;
  let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: filter,
    group_li: 0..0,
    agg_li: agg_start..agg_end,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let _sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
    plan: agg,
    kind: SubqueryKind::Scalar,
    left_li: 0..0,
    elem_ty: SqlType::Int8,
  }))?;
  Ok((plan.with_root(agg), agg))
}

#[test]
fn correlated_scalar_agg_pushes_partial_agg_grouped_by_correlation_keys() -> Result<(), Error> {
  let (plan, _) = scalar_agg_plan(AggFunc::Sum, false, true)?;
  let split = split_plan(
    &plan,
    SplitterCtx {
      col_hint_li: vec![
        anydb_expr::ColumnHint::new(SqlType::Int8),
        anydb_expr::ColumnHint::new(SqlType::Int8),
        anydb_expr::ColumnHint::new(SqlType::Int8),
      ],
      ..SplitterCtx::default()
    },
  )?;
  let Some(ScanPushdown::PartialAgg {
    group_by_li, agg_li, streamed,
  }) = split
    .exec_li
    .iter()
    .find(|exec| matches!(exec, ScanPushdown::PartialAgg { .. }))
  else {
    panic!("correlated scalar aggregate must push PartialAgg, got {:?}", split.exec_li);
  };
  assert_eq!(group_by_li.len(), 2);
  assert_eq!(agg_li.len(), 1);
  assert!(!streamed);
  let mut group_slot_li = Vec::new();
  for expr in group_by_li {
    let Some(ExprNode::Column(slot)) = plan.expr_node_li.get(expr.index()) else {
      panic!("partial group key must be a scan column, got {expr:?}");
    };
    group_slot_li.push(*slot);
  }
  assert_eq!(group_slot_li, vec![0, 1]);
  // Correlated equality conjuncts must not remain as local filters.
  assert!(!split.has_local(|local| matches!(local, LocalExec::LocalFilter { .. })));
  assert!(split.has_exec(|exec| matches!(exec, ScanPushdown::Selection { .. })));
  Ok(())
}

#[test]
fn unsafe_correlated_scalar_agg_stays_local() -> Result<(), Error> {
  for (func, distinct) in [
    (AggFunc::BoolAnd, false),
    (AggFunc::Sum, true),
  ] {
    // BoolAnd over the Int8 column still exercises the aggregate family
    // blacklist before any argument type matters.
    let (plan, _) = scalar_agg_plan(func, distinct, false)?;
    let split = split_plan(&plan, SplitterCtx::default())?;
    assert!(
      !split.has_exec(|exec| matches!(exec, ScanPushdown::PartialAgg { .. })),
      "unsafe aggregate {func:?} distinct={distinct} must stay local: {:?}",
      split.exec_li
    );
  }
  Ok(())
}
