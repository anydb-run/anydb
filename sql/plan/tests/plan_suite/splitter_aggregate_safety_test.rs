//! Pushdown safety: aggregate validation, decimal exactness and local sort limits.

use anydb_base::SqlType;
use anydb_expr::{BinaryOp, ColumnHint, ExprId, ExprNode};
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, BoundValue, Error, PlanIr, PlanNode, Slot, SortKey,
  opt::{LocalExec, PartialAggKind, PushdownPlan, ScanPushdown, SplitterCtx, analyze_aggregate},
};
use anydb_sql_ir::{NullOrder, SortDir};

use crate::support::{build_scan, expr, split_plan};

fn count_sum_plan() -> Result<PlanIr, Error> {
  let mut plan = PlanIr::new();
  // The wire carries an exact decimal partial state for integer and decimal
  // arguments.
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
  let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: scan,
    group_li: 0..0,
    agg_li: count_ref..sum_ref.saturating_add(1),
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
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
    ScanPushdown::PartialAgg { agg_li, .. } if agg_li.len() == 2
  )));
  assert!(split.has_local(|local| matches!(local, LocalExec::FinalAgg)));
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
  let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: scan,
    group_li: 0..0,
    agg_li: agg_ref..agg_ref.saturating_add(1),
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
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
  split.has_exec(|exec| matches!(exec, ScanPushdown::PartialAgg { .. }))
}

#[test]
fn bounded_decimal_sums_push_and_wide_ones_stay_local() -> Result<(), Error> {
  let plan = decimal_product_sum_plan()?;
  // Bounded operands fit `MyDecimal`, and the partial state keeps the exact
  // decimal sum.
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
fn decimal_literal_sums_push_at_the_precision_bound_and_stay_local_above_it() -> Result<(), Error> {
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

#[test]
fn nested_decimal_product_sum_propagates_result_bounds() -> Result<(), Error> {
  let plan = decimal_sum_plan(3, |plan| {
    let price = expr(plan, ExprNode::Column(0), SqlType::Numeric)?;
    let discount = expr(plan, ExprNode::Column(1), SqlType::Numeric)?;
    let tax = expr(plan, ExprNode::Column(2), SqlType::Numeric)?;
    let one = expr(plan, ExprNode::Int4(1), SqlType::Int4)?;
    let net = expr(
      plan,
      ExprNode::Binary {
        op: BinaryOp::Sub,
        left: one,
        right: discount,
      },
      SqlType::Numeric,
    )?;
    let discounted = expr(
      plan,
      ExprNode::Binary {
        op: BinaryOp::Mul,
        left: price,
        right: net,
      },
      SqlType::Numeric,
    )?;
    let taxed = expr(
      plan,
      ExprNode::Binary {
        op: BinaryOp::Add,
        left: one,
        right: tax,
      },
      SqlType::Numeric,
    )?;
    expr(
      plan,
      ExprNode::Binary {
        op: BinaryOp::Mul,
        left: discounted,
        right: taxed,
      },
      SqlType::Numeric,
    )
  })?;
  let split = split_plan(
    &plan,
    SplitterCtx {
      col_hint_li: vec![ColumnHint::numeric(15, 2); 3],
      ..SplitterCtx::default()
    },
  )?;
  assert!(
    has_partial_agg(&split),
    "nested decimal product must keep its propagated bounds: {:?}",
    split.exec_li
  );
  Ok(())
}

#[test]
fn decimal_product_filling_more_than_nine_words_stays_local() -> Result<(), Error> {
  let plan = decimal_product_sum_plan()?;
  // Each operand fits its own hint, but the 46-digit integer part plus the
  // 30-digit fraction needs ten TiKV decimal words.
  let split = split_plan(
    &plan,
    SplitterCtx {
      col_hint_li: vec![ColumnHint::numeric(38, 15); 2],
      ..SplitterCtx::default()
    },
  )?;
  assert!(!has_partial_agg(&split), "{:?}", split.exec_li);
  Ok(())
}

/// `[Filter] -> Sort(col 1) -> Limit(3)` over a two-column scan.
fn sort_filter_limit_plan(with_filter: bool) -> Result<PlanIr, Error> {
  let mut plan = PlanIr::new();
  let sort_col = expr(&mut plan, ExprNode::Column(1), SqlType::Int8)?;
  let scan = build_scan(&mut plan, 2, None)?;
  let key = plan.push_sort_key(SortKey {
    expr: sort_col,
    dir: SortDir::Asc,
    null_order: NullOrder::First,
  })?;
  let sort = plan.push_node(PlanNode::Sort {
    input: scan,
    key_li: key..key.saturating_add(1),
  })?;
  let input = if with_filter {
    let col = expr(&mut plan, ExprNode::Column(0), SqlType::Int8)?;
    let ten = expr(&mut plan, ExprNode::Int8(10), SqlType::Int8)?;
    let pred = expr(
      &mut plan,
      ExprNode::Binary {
        op: BinaryOp::Gt,
        left: col,
        right: ten,
      },
      SqlType::Bool,
    )?;
    plan.push_node(PlanNode::Filter { input: sort, pred })?
  } else {
    sort
  };
  let limit = expr(&mut plan, ExprNode::Int8(3), SqlType::Int8)?;
  let root = plan.push_node(PlanNode::Limit {
    input,
    limit: Some(limit),
    offset: None,
    ties: None,
  })?;
  Ok(plan.with_root(root))
}

#[test]
fn filter_above_sort_keeps_the_top_n_local() -> Result<(), Error> {
  // Without the outer filter the scan truncation is a legal top-N.
  let plain = split_plan(&sort_filter_limit_plan(false)?, SplitterCtx::default())?;
  assert!(plain.has_exec(|exec| matches!(exec, ScanPushdown::TopN { k: 3, .. })));

  // Filtering after the sort must run before the truncation. A pushed top-N
  // would keep rows the filter rejects and drop rows that pass it.
  let filtered = split_plan(&sort_filter_limit_plan(true)?, SplitterCtx::default())?;
  assert!(
    !filtered.has_exec(|exec| matches!(exec, ScanPushdown::TopN { .. })),
    "{:?}",
    filtered.exec_li
  );
  assert!(filtered.has_local(|local| matches!(local, LocalExec::Sort)));
  assert!(filtered.has_local(|local| matches!(local, LocalExec::Limit)));
  assert!(filtered.has_exec(|exec| matches!(exec, ScanPushdown::Selection { .. })));
  Ok(())
}

/// `agg([group_by])` with one item over a single-column scan.
fn single_agg_plan(func: AggFunc, distinct: bool, grouped: bool) -> Result<PlanIr, Error> {
  single_agg_plan_ty(func, distinct, grouped, SqlType::Int8)
}

/// `agg([group_by])` with one item over a scan column of `ty`.
fn single_agg_plan_ty(
  func: AggFunc,
  distinct: bool,
  grouped: bool,
  ty: SqlType,
) -> Result<PlanIr, Error> {
  let mut plan = PlanIr::new();
  let col = expr(&mut plan, ExprNode::Column(0), ty)?;
  let scan = build_scan(&mut plan, 1, None)?;
  let arg = (!matches!(func, AggFunc::Count)).then_some(col);
  let item = plan.push_agg_item(AggItem {
    func,
    arg,
    delim: None,
    distinct,
    filter: None,
    order_li: 0..0,
    within_group_dir: None,
  })?;
  let agg_ref = plan.push_agg_ref(item)?;
  let group_li = if grouped {
    let group = plan.push_expr_ref(col)?;
    group..group.saturating_add(1)
  } else {
    0..0
  };
  let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: scan,
    group_li,
    agg_li: agg_ref..agg_ref.saturating_add(1),
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  Ok(plan.with_root(agg))
}

#[test]
fn variance_and_distinct_aggregates_stay_local() -> Result<(), Error> {
  for func in [AggFunc::VarPop, AggFunc::VarSamp] {
    let plan = single_agg_plan(func, false, false)?;
    let agg = plan
      .node_li
      .iter()
      .find_map(|node| match node {
        PlanNode::Aggregate(agg) => Some(agg),
        _ => None,
      })
      .ok_or(Error::InvalidPlan("missing aggregate"))?;
    let analysis = analyze_aggregate(&plan.as_ref(), agg, &[]);
    assert!(!analysis.pushable, "{func:?} must not be pushed");
    let split = split_plan(&plan, SplitterCtx::default())?;
    assert!(!has_partial_agg(&split), "{func:?}");
  }

  // The wire encoder rejects every distinct partial, including `min`/`max`.
  let plan = single_agg_plan(AggFunc::Min, true, false)?;
  let agg = plan
    .node_li
    .iter()
    .find_map(|node| match node {
      PlanNode::Aggregate(agg) => Some(agg),
      _ => None,
    })
    .ok_or(Error::InvalidPlan("missing aggregate"))?;
  let analysis = analyze_aggregate(&plan.as_ref(), agg, &[]);
  assert!(!analysis.pushable);
  assert_eq!(analysis.reason, Some("DISTINCT aggregate"));
  Ok(())
}

#[test]
fn only_the_global_group_streams_a_partial_aggregate() -> Result<(), Error> {
  let streamed_of = |grouped: bool| -> Result<bool, Error> {
    let split = split_plan(
      &single_agg_plan(AggFunc::Count, false, grouped)?,
      SplitterCtx::default(),
    )?;
    split
      .exec_li
      .iter()
      .find_map(|exec| match exec {
        ScanPushdown::PartialAgg { streamed, .. } => Some(*streamed),
        _ => None,
      })
      .ok_or(Error::InvalidPlan("missing partial aggregate"))
  };
  assert!(streamed_of(false)?);
  // Grouped input has no pushed ordering guarantee, so it must hash.
  assert!(!streamed_of(true)?);
  Ok(())
}

#[test]
fn integer_sum_and_avg_push_with_an_exact_decimal_partial_state() -> Result<(), Error> {
  for func in [AggFunc::Sum, AggFunc::Avg] {
    let plan = single_agg_plan(func, false, false)?;
    let agg = plan
      .node_li
      .iter()
      .find_map(|node| match node {
        PlanNode::Aggregate(agg) => Some(agg),
        _ => None,
      })
      .ok_or(Error::InvalidPlan("missing aggregate"))?;
    let analysis = analyze_aggregate(&plan.as_ref(), agg, &[]);
    assert!(analysis.pushable, "{func:?} must push exactly");
    let expected_partial = match func {
      AggFunc::Avg => PartialAggKind::Avg,
      other => PartialAggKind::Plain(other),
    };
    assert_eq!(analysis.partial, Some(expected_partial), "{func:?}");
    let split = split_plan(&plan, SplitterCtx::default())?;
    assert!(has_partial_agg(&split), "{func:?} must push");
    assert!(split.has_local(|local| matches!(local, LocalExec::FinalAgg)));
  }
  Ok(())
}

#[test]
fn numeric_sum_and_avg_push_with_an_exact_decimal_partial_state() -> Result<(), Error> {
  let hint_li = [ColumnHint::numeric(38, 0)];
  for func in [AggFunc::Sum, AggFunc::Avg] {
    let plan = single_agg_plan_ty(func, false, false, SqlType::Numeric)?;
    let agg = plan
      .node_li
      .iter()
      .find_map(|node| match node {
        PlanNode::Aggregate(agg) => Some(agg),
        _ => None,
      })
      .ok_or(Error::InvalidPlan("missing aggregate"))?;
    let analysis = analyze_aggregate(&plan.as_ref(), agg, &hint_li);
    assert!(analysis.pushable, "{func:?} must push exactly");
    let split = split_plan(
      &plan,
      SplitterCtx {
        col_hint_li: hint_li.to_vec(),
        ..SplitterCtx::default()
      },
    )?;
    assert!(has_partial_agg(&split), "{func:?} must push");
    assert!(split.has_local(|local| matches!(local, LocalExec::FinalAgg)));
  }
  Ok(())
}

#[test]
fn non_finite_float_and_unsupported_sum_arguments_stay_local() -> Result<(), Error> {
  let float_ctx = || SplitterCtx {
    col_hint_li: vec![ColumnHint::new(SqlType::Float8)],
    ..SplitterCtx::default()
  };
  for value in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
    let plan = decimal_sum_plan(1, |plan| {
      expr(plan, ExprNode::Float8(value), SqlType::Float8)
    })?;
    let split = split_plan(&plan, float_ctx())?;
    assert!(!has_partial_agg(&split), "{value}");
  }
  let finite = decimal_sum_plan(1, |plan| expr(plan, ExprNode::Float8(1.5), SqlType::Float8))?;
  assert!(has_partial_agg(&split_plan(&finite, float_ctx())?));

  let unsupported = decimal_sum_plan(1, |plan| expr(plan, ExprNode::Column(0), SqlType::Text))?;
  let split = split_plan(
    &unsupported,
    SplitterCtx {
      col_hint_li: vec![ColumnHint::new(SqlType::Text)],
      ..SplitterCtx::default()
    },
  )?;
  assert!(!has_partial_agg(&split), "{:?}", split.exec_li);
  Ok(())
}

#[test]
fn r10p2_float_column_aggregates_stay_local() -> Result<(), Error> {
  for func in [AggFunc::Max, AggFunc::Sum] {
    let plan = single_agg_plan_ty(func, false, false, SqlType::Float8)?;
    let split = split_plan(
      &plan,
      SplitterCtx {
        col_hint_li: vec![ColumnHint::new(SqlType::Float8)],
        ..SplitterCtx::default()
      },
    )?;
    assert!(
      !has_partial_agg(&split),
      "{func:?} over a float column must stay local: {:?}",
      split.exec_li
    );
  }
  Ok(())
}

#[test]
fn filter_below_aggregate_still_pushes_partial_after_selection() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let col = expr(&mut plan, ExprNode::Column(0), SqlType::Int8)?;
  let scan = build_scan(&mut plan, 1, None)?;
  let five = expr(&mut plan, ExprNode::Int8(5), SqlType::Int8)?;
  let pred = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: col,
      right: five,
    },
    SqlType::Bool,
  )?;
  let filter = plan.push_node(PlanNode::Filter { input: scan, pred })?;
  let item = plan.push_agg_item(AggItem {
    func: AggFunc::Sum,
    arg: Some(col),
    delim: None,
    distinct: false,
    filter: None,
    order_li: 0..0,
    within_group_dir: None,
  })?;
  let agg_ref = plan.push_agg_ref(item)?;
  let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: filter,
    group_li: 0..0,
    agg_li: agg_ref..agg_ref.saturating_add(1),
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let plan = plan.with_root(agg);
  let split = split_plan(
    &plan,
    SplitterCtx {
      col_hint_li: vec![ColumnHint::new(SqlType::Int8)],
      ..SplitterCtx::default()
    },
  )?;
  let exec_li = &split.exec_li;
  let selection_pos = exec_li
    .iter()
    .position(|exec| matches!(exec, ScanPushdown::Selection { .. }))
    .ok_or(Error::InvalidPlan("missing pushed selection"))?;
  let partial_pos = exec_li
    .iter()
    .position(|exec| matches!(exec, ScanPushdown::PartialAgg { .. }))
    .ok_or(Error::InvalidPlan("missing partial aggregate"))?;
  assert!(selection_pos < partial_pos, "{exec_li:?}");
  assert!(split.has_local(|local| matches!(local, LocalExec::FinalAgg)));
  Ok(())
}

/// `SUM(arg)` over one `int8` scan column with the given hint.
fn int_agg_plan(
  func: AggFunc,
  build: impl FnOnce(&mut PlanIr) -> Result<ExprId, Error>,
) -> Result<PlanIr, Error> {
  let mut plan = PlanIr::new();
  let arg = build(&mut plan)?;
  let scan = build_scan(&mut plan, 1, None)?;
  let item = plan.push_agg_item(AggItem {
    func,
    arg: Some(arg),
    delim: None,
    distinct: false,
    filter: None,
    order_li: 0..0,
    within_group_dir: None,
  })?;
  let agg_ref = plan.push_agg_ref(item)?;
  let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: scan,
    group_li: 0..0,
    agg_li: agg_ref..agg_ref.saturating_add(1),
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  Ok(plan.with_root(agg))
}

#[test]
fn bounded_integer_addition_pushes_partial_aggregate() -> Result<(), Error> {
  let hint = ColumnHint::new(SqlType::Int2).with_not_null();
  let plan = int_agg_plan(AggFunc::Sum, |plan| {
    let col = expr(plan, ExprNode::Column(0), SqlType::Int2)?;
    let offset = expr(plan, ExprNode::Int4(89), SqlType::Int4)?;
    expr(
      plan,
      ExprNode::Binary {
        op: BinaryOp::Add,
        left: col,
        right: offset,
      },
      SqlType::Int4,
    )
  })?;
  let split = split_plan(
    &plan,
    SplitterCtx {
      col_hint_li: vec![hint],
      ..SplitterCtx::default()
    },
  )?;
  assert!(has_partial_agg(&split), "{:?}", split.exec_li);
  Ok(())
}

#[test]
fn unbounded_integer_arithmetic_stays_local() -> Result<(), Error> {
  let hint = ColumnHint::new(SqlType::Int4);
  let plan = int_agg_plan(AggFunc::Sum, |plan| {
    let col = expr(plan, ExprNode::Column(0), SqlType::Int4)?;
    let offset = expr(plan, ExprNode::Int4(1), SqlType::Int4)?;
    expr(
      plan,
      ExprNode::Binary {
        op: BinaryOp::Add,
        left: col,
        right: offset,
      },
      SqlType::Int4,
    )
  })?;
  let split = split_plan(
    &plan,
    SplitterCtx {
      col_hint_li: vec![hint],
      ..SplitterCtx::default()
    },
  )?;
  assert!(!has_partial_agg(&split), "{:?}", split.exec_li);

  let plan = int_agg_plan(AggFunc::Sum, |plan| {
    let col = expr(plan, ExprNode::Column(0), SqlType::Int4)?;
    let divisor = expr(plan, ExprNode::Int4(0), SqlType::Int4)?;
    expr(
      plan,
      ExprNode::Binary {
        op: BinaryOp::Div,
        left: col,
        right: divisor,
      },
      SqlType::Int4,
    )
  })?;
  let split = split_plan(
    &plan,
    SplitterCtx {
      col_hint_li: vec![hint],
      ..SplitterCtx::default()
    },
  )?;
  assert!(!has_partial_agg(&split), "{:?}", split.exec_li);
  Ok(())
}

#[test]
fn nested_limit_keeps_partial_aggregate_pushdown() -> Result<(), Error> {
  let mut plan = PlanIr::new();
  let scan = build_scan(&mut plan, 1, None)?;
  let item = plan.push_agg_item(AggItem {
    func: AggFunc::Count,
    arg: None,
    delim: None,
    distinct: false,
    filter: None,
    order_li: 0..0,
    within_group_dir: None,
  })?;
  let agg_ref = plan.push_agg_ref(item)?;
  let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: scan,
    group_li: 0..0,
    agg_li: agg_ref..agg_ref.saturating_add(1),
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let limit = expr(&mut plan, ExprNode::Int8(10), SqlType::Int8)?;
  let inner = plan.push_node(PlanNode::Limit {
    input: agg,
    limit: Some(limit),
    offset: None,
    ties: None,
  })?;
  let outer = plan.push_node(PlanNode::Limit {
    input: inner,
    limit: Some(limit),
    offset: None,
    ties: None,
  })?;
  let plan = plan.with_root(outer);
  let split = split_plan(&plan, SplitterCtx::default())?;
  assert!(split.has_exec(|exec| matches!(exec, ScanPushdown::TableScan { .. })));
  assert!(has_partial_agg(&split), "{:?}", split.exec_li);
  assert!(!split.has_exec(|exec| matches!(exec, ScanPushdown::Limit { .. })));
  assert!(split.has_local(|local| matches!(local, LocalExec::Limit)));
  Ok(())
}
