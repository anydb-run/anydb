//! r28p1: cross-aggregate runtime-filter planner shape and common subplan reuse.

use core::error::Error;

use anydb_base::{ColId, TableId, TierPolicy};
use anydb_catalog::TableMeta;
use anydb_expr::{BinaryOp, ExprId, ExprNode, FuncId};
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, ExprTy, JoinNode, OuterRef, PlanId, PlanIr, PlanNode, ScanNode,
  Slot, SortKey, StmtKind,
  catalog::StatsCatalog,
  opt::{ColumnStat, OptimizerPipeline, PlanCost, TableStat, index_merge::TableMetaLookup},
};
use anydb_spi_type::SqlType;
use anydb_sql_ir::{JoinKind, NullOrder, SetOpKind, SortDir};
use ihash::HashMap;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const BOOL_TY: ExprTy = ExprTy {
  sql_type: SqlType::Bool,
  nullable: true,
};
const INT8_TY: ExprTy = ExprTy {
  sql_type: SqlType::Int8,
  nullable: false,
};
const FLOAT_TY: ExprTy = ExprTy {
  sql_type: SqlType::Float8,
  nullable: false,
};

struct NoLookup;

impl TableMetaLookup for NoLookup {
  fn table_meta(&self, _id: TableId) -> Option<&TableMeta> {
    None
  }
}

fn plain_col(kind: SqlType, ndv: u64) -> ColumnStat {
  ColumnStat {
    kind,
    numeric_prec: None,
    numeric_scale: None,
    ndv,
    null_frac: 0.0,
    histogram: None,
    byte_histogram: None,
    top_n: None,
    correlation: 0.0,
    sketch: None,
  }
}

fn push_scan(plan: &mut PlanIr, table_id: u64, col_cnt: u32) -> TestResult<PlanId> {
  let start = u32::try_from(plan.col_ref_li.len())?;
  for idx in 1..=col_cnt {
    plan.push_col_ref(ColId::new(idx))?;
  }
  let end = u32::try_from(plan.col_ref_li.len())?;
  Ok(plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(table_id),
    schema_sig: 1,
    col_li: start..end,
    key_slot: (table_id == 41).then_some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?)
}

fn eq_cols(plan: &mut PlanIr, left: u32, right: u32) -> TestResult<ExprId> {
  let l = plan.push_expr(ExprNode::Column(left), INT8_TY)?;
  let r = plan.push_expr(ExprNode::Column(right), INT8_TY)?;
  Ok(plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: l,
      right: r,
    },
    BOOL_TY,
  )?)
}

fn eq_const(plan: &mut PlanIr, slot: u32, val: i64) -> TestResult<ExprId> {
  let l = plan.push_expr(ExprNode::Column(slot), INT8_TY)?;
  let r = plan.push_expr(ExprNode::Int8(val), INT8_TY)?;
  Ok(plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: l,
      right: r,
    },
    BOOL_TY,
  )?)
}

fn q17_stats() -> StatsCatalog {
  let mut stats = StatsCatalog::new();
  stats.insert_with_col_li(
    TableId::new(40),
    &[ColId::new(1), ColId::new(2)],
    TableStat::new(
      6_001_215,
      vec![
        plain_col(SqlType::Int8, 200_000),
        plain_col(SqlType::Int8, 50),
      ],
    ),
  );
  stats.insert_with_col_li(
    TableId::new(41),
    &[ColId::new(1), ColId::new(2)],
    TableStat::new(
      200_000,
      vec![
        plain_col(SqlType::Int8, 200_000),
        plain_col(SqlType::Int8, 1_000),
      ],
    ),
  );
  stats
}

/// Builds the decorrelated Q17 shape directly:
/// `Filter(fact.qty < 0.2 * agg)(LeftJoin(Filter(dim.brand = c)(fact JOIN dim), Aggregate(fact)))`.
fn build_decorrelated_q17_plan() -> TestResult<PlanIr> {
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let fact = push_scan(&mut plan, 40, 2)?;
  let dim = push_scan(&mut plan, 41, 2)?;
  let join_on = eq_cols(&mut plan, 0, 2)?;
  let outer_join = plan.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Inner,
    left: fact,
    right: dim,
    on: Some(join_on),
  }))?;
  let dim_pred = eq_const(&mut plan, 3, 42)?;
  let base_filter = plan.push_node(PlanNode::Filter {
    input: outer_join,
    pred: dim_pred,
  })?;

  let inner_fact = push_scan(&mut plan, 40, 2)?;
  let inner_val = plan.push_expr(ExprNode::Column(1), INT8_TY)?;
  let group_key = plan.push_expr(ExprNode::Column(0), INT8_TY)?;
  let group_start = plan.mark_expr_ref();
  plan.push_expr_ref(group_key)?;
  let group_li = plan.range_tail(group_start)?;
  let avg_idx = plan.push_agg_item(AggItem {
    func: AggFunc::Avg,
    arg: Some(inner_val),
    delim: None,
    distinct: false,
    filter: None,
    order_li: 0..0,
    within_group_dir: None,
  })?;
  let agg_ref = plan.push_agg_ref(avg_idx)?;
  let inner_agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: inner_fact,
    group_li,
    agg_li: agg_ref..agg_ref + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?;

  let lj_on = eq_cols(&mut plan, 2, 4)?;
  let left_join = plan.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Left,
    left: base_filter,
    right: inner_agg,
    on: Some(lj_on),
  }))?;
  let qty = plan.push_expr(ExprNode::Column(1), INT8_TY)?;
  let factor = plan.push_expr(ExprNode::Float8(0.2), FLOAT_TY)?;
  let agg_col = plan.push_expr(ExprNode::Column(5), INT8_TY)?;
  let avg = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Mul,
      left: factor,
      right: agg_col,
    },
    FLOAT_TY,
  )?;
  let pred = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Lt,
      left: qty,
      right: avg,
    },
    BOOL_TY,
  )?;
  let root = plan.push_node(PlanNode::Filter {
    input: left_join,
    pred,
  })?;
  plan.root = root;
  Ok(plan)
}

fn collect_join_kind(plan: &PlanIr, root: PlanId, out: &mut Vec<JoinKind>) {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    match plan.node(id) {
      Some(PlanNode::Join(join)) => {
        out.push(join.kind);
        stack.push(join.left);
        stack.push(join.right);
      }
      Some(
        PlanNode::Filter { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. },
      ) => stack.push(*input),
      Some(PlanNode::Aggregate(agg)) => stack.push(agg.input),
      _ => {}
    }
  }
}

fn has_scan_table(plan: &PlanIr, id: PlanId, table_id: u64) -> bool {
  match plan.node(id) {
    Some(PlanNode::Scan(scan)) => scan.table_id.get() == table_id,
    Some(PlanNode::Filter { input, .. } | PlanNode::Project { input, .. }) => {
      has_scan_table(plan, *input, table_id)
    }
    Some(PlanNode::Join(join)) => {
      has_scan_table(plan, join.left, table_id) || has_scan_table(plan, join.right, table_id)
    }
    Some(PlanNode::Aggregate(agg)) => has_scan_table(plan, agg.input, table_id),
    _ => false,
  }
}

fn dump_plan(
  plan: &PlanIr,
  id: PlanId,
  depth: usize,
  costs: &HashMap<PlanId, PlanCost>,
  out: &mut String,
) {
  for _ in 0..depth {
    out.push_str("  ");
  }
  match plan.node(id) {
    Some(PlanNode::Scan(scan)) => {
      out.push_str(&format!(
        "Scan(t{}, filter={}, rows={})\n",
        scan.table_id.get(),
        scan.filter.is_some(),
        costs.get(&id).map_or(0.0, |c| c.row_cnt)
      ));
    }
    Some(PlanNode::Filter { input, .. }) => {
      out.push_str(&format!(
        "Filter(rows={})\n",
        costs.get(&id).map_or(0.0, |c| c.row_cnt)
      ));
      dump_plan(plan, *input, depth + 1, costs, out);
    }
    Some(PlanNode::Project { input, .. }) => {
      out.push_str("Project\n");
      dump_plan(plan, *input, depth + 1, costs, out);
    }
    Some(PlanNode::Aggregate(agg)) => {
      out.push_str(&format!(
        "Aggregate(rows={})\n",
        costs.get(&id).map_or(0.0, |c| c.row_cnt)
      ));
      dump_plan(plan, agg.input, depth + 1, costs, out);
    }
    Some(PlanNode::Join(join)) => {
      out.push_str(&format!(
        "Join({:?}, rows={})\n",
        join.kind,
        costs.get(&id).map_or(0.0, |c| c.row_cnt)
      ));
      dump_plan(plan, join.left, depth + 1, costs, out);
      dump_plan(plan, join.right, depth + 1, costs, out);
    }
    other => out.push_str(&format!("{other:?}\n")),
  }
}

#[test]
fn q17_decorrelated_left_join_is_null_rejected_and_dim_builds_agg_probe() -> TestResult {
  let mut plan = build_decorrelated_q17_plan()?;
  let stats = q17_stats();
  let report = OptimizerPipeline::optimize_full(
    &mut plan,
    anydb_expr::EvalPolicy::PG,
    &stats,
    None::<&NoLookup>,
  );
  let mut kinds = Vec::new();
  collect_join_kind(&plan, plan.root, &mut kinds);
  assert!(
    !kinds.contains(&JoinKind::Left),
    "null-rejecting filter must turn the decorrelated LeftJoin into Inner, got {kinds:?}"
  );
  assert!(
    kinds.iter().all(|kind| *kind == JoinKind::Inner),
    "{kinds:?}"
  );
  assert!(
    plan.cte_li.is_empty(),
    "large fact scans must stay streaming instead of materializing in memory"
  );
  if report.runtime_filter_li.is_empty() {
    let costs = OptimizerPipeline::estimate_cost(&plan.as_ref(), plan.root, &stats, None);
    let mut dump = String::new();
    dump_plan(&plan, plan.root, 0, &costs, &mut dump);
    return Err(format!("hash joins must carry runtime filters:\n{dump}").into());
  }

  // The first join that touches the inner aggregate must use the filtered
  // dimension (table 41) as the build side so its key propagates through the
  // aggregate into the probe-side table scan.
  let mut stack = vec![plan.root];
  let mut agg_join = None;
  while let Some(id) = stack.pop() {
    match plan.node(id) {
      Some(PlanNode::Join(join)) => {
        if matches!(plan.node(join.left), Some(PlanNode::Aggregate(_)))
          && matches!(plan.node(join.right), Some(PlanNode::Scan(_)))
        {
          agg_join = Some(id);
        }
        stack.push(join.left);
        stack.push(join.right);
      }
      Some(
        PlanNode::Filter { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. },
      ) => stack.push(*input),
      Some(PlanNode::Aggregate(agg)) => stack.push(agg.input),
      _ => {}
    }
  }
  assert!(has_scan_table(&plan, plan.root, 40));
  let Some(join_id) = agg_join else {
    let costs = OptimizerPipeline::estimate_cost(&plan.as_ref(), plan.root, &stats, None);
    let mut dump = String::new();
    dump_plan(&plan, plan.root, 0, &costs, &mut dump);
    return Err(format!("small filtered dimension must probe the aggregate:\n{dump}").into());
  };
  let Some(PlanNode::Join(join)) = plan.node(join_id) else {
    return Err("aggregate join node vanished".into());
  };
  let Some(PlanNode::Aggregate(agg)) = plan.node(join.left) else {
    return Err("aggregate must be the probe side".into());
  };
  assert!(
    has_scan_table(&plan, agg.input, 40),
    "aggregate probe must read the fact table"
  );
  let Some(PlanNode::Scan(dim)) = plan.node(join.right) else {
    return Err("dimension scan must be the build side".into());
  };
  assert_eq!(dim.table_id.get(), 41);
  assert!(
    dim.filter.is_some(),
    "dimension build side must keep its selective filter"
  );
  assert!(
    report.runtime_filter_li.contains_key(&join_id),
    "agg/dim hash join must carry a runtime filter hint"
  );
  Ok(())
}

#[test]
fn reorder_only_null_rejects_left_join() -> TestResult {
  let mut plan = build_decorrelated_q17_plan()?;
  let stats = q17_stats();
  let _ = OptimizerPipeline::reorder_join(&mut plan, &stats);
  let mut kinds = Vec::new();
  collect_join_kind(&plan, plan.root, &mut kinds);
  assert!(!kinds.contains(&JoinKind::Left), "kinds={kinds:?}");
  Ok(())
}

fn small_stats() -> StatsCatalog {
  let mut stats = StatsCatalog::new();
  stats.insert_with_col_li(
    TableId::new(50),
    &[ColId::new(1), ColId::new(2)],
    TableStat::new(
      100,
      vec![plain_col(SqlType::Int8, 10), plain_col(SqlType::Int8, 10)],
    ),
  );
  stats
}

#[test]
fn identical_small_scans_are_shared_through_one_materialized_cte() -> TestResult {
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let left = push_scan(&mut plan, 50, 2)?;
  let right = push_scan(&mut plan, 50, 2)?;
  let root = plan.push_node(PlanNode::SetOp {
    op: SetOpKind::Union,
    all: true,
    left,
    right,
  })?;
  plan.root = root;
  let stats = small_stats();
  let report = OptimizerPipeline::reorder_join(&mut plan, &stats);
  assert!(report.changed);
  let Some(PlanNode::SetOp {
    left: new_left,
    right: new_right,
    ..
  }) = plan.node(plan.root)
  else {
    return Err("expected SetOp root".into());
  };
  assert_eq!(
    new_left, new_right,
    "both union branches must share one scan"
  );
  assert_eq!(plan.cte_li.len(), 1);
  assert!(plan.cte_li[0].materialized);
  assert_eq!(plan.cte_li[0].body, *new_left);
  assert_eq!(plan.cte_li[0].out_ty, vec![SqlType::Int8, SqlType::Int8]);
  Ok(())
}

fn push_small_agg(plan: &mut PlanIr, input: PlanId) -> TestResult<PlanId> {
  let group_expr = plan.push_expr(ExprNode::Column(0), INT8_TY)?;
  let group_start = plan.mark_expr_ref();
  plan.push_expr_ref(group_expr)?;
  let group_li = plan.range_tail(group_start)?;
  let arg = plan.push_expr(ExprNode::Column(1), INT8_TY)?;
  let agg_idx = plan.push_agg_item(AggItem {
    func: AggFunc::Avg,
    arg: Some(arg),
    delim: None,
    distinct: false,
    filter: None,
    order_li: 0..0,
    within_group_dir: None,
  })?;
  let agg_ref = plan.push_agg_ref(agg_idx)?;
  Ok(plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input,
    group_li,
    agg_li: agg_ref..agg_ref + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?)
}

#[test]
fn identical_small_aggregates_over_shared_scan_are_reused() -> TestResult {
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let left_scan = push_scan(&mut plan, 50, 2)?;
  let right_scan = push_scan(&mut plan, 50, 2)?;
  let left_agg = push_small_agg(&mut plan, left_scan)?;
  let right_agg = push_small_agg(&mut plan, right_scan)?;
  let root = plan.push_node(PlanNode::SetOp {
    op: SetOpKind::Union,
    all: true,
    left: left_agg,
    right: right_agg,
  })?;
  plan.root = root;
  let stats = small_stats();
  let report = OptimizerPipeline::reorder_join(&mut plan, &stats);
  assert!(report.changed);
  let Some(PlanNode::SetOp {
    left: new_left,
    right: new_right,
    ..
  }) = plan.node(plan.root)
  else {
    return Err("expected SetOp root".into());
  };
  assert_eq!(
    new_left, new_right,
    "identical aggregates over the shared scan must be reused"
  );
  assert_eq!(
    plan.cte_li.len(),
    2,
    "scan and aggregate both materialize once"
  );
  assert!(plan.cte_li.iter().all(|cte| cte.materialized));
  Ok(())
}

type AggBuilder<'a> = dyn Fn(&mut PlanIr, PlanId) -> TestResult<PlanId> + 'a;

fn push_call(plan: &mut PlanIr, id: FuncId, args: &[ExprId], out_ty: ExprTy) -> TestResult<ExprId> {
  let start = u32::try_from(plan.expr_arg_li.len())?;
  plan.expr_arg_li.extend_from_slice(args);
  let end = u32::try_from(plan.expr_arg_li.len())?;
  Ok(plan.push_expr(
    ExprNode::FuncCall {
      id,
      arg_li: start..end,
    },
    out_ty,
  )?)
}

fn push_custom_agg(
  plan: &mut PlanIr,
  input: PlanId,
  group_expr: Option<ExprId>,
  item: AggItem,
) -> TestResult<PlanId> {
  let group_li = if let Some(expr) = group_expr {
    let start = plan.mark_expr_ref();
    plan.push_expr_ref(expr)?;
    plan.range_tail(start)?
  } else {
    0..0
  };
  let agg_idx = plan.push_agg_item(item)?;
  let agg_ref = plan.push_agg_ref(agg_idx)?;
  Ok(plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input,
    group_li,
    agg_li: agg_ref..agg_ref + 1,
    having: None,
    grouping_set_li: Vec::new(),
  })))?)
}

fn push_unary_agg_item(func: AggFunc, arg: ExprId) -> AggItem {
  AggItem {
    func,
    arg: Some(arg),
    delim: None,
    distinct: false,
    filter: None,
    order_li: 0..0,
    within_group_dir: None,
  }
}

#[test]
fn impure_or_outer_aggregate_expressions_are_not_reused() -> TestResult {
  let check = |label: &str, build_agg: &AggBuilder<'_>| -> TestResult {
    let mut plan = PlanIr::new();
    plan.stmt_kind = StmtKind::Select;
    let left_scan = push_scan(&mut plan, 50, 2)?;
    let right_scan = push_scan(&mut plan, 50, 2)?;
    let left_agg = build_agg(&mut plan, left_scan)?;
    let right_agg = build_agg(&mut plan, right_scan)?;
    let root = plan.push_node(PlanNode::SetOp {
      op: SetOpKind::Union,
      all: true,
      left: left_agg,
      right: right_agg,
    })?;
    plan.root = root;
    let stats = small_stats();
    let _ = OptimizerPipeline::reorder_join(&mut plan, &stats);
    let Some(PlanNode::SetOp {
      left: new_left,
      right: new_right,
      ..
    }) = plan.node(plan.root)
    else {
      return Err(format!("{label}: expected SetOp root").into());
    };
    assert_ne!(
      new_left, new_right,
      "{label}: unsafe aggregates must stay distinct"
    );
    assert!(
      plan
        .cte_li
        .iter()
        .all(|cte| !matches!(plan.node(cte.body), Some(PlanNode::Aggregate(_)))),
      "{label}: unsafe aggregate must never materialize in a shared CTE"
    );
    Ok(())
  };

  // Volatile aggregate argument: SUM(random()).
  check("random arg", &|plan, input| {
    let arg = push_call(plan, FuncId::Random, &[], FLOAT_TY)?;
    push_custom_agg(plan, input, None, push_unary_agg_item(AggFunc::Sum, arg))
  })?;

  // Side-effecting nextval() argument (ExtFunc).
  check("nextval arg", &|plan, input| {
    let seq = plan.push_expr(
      ExprNode::Text("seq_x"),
      ExprTy {
        sql_type: SqlType::Text,
        nullable: false,
      },
    )?;
    let arg = push_call(plan, FuncId::ExtFunc, &[seq], INT8_TY)?;
    push_custom_agg(plan, input, None, push_unary_agg_item(AggFunc::Sum, arg))
  })?;

  // Volatile GROUP BY key.
  check("random group key", &|plan, input| {
    let group = push_call(plan, FuncId::Random, &[], INT8_TY)?;
    let arg = plan.push_expr(ExprNode::Column(1), INT8_TY)?;
    push_custom_agg(
      plan,
      input,
      Some(group),
      push_unary_agg_item(AggFunc::Avg, arg),
    )
  })?;

  // Outer reference used as a GROUP BY key.
  check("outer group key", &|plan, input| {
    let slot = u32::try_from(plan.slot_li.len())?;
    plan.slot_li.push(Slot::OuterRef(OuterRef {
      depth: 1,
      col_slot: 0,
    }));
    let group = plan.push_expr(ExprNode::Param(slot), INT8_TY)?;
    let arg = plan.push_expr(ExprNode::Column(1), INT8_TY)?;
    push_custom_agg(
      plan,
      input,
      Some(group),
      push_unary_agg_item(AggFunc::Avg, arg),
    )
  })?;

  // Throwing FILTER predicate.
  check("division filter", &|plan, input| {
    let arg = plan.push_expr(ExprNode::Column(1), INT8_TY)?;
    let one = plan.push_expr(ExprNode::Int8(1), INT8_TY)?;
    let filter = plan.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Div,
        left: one,
        right: arg,
      },
      BOOL_TY,
    )?;
    let mut item = push_unary_agg_item(AggFunc::Sum, arg);
    item.filter = Some(filter);
    push_custom_agg(plan, input, None, item)
  })?;

  // Volatile aggregate-local ORDER BY key.
  check("random order key", &|plan, input| {
    let arg = plan.push_expr(ExprNode::Column(1), INT8_TY)?;
    let key = push_call(plan, FuncId::Random, &[], INT8_TY)?;
    let start = u32::try_from(plan.sort_key_li.len())?;
    plan.sort_key_li.push(SortKey {
      expr: key,
      dir: SortDir::Asc,
      null_order: NullOrder::Default,
    });
    let end = u32::try_from(plan.sort_key_li.len())?;
    let mut item = push_unary_agg_item(AggFunc::Sum, arg);
    item.order_li = start..end;
    push_custom_agg(plan, input, None, item)
  })?;

  Ok(())
}

#[test]
fn lateral_subtree_is_not_hoisted_into_a_shared_materialized_cte() -> TestResult {
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let scan = push_scan(&mut plan, 50, 2)?;
  let outside = push_small_agg(&mut plan, scan)?;
  let inside = push_small_agg(&mut plan, scan)?;
  let lateral = plan.push_node(PlanNode::Lateral {
    input: inside,
    depth: 0,
  })?;
  let root = plan.push_node(PlanNode::SetOp {
    op: SetOpKind::Union,
    all: true,
    left: outside,
    right: lateral,
  })?;
  plan.root = root;
  let stats = small_stats();
  let _ = OptimizerPipeline::reorder_join(&mut plan, &stats);
  let Some(PlanNode::SetOp {
    left: new_left,
    right: new_right,
    ..
  }) = plan.node(plan.root)
  else {
    return Err("expected SetOp root".into());
  };
  assert_ne!(
    new_left, new_right,
    "aggregate outside a Lateral must not merge with the Lateral body"
  );
  assert!(
    plan
      .cte_li
      .iter()
      .all(|cte| !matches!(plan.node(cte.body), Some(PlanNode::Aggregate(_)))),
    "Lateral body must not be hoisted into a shared aggregate CTE"
  );
  let Some(PlanNode::Lateral { input, .. }) = plan.node(*new_right) else {
    return Err("expected right branch to remain a Lateral".into());
  };
  assert_eq!(
    *input, inside,
    "Lateral input must keep its own per-row aggregate"
  );
  Ok(())
}
