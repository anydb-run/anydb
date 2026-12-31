//! r37b13: `IN` subquery decorrelation to semijoin/key-unique inner join and
//! subquery membership selectivity estimation.

use core::error::Error;

use anydb_base::{ColId, TableId, TierPolicy};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_plan::{
  AggFunc, AggItem, AggregateNode, ExprTy, JoinNode, NoStatsCatalog, OuterRef, PlanId, PlanIr,
  PlanNode, ProjectItem, ScanNode, Slot, StmtKind, SubqueryKind, SubqueryRef,
  catalog::StatsCatalog,
  opt::{ColumnStat, OptimizerPipeline, TableStat},
};
use anydb_spi_type::SqlType;
use anydb_sql_ir::JoinKind;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

fn ty(sql_type: SqlType, nullable: bool) -> ExprTy {
  ExprTy { sql_type, nullable }
}

fn push_scan(
  plan: &mut PlanIr,
  table_id: u64,
  col_li: &[u32],
  filter: Option<ExprId>,
) -> TestResult<PlanId> {
  let start = u32::try_from(plan.col_ref_li.len())?;
  for &cid in col_li {
    plan.col_ref_li.push(ColId::new(cid));
  }
  let end = u32::try_from(plan.col_ref_li.len())?;
  Ok(plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(table_id),
    schema_sig: 1,
    col_li: start..end,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?)
}

fn push_col(plan: &mut PlanIr, slot: u32) -> TestResult<ExprId> {
  Ok(plan.push_expr(ExprNode::Column(slot), ty(SqlType::Int8, true))?)
}

fn push_outer_ref(plan: &mut PlanIr, col_slot: u32) -> TestResult<ExprId> {
  let slot = u32::try_from(plan.slot_li.len())?;
  plan
    .slot_li
    .push(Slot::OuterRef(OuterRef { depth: 1, col_slot }));
  Ok(plan.push_expr(ExprNode::Param(slot), ty(SqlType::Int8, true))?)
}

fn push_eq(plan: &mut PlanIr, left: ExprId, right: ExprId) -> TestResult<ExprId> {
  Ok(plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left,
      right,
    },
    ty(SqlType::Bool, true),
  )?)
}

fn push_in_slot(
  plan: &mut PlanIr,
  left: ExprId,
  sub_plan: PlanId,
  left_width: u32,
) -> TestResult<(u32, ExprId)> {
  let start = u32::try_from(plan.expr_arg_li.len())?;
  plan.expr_arg_li.push(left);
  let end = start.saturating_add(left_width);
  let slot = plan.push_slot(Slot::Subquery(SubqueryRef {
    plan: sub_plan,
    kind: SubqueryKind::In,
    left_li: start..end,
    elem_ty: SqlType::Int8,
  }))?;
  let pred = plan.push_expr(ExprNode::Param(slot), ty(SqlType::Bool, true))?;
  Ok((slot, pred))
}

fn push_project_col(plan: &mut PlanIr, input: PlanId, slot: u32) -> TestResult<PlanId> {
  let expr = push_col(plan, slot)?;
  let item = plan.push_project_item(ProjectItem { expr, name_id: 0 })?;
  Ok(plan.push_node(PlanNode::Project {
    input,
    item_li: item..item.saturating_add(1),
  })?)
}

/// Builds `SELECT l_orderkey FROM lineitem GROUP BY l_orderkey HAVING sum(l_quantity) > 314`.
fn push_grouped_unique_subquery(plan: &mut PlanIr) -> TestResult<PlanId> {
  let scan = push_scan(plan, 2, &[1, 2], None)?;
  let group_expr = push_col(plan, 0)?;
  let group_ref = plan.push_expr_ref(group_expr)?;
  let agg_arg = push_col(plan, 1)?;
  let agg_item = plan.push_agg_item(AggItem {
    func: AggFunc::Sum,
    arg: Some(agg_arg),
    delim: None,
    distinct: false,
    filter: None,
    order_li: 0..0,
    within_group_dir: None,
  })?;
  let agg_ref = plan.push_agg_ref(agg_item)?;
  let agg = plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input: scan,
    group_li: group_ref..group_ref.saturating_add(1),
    agg_li: agg_ref..agg_ref.saturating_add(1),
    having: None,
    grouping_set_li: Vec::new(),
  })))?;
  let sum_col = push_col(plan, 1)?;
  let threshold = plan.push_expr(ExprNode::Int8(314), ty(SqlType::Int8, false))?;
  let having = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Gt,
      left: sum_col,
      right: threshold,
    },
    ty(SqlType::Bool, true),
  )?;
  let filtered = plan.push_node(PlanNode::Filter {
    input: agg,
    pred: having,
  })?;
  push_project_col(plan, filtered, 0)
}

struct TreeCounts {
  inner_join: usize,
  semi_join: usize,
  aggregate: usize,
}

fn count_tree(plan: &PlanIr, root: PlanId, out: &mut TreeCounts) {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    match plan.node(id) {
      Some(PlanNode::Join(join)) => {
        match join.kind {
          JoinKind::Inner => out.inner_join += 1,
          JoinKind::Semi => out.semi_join += 1,
          _ => {}
        }
        stack.push(join.left);
        stack.push(join.right);
      }
      Some(PlanNode::Aggregate(agg)) => {
        out.aggregate += 1;
        stack.push(agg.input);
      }
      Some(
        PlanNode::Filter { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. },
      ) => stack.push(*input),
      _ => {}
    }
  }
}

fn count_eq_expr(plan: &PlanIr, root: ExprId) -> usize {
  let mut count = 0usize;
  let mut stack = vec![root];
  while let Some(expr) = stack.pop() {
    match plan.expr_node_li.get(expr.index()) {
      Some(ExprNode::Binary {
        op: BinaryOp::Eq,
        left,
        right,
      }) => {
        count += 1;
        stack.push(*left);
        stack.push(*right);
      }
      Some(ExprNode::And(left, right)) => {
        stack.push(*left);
        stack.push(*right);
      }
      _ => {}
    }
  }
  count
}

#[test]
fn grouped_unique_in_promotes_to_inner_join_and_enters_reorder() -> TestResult {
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let orders = push_scan(&mut plan, 1, &[1, 2], None)?;
  let customer = push_scan(&mut plan, 3, &[1, 2], None)?;
  let cross = plan.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Cross,
    left: orders,
    right: customer,
    on: None,
  }))?;
  let sub = push_grouped_unique_subquery(&mut plan)?;
  let left = push_col(&mut plan, 0)?;
  let (slot, in_pred) = push_in_slot(&mut plan, left, sub, 1)?;
  let base_left = push_col(&mut plan, 0)?;
  let base_right = push_col(&mut plan, 2)?;
  let base_eq = push_eq(&mut plan, base_left, base_right)?;
  let pred = plan.push_expr(ExprNode::And(base_eq, in_pred), ty(SqlType::Bool, true))?;
  let root = plan.push_node(PlanNode::Filter { input: cross, pred })?;
  plan.root = root;

  assert!(OptimizerPipeline::decorrelate(&mut plan));
  assert!(
    !plan
      .slot_li
      .iter()
      .any(|slot| matches!(slot, Slot::Subquery(_))),
    "rewritten IN slot must retire its subquery reference"
  );
  let PlanNode::Project { input, item_li } = plan.node(plan.root()).ok_or("missing root")? else {
    return Err("expected width-preserving Project over IN join".into());
  };
  assert_eq!(
    item_li.end - item_li.start,
    4,
    "outer width must be preserved"
  );
  let PlanNode::Join(join) = plan.node(*input).ok_or("missing join")? else {
    return Err("expected INNER join below wrapper".into());
  };
  assert_eq!(join.kind, JoinKind::Inner);
  let on = join.on.ok_or("INNER join must carry equality predicate")?;
  assert_eq!(count_eq_expr(&plan, on), 1);

  let report = OptimizerPipeline::reorder_join(&mut plan, &NoStatsCatalog);
  assert!(report.changed, "inner join component must enter reorder");
  let mut counts = TreeCounts {
    inner_join: 0,
    semi_join: 0,
    aggregate: 0,
  };
  count_tree(&plan, plan.root(), &mut counts);
  assert!(
    counts.inner_join >= 2,
    "outer relation and grouped side must join"
  );
  assert_eq!(counts.semi_join, 0);
  assert_eq!(counts.aggregate, 1);
  let _ = slot;
  Ok(())
}

#[test]
fn duplicate_in_subquery_stays_semi_join() -> TestResult {
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let outer = push_scan(&mut plan, 1, &[1, 2], None)?;
  let inner_scan = push_scan(&mut plan, 2, &[1, 2], None)?;
  let sub = push_project_col(&mut plan, inner_scan, 0)?;
  let left = push_col(&mut plan, 0)?;
  let (_, pred) = push_in_slot(&mut plan, left, sub, 1)?;
  let root = plan.push_node(PlanNode::Filter { input: outer, pred })?;
  plan.root = root;

  assert!(OptimizerPipeline::decorrelate(&mut plan));
  let PlanNode::Join(join) = plan.node(plan.root()).ok_or("missing root")? else {
    return Err("expected SEMI join".into());
  };
  assert_eq!(join.kind, JoinKind::Semi);
  assert!(matches!(
    plan.node(join.right),
    Some(PlanNode::Project { .. })
  ));
  assert!(matches!(
    join.on.and_then(|id| plan.expr_ir().node(id)),
    Some(ExprNode::Binary {
      op: BinaryOp::Eq,
      ..
    })
  ));
  Ok(())
}

#[test]
fn empty_limit_in_subquery_still_lowers_to_semi_join() -> TestResult {
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let outer = push_scan(&mut plan, 1, &[1, 2], None)?;
  let inner_scan = push_scan(&mut plan, 2, &[1, 2], None)?;
  let zero = plan.push_expr(ExprNode::Int8(0), ty(SqlType::Int8, false))?;
  let limited = plan.push_node(PlanNode::Limit {
    input: inner_scan,
    limit: Some(zero),
    offset: None,
    ties: None,
  })?;
  let sub = push_project_col(&mut plan, limited, 0)?;
  let left = push_col(&mut plan, 0)?;
  let (_, pred) = push_in_slot(&mut plan, left, sub, 1)?;
  let root = plan.push_node(PlanNode::Filter { input: outer, pred })?;
  plan.root = root;

  assert!(OptimizerPipeline::decorrelate(&mut plan));
  let PlanNode::Join(join) = plan.node(plan.root()).ok_or("missing root")? else {
    return Err("expected SEMI join for empty IN subquery".into());
  };
  assert_eq!(join.kind, JoinKind::Semi);
  Ok(())
}

#[test]
fn correlated_equality_in_lowers_to_semi_join_with_both_keys() -> TestResult {
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let outer = push_scan(&mut plan, 1, &[1, 2], None)?;
  let inner_scan = push_scan(&mut plan, 2, &[1, 2], None)?;
  let inner_k = push_col(&mut plan, 0)?;
  let outer_k = push_outer_ref(&mut plan, 1)?;
  let corr = push_eq(&mut plan, inner_k, outer_k)?;
  let filtered = plan.push_node(PlanNode::Filter {
    input: inner_scan,
    pred: corr,
  })?;
  let sub = push_project_col(&mut plan, filtered, 1)?;
  let left = push_col(&mut plan, 0)?;
  let (_, pred) = push_in_slot(&mut plan, left, sub, 1)?;
  let root = plan.push_node(PlanNode::Filter { input: outer, pred })?;
  plan.root = root;

  assert!(OptimizerPipeline::decorrelate(&mut plan));
  let PlanNode::Join(join) = plan.node(plan.root()).ok_or("missing root")? else {
    return Err("expected SEMI join for correlated IN".into());
  };
  assert_eq!(join.kind, JoinKind::Semi);
  let PlanNode::Scan(inner) = plan.node(join.right).ok_or("missing inner scan")? else {
    return Err("correlated scan should be rebuilt as right leaf".into());
  };
  assert!(
    inner.filter.is_none(),
    "correlated filter must move into ON"
  );
  let on = join.on.ok_or("SEMI join must carry ON")?;
  assert_eq!(count_eq_expr(&plan, on), 2, "membership + correlation keys");
  Ok(())
}

#[test]
fn not_in_subquery_is_not_rewritten_to_semi_join() -> TestResult {
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let outer = push_scan(&mut plan, 1, &[1, 2], None)?;
  let inner_scan = push_scan(&mut plan, 2, &[1, 2], None)?;
  let sub = push_project_col(&mut plan, inner_scan, 0)?;
  let left = push_col(&mut plan, 0)?;
  let (_, in_pred) = push_in_slot(&mut plan, left, sub, 1)?;
  let pred = plan.push_expr(ExprNode::Not(in_pred), ty(SqlType::Bool, true))?;
  let root = plan.push_node(PlanNode::Filter { input: outer, pred })?;
  plan.root = root;

  assert!(!OptimizerPipeline::decorrelate(&mut plan));
  assert!(matches!(
    plan.node(plan.root()),
    Some(PlanNode::Filter { .. })
  ));
  Ok(())
}

#[test]
fn in_subquery_selectivity_uses_membership_cardinality_not_default() -> TestResult {
  let mut plan = PlanIr::new();
  let outer = push_scan(&mut plan, 1, &[1], None)?;
  let inner_scan = push_scan(&mut plan, 2, &[1], None)?;
  let sub = push_project_col(&mut plan, inner_scan, 0)?;
  let left = push_col(&mut plan, 0)?;
  let (_, pred) = push_in_slot(&mut plan, left, sub, 1)?;
  let root = plan.push_node(PlanNode::Filter { input: outer, pred })?;
  plan.root = root;

  let mut stats = StatsCatalog::new();
  stats.insert(
    TableId::new(1),
    TableStat::new(
      1_000,
      vec![ColumnStat {
        kind: SqlType::Int8,
        numeric_prec: None,
        numeric_scale: None,
        ndv: 1_000,
        null_frac: 0.0,
        histogram: None,
        byte_histogram: None,
        top_n: None,
        correlation: 0.0,
        sketch: None,
      }],
    ),
  );
  stats.insert(
    TableId::new(2),
    TableStat::new(
      50,
      vec![ColumnStat {
        kind: SqlType::Int8,
        numeric_prec: None,
        numeric_scale: None,
        ndv: 50,
        null_frac: 0.0,
        histogram: None,
        byte_histogram: None,
        top_n: None,
        correlation: 0.0,
        sketch: None,
      }],
    ),
  );
  let cost = OptimizerPipeline::estimate_cost(&plan.as_ref(), plan.root, &stats, None);
  let filter = cost.get(&plan.root).ok_or("missing filter cost")?;
  let expected = 50.0;
  assert!(
    (filter.row_cnt - expected).abs() < 1.0,
    "expected membership selectivity ~{expected} rows, got {}",
    filter.row_cnt
  );
  assert!(
    filter.row_cnt < 1_000.0 * 0.33,
    "must not fall back to the 0.33 default selectivity"
  );
  Ok(())
}

#[test]
fn rl8_01_subquery_key_unique_requires_full_key_coverage() -> TestResult {
  type SubqueryBuilder = fn(&mut PlanIr) -> TestResult<(PlanId, Vec<ExprId>)>;

  fn build_plan(build_sub: SubqueryBuilder) -> TestResult<PlanIr> {
    let mut plan = PlanIr::new();
    plan.stmt_kind = StmtKind::Select;
    let outer = push_scan(&mut plan, 1, &[1, 2], None)?;
    let (sub_plan, left_cols) = build_sub(&mut plan)?;
    let l_start = u32::try_from(plan.expr_arg_li.len())?;
    let left_len = u32::try_from(left_cols.len())?;
    plan.expr_arg_li.extend(left_cols);
    let slot = plan.push_slot(Slot::Subquery(SubqueryRef {
      plan: sub_plan,
      kind: SubqueryKind::In,
      left_li: l_start..l_start + left_len,
      elem_ty: SqlType::Int8,
    }))?;
    let pred = plan.push_expr(ExprNode::Param(slot), ty(SqlType::Bool, true))?;
    let root = plan.push_node(PlanNode::Filter { input: outer, pred })?;
    plan.root = root;
    Ok(plan)
  }

  fn project_slots(plan: &mut PlanIr, input: PlanId, slots: &[u32]) -> TestResult<PlanId> {
    let start = u32::try_from(plan.project_item_li.len())?;
    for &s in slots {
      let expr = push_col(plan, s)?;
      plan.push_project_item(ProjectItem { expr, name_id: 0 })?;
    }
    let end = u32::try_from(plan.project_item_li.len())?;
    Ok(plan.push_node(PlanNode::Project {
      input,
      item_li: start..end,
    })?)
  }

  fn grouped_two_cols(plan: &mut PlanIr) -> TestResult<PlanId> {
    let scan = push_scan(plan, 2, &[1, 2], None)?;
    let g_start = u32::try_from(plan.expr_ref_li.len())?;
    for slot in [0_u32, 1_u32] {
      let expr = push_col(plan, slot)?;
      plan.push_expr_ref(expr)?;
    }
    let g_end = u32::try_from(plan.expr_ref_li.len())?;
    Ok(plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
      input: scan,
      group_li: g_start..g_end,
      agg_li: 0..0,
      having: None,
      grouping_set_li: Vec::new(),
    })))?)
  }

  // 1. `t.k IN (SELECT a FROM s GROUP BY a, b)` -> stays Semi (1 of 2 group cols).
  let mut grp_partial = build_plan(|p| {
    let agg = grouped_two_cols(p)?;
    let sub = project_slots(p, agg, &[0])?;
    let lhs = push_col(p, 0)?;
    Ok((sub, vec![lhs]))
  })?;
  assert!(OptimizerPipeline::decorrelate(&mut grp_partial));
  assert!(matches!(
    grp_partial.node(grp_partial.root()),
    Some(PlanNode::Join(j)) if j.kind == JoinKind::Semi
  ));

  // 2. `t.k IN (SELECT a FROM (SELECT DISTINCT a, b FROM s) d)` -> stays Semi.
  let mut distinct_partial = build_plan(|p| {
    let scan = push_scan(p, 2, &[1, 2], None)?;
    let dist = p.push_node(PlanNode::Distinct {
      input: scan,
      on_li: 0..0,
    })?;
    let sub = project_slots(p, dist, &[0])?;
    let lhs = push_col(p, 0)?;
    Ok((sub, vec![lhs]))
  })?;
  assert!(OptimizerPipeline::decorrelate(&mut distinct_partial));
  assert!(matches!(
    distinct_partial.node(distinct_partial.root()),
    Some(PlanNode::Join(j)) if j.kind == JoinKind::Semi
  ));

  // 3. `(t.a, t.b) IN (SELECT a, a FROM s GROUP BY a, b)` -> stays Semi (repeated slot).
  let mut grp_dup_slot = build_plan(|p| {
    let agg = grouped_two_cols(p)?;
    let sub = project_slots(p, agg, &[0, 0])?;
    let l0 = push_col(p, 0)?;
    let l1 = push_col(p, 1)?;
    Ok((sub, vec![l0, l1]))
  })?;
  assert!(OptimizerPipeline::decorrelate(&mut grp_dup_slot));
  assert!(matches!(
    grp_dup_slot.node(grp_dup_slot.root()),
    Some(PlanNode::Join(j)) if j.kind == JoinKind::Semi
  ));

  fn lowered_join_kind(plan: &PlanIr) -> Option<JoinKind> {
    match plan.node(plan.root())? {
      PlanNode::Join(j) => Some(j.kind),
      PlanNode::Project { input, .. } => match plan.node(*input)? {
        PlanNode::Join(j) => Some(j.kind),
        _ => None,
      },
      _ => None,
    }
  }

  // 4. Positive controls: full key coverage promotes to Inner.
  let mut grp_full = build_plan(|p| {
    let agg = grouped_two_cols(p)?;
    let sub = project_slots(p, agg, &[0, 1])?;
    let l0 = push_col(p, 0)?;
    let l1 = push_col(p, 1)?;
    Ok((sub, vec![l0, l1]))
  })?;
  assert!(OptimizerPipeline::decorrelate(&mut grp_full));
  assert_eq!(lowered_join_kind(&grp_full), Some(JoinKind::Inner));

  let mut distinct_full = build_plan(|p| {
    let scan = push_scan(p, 2, &[1, 2], None)?;
    let dist = p.push_node(PlanNode::Distinct {
      input: scan,
      on_li: 0..0,
    })?;
    let sub = project_slots(p, dist, &[0, 1])?;
    let l0 = push_col(p, 0)?;
    let l1 = push_col(p, 1)?;
    Ok((sub, vec![l0, l1]))
  })?;
  assert!(OptimizerPipeline::decorrelate(&mut distinct_full));
  assert_eq!(lowered_join_kind(&distinct_full), Some(JoinKind::Inner));

  let mut grp_swapped = build_plan(|p| {
    let agg = grouped_two_cols(p)?;
    let sub = project_slots(p, agg, &[1, 0])?;
    let l0 = push_col(p, 0)?;
    let l1 = push_col(p, 1)?;
    Ok((sub, vec![l0, l1]))
  })?;
  assert!(OptimizerPipeline::decorrelate(&mut grp_swapped));
  assert_eq!(lowered_join_kind(&grp_swapped), Some(JoinKind::Inner));

  Ok(())
}
