//! Unit tests for eager partial aggregation pushdown in
//! `OptimizerPipeline::reorder_join`.

use std::error;

use anydb_base::{ColId, SqlType, TableId};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_plan::{
  NoStatsCatalog, StatsCatalog,
  ir::{
    AggFunc, AggItem, AggregateNode, ExprTy, JoinNode, PlanId, PlanIr, PlanNode, ProjectItem,
    ScanNode, Slot,
  },
  opt::{ColumnStat, OptimizerPipeline, TableStat},
};
use anydb_sql_ir::JoinKind;

type TestResult = Result<(), Box<dyn error::Error>>;

const BOOL_TY: ExprTy = ExprTy {
  sql_type: SqlType::Bool,
  nullable: true,
};
const INT8_TY: ExprTy = ExprTy {
  sql_type: SqlType::Int8,
  nullable: true,
};
const INT4_TY: ExprTy = ExprTy {
  sql_type: SqlType::Int4,
  nullable: true,
};

fn col_stat(kind: SqlType, ndv: u64) -> ColumnStat {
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

fn push_scan(
  plan: &mut PlanIr,
  table_id: u64,
  col_cnt: u32,
) -> Result<PlanId, Box<dyn error::Error>> {
  let start = u32::try_from(plan.col_ref_li.len())?;
  for idx in 1..=col_cnt {
    plan.push_col_ref(ColId::new(idx))?;
  }
  let end = u32::try_from(plan.col_ref_li.len())?;
  Ok(plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(table_id),
    schema_sig: 1,
    scope_id: None,
    col_li: start..end,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: Default::default(),
    order_li: Vec::new(),
  })))?)
}

fn push_join(
  plan: &mut PlanIr,
  kind: JoinKind,
  left: PlanId,
  right: PlanId,
  on: Option<ExprId>,
) -> Result<PlanId, Box<dyn error::Error>> {
  Ok(plan.push_node(PlanNode::Join(JoinNode {
    kind,
    left,
    right,
    on,
  }))?)
}

fn eq_cols(plan: &mut PlanIr, left: u32, right: u32) -> Result<ExprId, Box<dyn error::Error>> {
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

fn set_select_root(plan: &mut PlanIr, root: PlanId) {
  plan.root = root;
}

type AggSpecItem = (AggFunc, Option<ExprId>, bool);

fn push_agg_node(
  plan: &mut PlanIr,
  input: PlanId,
  group_slots: &[u32],
  aggs: &[AggSpecItem],
) -> Result<PlanId, Box<dyn error::Error>> {
  let gs = plan.mark_expr_ref();
  for &slot in group_slots {
    let e = plan.push_expr(ExprNode::Column(slot), INT8_TY)?;
    plan.push_expr_ref(e)?;
  }
  let group_li = plan.range_tail(gs)?;

  let am = plan.mark_agg_ref();
  for &(func, arg, distinct) in aggs {
    let idx = plan.push_agg_item(AggItem {
      func,
      arg,
      delim: None,
      distinct,
      filter: None,
      order_li: 0..0,
      within_group_dir: None,
    })?;
    plan.push_agg_ref(idx)?;
  }
  let agg_li = plan.agg_range_tail(am)?;

  Ok(plan.push_node(PlanNode::Aggregate(Box::new(AggregateNode {
    input,
    group_li,
    agg_li,
    having: None,
    grouping_set_li: Vec::new(),
  })))?)
}

fn count_agg_nodes(plan: &PlanIr, root: PlanId) -> usize {
  let mut cnt = 0usize;
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    match plan.node(id) {
      Some(PlanNode::Aggregate(agg)) => {
        cnt += 1;
        stack.push(agg.input);
      }
      Some(PlanNode::Join(j)) => {
        stack.push(j.left);
        stack.push(j.right);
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
  cnt
}

fn scan_has_partial_agg(plan: &PlanIr, root: PlanId, table_id: u64) -> bool {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    match plan.node(id) {
      Some(PlanNode::Aggregate(agg)) => {
        let mut inner = vec![agg.input];
        while let Some(sub) = inner.pop() {
          match plan.node(sub) {
            Some(PlanNode::Scan(s)) if s.table_id.get() == table_id => return true,
            Some(PlanNode::Filter { input, .. } | PlanNode::Project { input, .. }) => {
              inner.push(*input)
            }
            _ => {}
          }
        }
        stack.push(agg.input);
      }
      Some(PlanNode::Join(j)) => {
        stack.push(j.left);
        stack.push(j.right);
      }
      Some(PlanNode::Filter { input, .. } | PlanNode::Project { input, .. }) => {
        stack.push(*input);
      }
      _ => {}
    }
  }
  false
}

#[test]
fn eager_partial_agg_pushes_to_fact_in_star_and_multiway_join() -> TestResult {
  let mut stats = StatsCatalog::new();
  stats.insert(
    TableId::new(1),
    TableStat::new(
      100_000,
      vec![col_stat(SqlType::Int8, 10), col_stat(SqlType::Int4, 500)],
    ),
  );
  stats.insert(
    TableId::new(2),
    TableStat::new(
      100,
      vec![col_stat(SqlType::Int8, 100), col_stat(SqlType::Int8, 50)],
    ),
  );
  stats.insert(
    TableId::new(3),
    TableStat::new(
      50,
      vec![col_stat(SqlType::Int8, 50), col_stat(SqlType::Int8, 25)],
    ),
  );

  let mut plan = PlanIr::default();
  let fact = push_scan(&mut plan, 1, 2)?;
  let dim1 = push_scan(&mut plan, 2, 2)?;
  let dim2 = push_scan(&mut plan, 3, 2)?;
  let on1 = eq_cols(&mut plan, 0, 2)?;
  let j1 = push_join(&mut plan, JoinKind::Inner, fact, dim1, Some(on1))?;
  let on2 = eq_cols(&mut plan, 0, 4)?;
  let j2 = push_join(&mut plan, JoinKind::Inner, j1, dim2, Some(on2))?;

  let fv = plan.push_expr(ExprNode::Column(1), INT4_TY)?;
  let agg = push_agg_node(
    &mut plan,
    j2,
    &[5],
    &[
      (AggFunc::Count, None, false),
      (AggFunc::Sum, Some(fv), false),
      (AggFunc::Min, Some(fv), false),
      (AggFunc::Max, Some(fv), false),
    ],
  )?;
  set_select_root(&mut plan, agg);

  OptimizerPipeline::reorder_join(&mut plan, &stats);
  assert_eq!(count_agg_nodes(&plan, plan.root), 2);
  assert!(scan_has_partial_agg(&plan, plan.root, 1));
  assert!(!scan_has_partial_agg(&plan, plan.root, 2));
  assert!(!scan_has_partial_agg(&plan, plan.root, 3));
  assert!(matches!(
    plan.node(plan.root),
    Some(PlanNode::Project { .. })
  ));
  Ok(())
}

#[test]
fn partial_agg_pushdown_guards_outer_join_and_non_decomposable_aggs() -> TestResult {
  let mut stats = StatsCatalog::new();
  stats.insert(
    TableId::new(1),
    TableStat::new(
      100_000,
      vec![col_stat(SqlType::Int8, 20), col_stat(SqlType::Int8, 500)],
    ),
  );
  stats.insert(
    TableId::new(2),
    TableStat::new(
      50,
      vec![col_stat(SqlType::Int8, 50), col_stat(SqlType::Int8, 5)],
    ),
  );

  // Nullable side of LEFT JOIN allows plain-col MIN, refuses computed SUM(col + 1).
  let mut plan_plain = PlanIr::default();
  let dim = push_scan(&mut plan_plain, 2, 2)?;
  let fact = push_scan(&mut plan_plain, 1, 2)?;
  let on = eq_cols(&mut plan_plain, 0, 2)?;
  let lj = push_join(&mut plan_plain, JoinKind::Left, dim, fact, Some(on))?;
  let f_val = plan_plain.push_expr(ExprNode::Column(3), INT8_TY)?;
  let agg1 = push_agg_node(
    &mut plan_plain,
    lj,
    &[0],
    &[(AggFunc::Min, Some(f_val), false)],
  )?;
  set_select_root(&mut plan_plain, agg1);
  OptimizerPipeline::reorder_join(&mut plan_plain, &stats);
  assert!(scan_has_partial_agg(&plan_plain, plan_plain.root, 1));

  let mut plan_expr = PlanIr::default();
  let dim = push_scan(&mut plan_expr, 2, 2)?;
  let fact = push_scan(&mut plan_expr, 1, 2)?;
  let on = eq_cols(&mut plan_expr, 0, 2)?;
  let lj = push_join(&mut plan_expr, JoinKind::Left, dim, fact, Some(on))?;
  let fv = plan_expr.push_expr(ExprNode::Column(3), INT8_TY)?;
  let one = plan_expr.push_expr(ExprNode::Int8(1), INT8_TY)?;
  let plus = plan_expr.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: fv,
      right: one,
    },
    INT8_TY,
  )?;
  let agg2 = push_agg_node(
    &mut plan_expr,
    lj,
    &[0],
    &[(AggFunc::Sum, Some(plus), false)],
  )?;
  set_select_root(&mut plan_expr, agg2);
  OptimizerPipeline::reorder_join(&mut plan_expr, &stats);
  assert_eq!(count_agg_nodes(&plan_expr, plan_expr.root), 1);

  for &(distinct, func, join_kind, with_stats) in &[
    (true, AggFunc::Count, JoinKind::Inner, true),
    (false, AggFunc::Avg, JoinKind::Inner, true),
    (false, AggFunc::Count, JoinKind::Full, true),
    (false, AggFunc::Count, JoinKind::Inner, false),
  ] {
    let mut p = PlanIr::default();
    let f = push_scan(&mut p, 1, 2)?;
    let d = push_scan(&mut p, 2, 2)?;
    let on = eq_cols(&mut p, 0, 2)?;
    let j = push_join(&mut p, join_kind, f, d, Some(on))?;
    let fv = p.push_expr(ExprNode::Column(1), INT8_TY)?;
    let agg = push_agg_node(&mut p, j, &[2], &[(func, Some(fv), distinct)])?;
    set_select_root(&mut p, agg);
    if with_stats {
      OptimizerPipeline::reorder_join(&mut p, &stats);
    } else {
      OptimizerPipeline::reorder_join(&mut p, &NoStatsCatalog);
    }
    assert_eq!(count_agg_nodes(&p, p.root), 1);
  }
  Ok(())
}

#[test]
fn using_project_bypass_and_distinct_side_count_sum_exclusion() -> TestResult {
  let mut stats = StatsCatalog::new();
  stats.insert(
    TableId::new(1),
    TableStat::new(
      100_000,
      vec![col_stat(SqlType::Int8, 10), col_stat(SqlType::Int8, 500)],
    ),
  );
  stats.insert(
    TableId::new(2),
    TableStat::new(
      50_000,
      vec![col_stat(SqlType::Int8, 10), col_stat(SqlType::Int8, 500)],
    ),
  );

  // Aggregate -> Project([k = left.k, v = left.v]) -> InnerJoin pushes partial agg.
  let mut p = PlanIr::default();
  let t1 = push_scan(&mut p, 1, 2)?;
  let t2 = push_scan(&mut p, 2, 2)?;
  let on = eq_cols(&mut p, 0, 2)?;
  let j = push_join(&mut p, JoinKind::Inner, t1, t2, Some(on))?;
  let c0 = p.push_expr(ExprNode::Column(0), INT8_TY)?;
  let c1 = p.push_expr(ExprNode::Column(1), INT8_TY)?;
  let ps = p.mark_project_item();
  p.push_project_item(ProjectItem {
    expr: c0,
    name_id: 0,
  })?;
  p.push_project_item(ProjectItem {
    expr: c1,
    name_id: 0,
  })?;
  let pi = p.project_range_tail(ps)?;
  let proj = p.push_node(PlanNode::Project {
    input: j,
    item_li: pi,
  })?;
  let av = p.push_expr(ExprNode::Column(1), INT8_TY)?;
  let agg = push_agg_node(&mut p, proj, &[0], &[(AggFunc::Sum, Some(av), false)])?;
  set_select_root(&mut p, agg);
  OptimizerPipeline::reorder_join(&mut p, &stats);
  assert_eq!(count_agg_nodes(&p, p.root), 2);
  assert!(scan_has_partial_agg(&p, p.root, 1));

  // Mutual exclusion: COUNT(t1.v) + SUM(t2.v) across both join sides MUST NOT
  // push COUNT/SUM onto both sides simultaneously.
  let mut p2 = PlanIr::default();
  let s1 = push_scan(&mut p2, 1, 2)?;
  let s2 = push_scan(&mut p2, 2, 2)?;
  let on2 = eq_cols(&mut p2, 0, 2)?;
  let j2 = push_join(&mut p2, JoinKind::Inner, s1, s2, Some(on2))?;
  let v1 = p2.push_expr(ExprNode::Column(1), INT8_TY)?;
  let v2 = p2.push_expr(ExprNode::Column(3), INT8_TY)?;
  let agg2 = push_agg_node(
    &mut p2,
    j2,
    &[0],
    &[
      (AggFunc::Count, Some(v1), false),
      (AggFunc::Sum, Some(v2), false),
    ],
  )?;
  set_select_root(&mut p2, agg2);
  OptimizerPipeline::reorder_join(&mut p2, &stats);
  assert_eq!(count_agg_nodes(&p2, p2.root), 1);
  assert!(
    !scan_has_partial_agg(&p2, p2.root, 1) || !scan_has_partial_agg(&p2, p2.root, 2),
    "COUNT and SUM must not both push onto different join sides"
  );
  let _ = Slot::Literal;
  Ok(())
}

#[test]
fn unpushable_count_or_sum_blocks_partial_agg_on_other_aggs() -> TestResult {
  let mut stats = StatsCatalog::new();
  stats.insert(
    TableId::new(1),
    TableStat::new(
      100_000,
      vec![col_stat(SqlType::Int8, 10), col_stat(SqlType::Int8, 50)],
    ),
  );
  stats.insert(
    TableId::new(2),
    TableStat::new(
      50_000,
      vec![col_stat(SqlType::Int8, 10), col_stat(SqlType::Int8, 50)],
    ),
  );

  // 1 & 2: COUNT(t1.v) or MIN(t1.v) paired with cross-join SUM(t1.v + t2.v) MUST stay unpushed.
  for first_func in [AggFunc::Count, AggFunc::Min] {
    let mut p = PlanIr::default();
    let t1 = push_scan(&mut p, 1, 2)?;
    let t2 = push_scan(&mut p, 2, 2)?;
    let on = eq_cols(&mut p, 0, 2)?;
    let j = push_join(&mut p, JoinKind::Inner, t1, t2, Some(on))?;
    let v1 = p.push_expr(ExprNode::Column(1), INT8_TY)?;
    let v2 = p.push_expr(ExprNode::Column(3), INT8_TY)?;
    let cross_sum = p.push_expr(
      ExprNode::Binary {
        op: BinaryOp::Add,
        left: v1,
        right: v2,
      },
      INT8_TY,
    )?;
    let agg = push_agg_node(
      &mut p,
      j,
      &[0],
      &[
        (first_func, Some(v1), false),
        (AggFunc::Sum, Some(cross_sum), false),
      ],
    )?;
    set_select_root(&mut p, agg);
    OptimizerPipeline::reorder_join(&mut p, &stats);
    assert_eq!(count_agg_nodes(&p, p.root), 1);
  }

  // 3. MIN(dim.v) + SUM(COALESCE(fact.v, 0)) on `dim LEFT JOIN fact`: nullable-side
  // SUM(COALESCE(...)) is unpushable, so dim side MUST NOT fold duplicate dim rows.
  let mut p_left = PlanIr::default();
  let dim = push_scan(&mut p_left, 1, 2)?;
  let fact = push_scan(&mut p_left, 2, 2)?;
  let on = eq_cols(&mut p_left, 0, 2)?;
  let lj = push_join(&mut p_left, JoinKind::Left, dim, fact, Some(on))?;
  let dv = p_left.push_expr(ExprNode::Column(1), INT8_TY)?;
  let fv = p_left.push_expr(ExprNode::Column(3), INT8_TY)?;
  let zero = p_left.push_expr(ExprNode::Int8(0), INT8_TY)?;
  let start = p_left.mark_expr_arg();
  p_left.push_expr_arg(fv)?;
  p_left.push_expr_arg(zero)?;
  let rng = p_left.expr_arg_range_tail(start)?;
  let coal = p_left.push_expr(ExprNode::Coalesce(rng), INT8_TY)?;
  let agg = push_agg_node(
    &mut p_left,
    lj,
    &[0],
    &[
      (AggFunc::Min, Some(dv), false),
      (AggFunc::Sum, Some(coal), false),
    ],
  )?;
  set_select_root(&mut p_left, agg);
  OptimizerPipeline::reorder_join(&mut p_left, &stats);
  assert_eq!(count_agg_nodes(&p_left, p_left.root), 1);
  Ok(())
}

#[test]
fn partial_agg_skips_join_with_disjunctive_residual_filter() -> TestResult {
  let mut stats = StatsCatalog::new();
  stats.insert(
    TableId::new(1),
    TableStat::new(
      100_000,
      vec![col_stat(SqlType::Int8, 10), col_stat(SqlType::Int4, 500)],
    ),
  );
  stats.insert(
    TableId::new(2),
    TableStat::new(
      100,
      vec![col_stat(SqlType::Int8, 100), col_stat(SqlType::Int8, 50)],
    ),
  );

  let mut plan = PlanIr::default();
  let fact = push_scan(&mut plan, 1, 2)?;
  let dim = push_scan(&mut plan, 2, 2)?;
  let eq = eq_cols(&mut plan, 0, 2)?;
  let left = eq_cols(&mut plan, 1, 2)?;
  let right = eq_cols(&mut plan, 0, 3)?;
  let disj = plan.push_expr(ExprNode::Or(left, right), BOOL_TY)?;
  let on = plan.push_expr(ExprNode::And(eq, disj), BOOL_TY)?;
  let join = push_join(&mut plan, JoinKind::Inner, fact, dim, Some(on))?;
  let fv = plan.push_expr(ExprNode::Column(1), INT4_TY)?;
  let agg = push_agg_node(&mut plan, join, &[], &[(AggFunc::Sum, Some(fv), false)])?;
  set_select_root(&mut plan, agg);

  OptimizerPipeline::reorder_join(&mut plan, &stats);
  assert_eq!(count_agg_nodes(&plan, plan.root), 1);
  Ok(())
}

#[test]
fn r10p3_computed_sum_expression_stays_unpushed() -> TestResult {
  let mut stats = StatsCatalog::new();
  stats.insert(
    TableId::new(1),
    TableStat::new(
      100_000,
      vec![col_stat(SqlType::Int8, 10), col_stat(SqlType::Int8, 500)],
    ),
  );
  stats.insert(
    TableId::new(2),
    TableStat::new(
      50_000,
      vec![col_stat(SqlType::Int8, 10), col_stat(SqlType::Int8, 50)],
    ),
  );

  let mut plan = PlanIr::default();
  let fact = push_scan(&mut plan, 1, 2)?;
  let dim = push_scan(&mut plan, 2, 2)?;
  let on = eq_cols(&mut plan, 0, 2)?;
  let join = push_join(&mut plan, JoinKind::Inner, fact, dim, Some(on))?;
  let v = plan.push_expr(ExprNode::Column(1), INT8_TY)?;
  let one = plan.push_expr(ExprNode::Int4(1), INT4_TY)?;
  let plus = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Add,
      left: v,
      right: one,
    },
    INT8_TY,
  )?;
  let agg = push_agg_node(
    &mut plan,
    join,
    &[0],
    &[(AggFunc::Sum, Some(plus), false)],
  )?;
  set_select_root(&mut plan, agg);
  OptimizerPipeline::reorder_join(&mut plan, &stats);
  assert_eq!(count_agg_nodes(&plan, plan.root), 1);
  assert!(!scan_has_partial_agg(&plan, plan.root, 1));
  Ok(())
}
