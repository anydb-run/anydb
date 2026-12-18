//! Unit tests for outer-to-inner join null-rejection simplification and eager
//! partial aggregation pushdown in `OptimizerPipeline::reorder_join`.

use std::error;

use anydb_base::{ColId, SqlType, TableId};
use anydb_expr::{BinaryOp, ExprId, ExprNode, FuncId, UnaryOp};
use anydb_plan::{
  NoStatsCatalog, StatsCatalog,
  ir::{ExprTy, JoinNode, PlanId, PlanIr, PlanNode, ProjectItem, ScanNode},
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
const TEXT_TY: ExprTy = ExprTy {
  sql_type: SqlType::Text,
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

fn col_eq_int(plan: &mut PlanIr, slot: u32, val: i64) -> Result<ExprId, Box<dyn error::Error>> {
  let c = plan.push_expr(ExprNode::Column(slot), INT8_TY)?;
  let k = plan.push_expr(ExprNode::Int8(val), INT8_TY)?;
  Ok(plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: c,
      right: k,
    },
    BOOL_TY,
  )?)
}

fn set_select_root(plan: &mut PlanIr, root: PlanId) {
  plan.root = root;
}

fn collect_join_kinds(plan: &PlanIr, root: PlanId, out: &mut Vec<JoinKind>) {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    match plan.node(id) {
      Some(PlanNode::Join(j)) => {
        out.push(j.kind);
        stack.push(j.right);
        stack.push(j.left);
      }
      Some(
        PlanNode::Filter { input, .. }
        | PlanNode::Project { input, .. }
        | PlanNode::Sort { input, .. }
        | PlanNode::Limit { input, .. }
        | PlanNode::Distinct { input, .. },
      ) => stack.push(*input),
      Some(PlanNode::Aggregate(agg)) => stack.push(agg.input),
      _ => {}
    }
  }
}

fn build_left_join_with_filter(
  make_pred: impl FnOnce(&mut PlanIr) -> Result<ExprId, Box<dyn error::Error>>,
) -> Result<PlanIr, Box<dyn error::Error>> {
  let mut plan = PlanIr::default();
  let left = push_scan(&mut plan, 1, 2)?;
  let right = push_scan(&mut plan, 2, 2)?;
  let on = eq_cols(&mut plan, 0, 2)?;
  let join = push_join(&mut plan, JoinKind::Left, left, right, Some(on))?;
  let pred = make_pred(&mut plan)?;
  let filter = plan.push_node(PlanNode::Filter { input: join, pred })?;
  set_select_root(&mut plan, filter);
  Ok(plan)
}

#[test]
fn left_join_simplified_to_inner_and_reordered() -> TestResult {
  let mut stats = StatsCatalog::new();
  stats.insert(
    TableId::new(1),
    TableStat::new(
      100_000,
      vec![col_stat(SqlType::Int8, 1_000), col_stat(SqlType::Int8, 100)],
    ),
  );
  stats.insert(
    TableId::new(2),
    TableStat::new(
      5_000,
      vec![col_stat(SqlType::Int8, 1_000), col_stat(SqlType::Int8, 500)],
    ),
  );
  stats.insert(
    TableId::new(3),
    TableStat::new(10, vec![col_stat(SqlType::Int8, 10)]),
  );

  let mut plan = PlanIr::default();
  let big = push_scan(&mut plan, 1, 2)?;
  let med = push_scan(&mut plan, 2, 2)?;
  let small = push_scan(&mut plan, 3, 1)?;
  let on_bm = eq_cols(&mut plan, 0, 2)?;
  let j_bm = push_join(&mut plan, JoinKind::Left, big, med, Some(on_bm))?;
  let on_ms = eq_cols(&mut plan, 2, 4)?;
  let j_top = push_join(&mut plan, JoinKind::Inner, j_bm, small, Some(on_ms))?;
  set_select_root(&mut plan, j_top);

  OptimizerPipeline::reorder_join(&mut plan, &stats);
  let mut kinds = Vec::new();
  collect_join_kinds(&plan, plan.root, &mut kinds);
  assert_eq!(kinds, vec![JoinKind::Inner, JoinKind::Inner]);
  Ok(())
}

#[test]
fn right_and_full_join_simplification_cases() -> TestResult {
  // RIGHT JOIN with upper `left.col IS NOT NULL` -> INNER JOIN.
  let mut plan = PlanIr::default();
  let l = push_scan(&mut plan, 1, 2)?;
  let r = push_scan(&mut plan, 2, 2)?;
  let on = eq_cols(&mut plan, 0, 2)?;
  let j = push_join(&mut plan, JoinKind::Right, l, r, Some(on))?;
  let l_col = plan.push_expr(ExprNode::Column(1), INT8_TY)?;
  let is_nn = plan.push_expr(
    ExprNode::Unary {
      op: UnaryOp::IsNotNull,
      arg: l_col,
    },
    BOOL_TY,
  )?;
  let filter = plan.push_node(PlanNode::Filter {
    input: j,
    pred: is_nn,
  })?;
  set_select_root(&mut plan, filter);
  OptimizerPipeline::reorder_join(&mut plan, &NoStatsCatalog);
  let mut kinds = Vec::new();
  collect_join_kinds(&plan, plan.root, &mut kinds);
  assert_eq!(kinds, vec![JoinKind::Inner]);

  // FULL JOIN with `WHERE right.x = 7` -> RIGHT JOIN (left remains nullable).
  let mut plan_r = PlanIr::default();
  let l = push_scan(&mut plan_r, 1, 2)?;
  let r = push_scan(&mut plan_r, 2, 2)?;
  let on = eq_cols(&mut plan_r, 0, 2)?;
  let fj = push_join(&mut plan_r, JoinKind::Full, l, r, Some(on))?;
  let pred = col_eq_int(&mut plan_r, 3, 7)?;
  let f = plan_r.push_node(PlanNode::Filter { input: fj, pred })?;
  set_select_root(&mut plan_r, f);
  OptimizerPipeline::reorder_join(&mut plan_r, &NoStatsCatalog);
  kinds.clear();
  collect_join_kinds(&plan_r, plan_r.root, &mut kinds);
  assert_eq!(kinds, vec![JoinKind::Right]);

  // FULL JOIN with `WHERE left.x = 7` -> LEFT JOIN (right remains nullable).
  let mut plan_l = PlanIr::default();
  let l = push_scan(&mut plan_l, 1, 2)?;
  let r = push_scan(&mut plan_l, 2, 2)?;
  let on = eq_cols(&mut plan_l, 0, 2)?;
  let fj = push_join(&mut plan_l, JoinKind::Full, l, r, Some(on))?;
  let pred = col_eq_int(&mut plan_l, 1, 7)?;
  let f = plan_l.push_node(PlanNode::Filter { input: fj, pred })?;
  set_select_root(&mut plan_l, f);
  OptimizerPipeline::reorder_join(&mut plan_l, &NoStatsCatalog);
  kinds.clear();
  collect_join_kinds(&plan_l, plan_l.root, &mut kinds);
  assert_eq!(kinds, vec![JoinKind::Left]);

  // FULL JOIN with `WHERE left.x = 7 AND right.x = 8` -> INNER JOIN.
  let mut plan_i = PlanIr::default();
  let l = push_scan(&mut plan_i, 1, 2)?;
  let r = push_scan(&mut plan_i, 2, 2)?;
  let on = eq_cols(&mut plan_i, 0, 2)?;
  let fj = push_join(&mut plan_i, JoinKind::Full, l, r, Some(on))?;
  let p1 = col_eq_int(&mut plan_i, 1, 7)?;
  let p2 = col_eq_int(&mut plan_i, 3, 8)?;
  let both = plan_i.push_expr(ExprNode::And(p1, p2), BOOL_TY)?;
  let f = plan_i.push_node(PlanNode::Filter {
    input: fj,
    pred: both,
  })?;
  set_select_root(&mut plan_i, f);
  OptimizerPipeline::reorder_join(&mut plan_i, &NoStatsCatalog);
  kinds.clear();
  collect_join_kinds(&plan_i, plan_i.root, &mut kinds);
  assert_eq!(kinds, vec![JoinKind::Inner]);
  Ok(())
}

#[test]
fn nested_on_condition_simplifies_inner_nullable_outer_join_only() -> TestResult {
  // `a LEFT JOIN (b LEFT JOIN c ON b.id = c.id) ON b.id = a.id AND c.x = 5`
  // simplifies `b LEFT JOIN c` to `INNER`, while keeping `a LEFT JOIN (...)` as `LEFT`.
  let mut plan = PlanIr::default();
  let a = push_scan(&mut plan, 1, 2)?;
  let b = push_scan(&mut plan, 2, 2)?;
  let c = push_scan(&mut plan, 3, 2)?;
  let bc_on = eq_cols(&mut plan, 0, 2)?;
  let j_bc = push_join(&mut plan, JoinKind::Left, b, c, Some(bc_on))?;
  let ab_on = eq_cols(&mut plan, 0, 2)?;
  let c_eq = col_eq_int(&mut plan, 5, 5)?;
  let top_on = plan.push_expr(ExprNode::And(ab_on, c_eq), BOOL_TY)?;
  let j_top = push_join(&mut plan, JoinKind::Left, a, j_bc, Some(top_on))?;
  set_select_root(&mut plan, j_top);
  OptimizerPipeline::reorder_join(&mut plan, &NoStatsCatalog);
  let mut kinds = Vec::new();
  collect_join_kinds(&plan, plan.root, &mut kinds);
  assert_eq!(kinds, vec![JoinKind::Left, JoinKind::Inner]);

  // `(a LEFT JOIN b) LEFT JOIN c ON b.id = c.id` MUST keep both `LEFT`.
  let mut plan2 = PlanIr::default();
  let a = push_scan(&mut plan2, 1, 2)?;
  let b = push_scan(&mut plan2, 2, 2)?;
  let c = push_scan(&mut plan2, 3, 2)?;
  let ab_on = eq_cols(&mut plan2, 0, 2)?;
  let j_ab = push_join(&mut plan2, JoinKind::Left, a, b, Some(ab_on))?;
  let bc_on = eq_cols(&mut plan2, 2, 4)?;
  let j_top2 = push_join(&mut plan2, JoinKind::Left, j_ab, c, Some(bc_on))?;
  set_select_root(&mut plan2, j_top2);
  OptimizerPipeline::reorder_join(&mut plan2, &NoStatsCatalog);
  kinds.clear();
  collect_join_kinds(&plan2, plan2.root, &mut kinds);
  assert_eq!(kinds, vec![JoinKind::Left, JoinKind::Left]);
  Ok(())
}

#[test]
fn using_project_and_limit_barrier_handling() -> TestResult {
  // Filter(proj_col_0 = 5) -> Project([right.id]) -> LeftJoin => simplifies to InnerJoin.
  let mut plan = PlanIr::default();
  let l = push_scan(&mut plan, 1, 2)?;
  let r = push_scan(&mut plan, 2, 2)?;
  let on = eq_cols(&mut plan, 0, 2)?;
  let lj = push_join(&mut plan, JoinKind::Left, l, r, Some(on))?;
  let r_col = plan.push_expr(ExprNode::Column(2), INT8_TY)?;
  let p_start = plan.mark_project_item();
  plan.push_project_item(ProjectItem {
    expr: r_col,
    name_id: 0,
  })?;
  let item_li = plan.project_range_tail(p_start)?;
  let proj = plan.push_node(PlanNode::Project { input: lj, item_li })?;
  let pred = col_eq_int(&mut plan, 0, 5)?;
  let filter = plan.push_node(PlanNode::Filter { input: proj, pred })?;
  set_select_root(&mut plan, filter);
  OptimizerPipeline::reorder_join(&mut plan, &NoStatsCatalog);
  let mut kinds = Vec::new();
  collect_join_kinds(&plan, plan.root, &mut kinds);
  assert_eq!(kinds, vec![JoinKind::Inner]);

  // Filter -> Limit -> LeftJoin MUST NOT simplify LeftJoin across the Limit barrier.
  let mut plan_lim = PlanIr::default();
  let l = push_scan(&mut plan_lim, 1, 2)?;
  let r = push_scan(&mut plan_lim, 2, 2)?;
  let on = eq_cols(&mut plan_lim, 0, 2)?;
  let lj = push_join(&mut plan_lim, JoinKind::Left, l, r, Some(on))?;
  let lim_e = plan_lim.push_expr(ExprNode::Int8(5), INT8_TY)?;
  let lim = plan_lim.push_node(PlanNode::Limit {
    input: lj,
    limit: Some(lim_e),
    offset: None,
    ties: None,
  })?;
  let pred = col_eq_int(&mut plan_lim, 3, 5)?;
  let f = plan_lim.push_node(PlanNode::Filter { input: lim, pred })?;
  set_select_root(&mut plan_lim, f);
  OptimizerPipeline::reorder_join(&mut plan_lim, &NoStatsCatalog);
  kinds.clear();
  collect_join_kinds(&plan_lim, plan_lim.root, &mut kinds);
  assert_eq!(kinds, vec![JoinKind::Left]);
  Ok(())
}

#[test]
fn conservative_predicates_never_simplify_outer_join() -> TestResult {
  type PredBuilder = fn(&mut PlanIr) -> Result<ExprId, Box<dyn error::Error>>;
  let cases: Vec<(&str, PredBuilder)> = vec![
    ("is_null", |p| {
      let c = p.push_expr(ExprNode::Column(3), INT8_TY)?;
      Ok(p.push_expr(
        ExprNode::Unary {
          op: UnaryOp::IsNull,
          arg: c,
        },
        BOOL_TY,
      )?)
    }),
    ("is_unknown", |p| {
      let c = p.push_expr(ExprNode::Column(3), BOOL_TY)?;
      Ok(p.push_expr(
        ExprNode::Unary {
          op: UnaryOp::IsUnknown,
          arg: c,
        },
        BOOL_TY,
      )?)
    }),
    ("is_distinct_from", |p| {
      let c = p.push_expr(ExprNode::Column(3), INT8_TY)?;
      let k = p.push_expr(ExprNode::Int8(1), INT8_TY)?;
      Ok(p.push_expr(
        ExprNode::IsDistinct {
          left: c,
          right: k,
          negated: false,
        },
        BOOL_TY,
      )?)
    }),
    ("is_not_distinct_from_null", |p| {
      let c = p.push_expr(ExprNode::Column(3), INT8_TY)?;
      let k = p.push_expr(ExprNode::Null, INT8_TY)?;
      Ok(p.push_expr(
        ExprNode::IsDistinct {
          left: c,
          right: k,
          negated: true,
        },
        BOOL_TY,
      )?)
    }),
    ("or_with_left_branch", |p| {
      let r_eq = col_eq_int(p, 3, 1)?;
      let l_eq = col_eq_int(p, 1, 2)?;
      Ok(p.push_expr(ExprNode::Or(r_eq, l_eq), BOOL_TY)?)
    }),
    ("or_with_is_null", |p| {
      let r_eq = col_eq_int(p, 3, 1)?;
      let c = p.push_expr(ExprNode::Column(3), INT8_TY)?;
      let is_n = p.push_expr(
        ExprNode::Unary {
          op: UnaryOp::IsNull,
          arg: c,
        },
        BOOL_TY,
      )?;
      Ok(p.push_expr(ExprNode::Or(r_eq, is_n), BOOL_TY)?)
    }),
    ("coalesce_turns_null_into_constant", |p| {
      let c = p.push_expr(ExprNode::Column(3), INT8_TY)?;
      let one = p.push_expr(ExprNode::Int8(1), INT8_TY)?;
      let start = p.mark_expr_arg();
      p.push_expr_arg(c)?;
      p.push_expr_arg(one)?;
      let range = p.expr_arg_range_tail(start)?;
      let coal = p.push_expr(ExprNode::Coalesce(range), INT8_TY)?;
      Ok(p.push_expr(
        ExprNode::Binary {
          op: BinaryOp::Eq,
          left: coal,
          right: one,
        },
        BOOL_TY,
      )?)
    }),
    ("case_returns_1_on_null", |p| {
      let c = p.push_expr(ExprNode::Column(3), INT8_TY)?;
      let is_n = p.push_expr(
        ExprNode::Unary {
          op: UnaryOp::IsNull,
          arg: c,
        },
        BOOL_TY,
      )?;
      let one = p.push_expr(ExprNode::Int8(1), INT8_TY)?;
      let zero = p.push_expr(ExprNode::Int8(0), INT8_TY)?;
      let start = p.mark_expr_arg();
      p.push_expr_arg(is_n)?;
      p.push_expr_arg(one)?;
      let when_li = p.expr_arg_range_tail(start)?;
      let case_e = p.push_expr(
        ExprNode::Case {
          when_li,
          default: zero,
        },
        INT8_TY,
      )?;
      Ok(p.push_expr(
        ExprNode::Binary {
          op: BinaryOp::Eq,
          left: case_e,
          right: one,
        },
        BOOL_TY,
      )?)
    }),
    ("not_is_not_null", |p| {
      let c = p.push_expr(ExprNode::Column(3), INT8_TY)?;
      let inn = p.push_expr(
        ExprNode::Unary {
          op: UnaryOp::IsNotNull,
          arg: c,
        },
        BOOL_TY,
      )?;
      Ok(p.push_expr(ExprNode::Not(inn), BOOL_TY)?)
    }),
    ("not_and_with_left", |p| {
      let r_eq = col_eq_int(p, 3, 1)?;
      let l_eq = col_eq_int(p, 1, 1)?;
      let both = p.push_expr(ExprNode::And(r_eq, l_eq), BOOL_TY)?;
      Ok(p.push_expr(ExprNode::Not(both), BOOL_TY)?)
    }),
    ("may_throw_lhs_div_before_rhs", |p| {
      let one = p.push_expr(ExprNode::Int8(1), INT8_TY)?;
      let l = p.push_expr(ExprNode::Column(1), INT8_TY)?;
      let div = p.push_expr(
        ExprNode::Binary {
          op: BinaryOp::Div,
          left: one,
          right: l,
        },
        INT8_TY,
      )?;
      let lhs = p.push_expr(
        ExprNode::Binary {
          op: BinaryOp::Eq,
          left: div,
          right: one,
        },
        BOOL_TY,
      )?;
      let rhs = col_eq_int(p, 3, 1)?;
      Ok(p.push_expr(ExprNode::And(lhs, rhs), BOOL_TY)?)
    }),
    ("false_and_may_throw_rhs_div", |p| {
      let r = p.push_expr(ExprNode::Column(3), INT8_TY)?;
      let lhs = p.push_expr(
        ExprNode::Unary {
          op: UnaryOp::IsNotNull,
          arg: r,
        },
        BOOL_TY,
      )?;
      let one = p.push_expr(ExprNode::Int8(1), INT8_TY)?;
      let l = p.push_expr(ExprNode::Column(1), INT8_TY)?;
      let div = p.push_expr(
        ExprNode::Binary {
          op: BinaryOp::Div,
          left: one,
          right: l,
        },
        INT8_TY,
      )?;
      let rhs = p.push_expr(
        ExprNode::Binary {
          op: BinaryOp::Eq,
          left: div,
          right: one,
        },
        BOOL_TY,
      )?;
      Ok(p.push_expr(ExprNode::And(lhs, rhs), BOOL_TY)?)
    }),
    ("tolerant_concat_func", |p| {
      let r = p.push_expr(ExprNode::Column(3), TEXT_TY)?;
      let s = p.push_expr(ExprNode::Text("ok"), TEXT_TY)?;
      let start = p.mark_expr_arg();
      p.push_expr_arg(r)?;
      p.push_expr_arg(s)?;
      let arg_li = p.expr_arg_range_tail(start)?;
      let cat = p.push_expr(
        ExprNode::FuncCall {
          id: FuncId::Concat,
          arg_li,
        },
        TEXT_TY,
      )?;
      Ok(p.push_expr(
        ExprNode::Binary {
          op: BinaryOp::Eq,
          left: cat,
          right: s,
        },
        BOOL_TY,
      )?)
    }),
    ("volatile_random_in_eq", |p| {
      let r = p.push_expr(ExprNode::Column(3), INT8_TY)?;
      let start = p.mark_expr_arg();
      let empty = p.expr_arg_range_tail(start)?;
      let rnd = p.push_expr(
        ExprNode::FuncCall {
          id: FuncId::Random,
          arg_li: empty,
        },
        ExprTy {
          sql_type: SqlType::Float8,
          nullable: false,
        },
      )?;
      Ok(p.push_expr(
        ExprNode::Binary {
          op: BinaryOp::Eq,
          left: r,
          right: rnd,
        },
        BOOL_TY,
      )?)
    }),
  ];

  for (name, build_pred) in cases {
    let mut plan = build_left_join_with_filter(build_pred)?;
    OptimizerPipeline::reorder_join(&mut plan, &NoStatsCatalog);
    let mut kinds = Vec::new();
    collect_join_kinds(&plan, plan.root, &mut kinds);
    assert_eq!(
      kinds,
      vec![JoinKind::Left],
      "predicate case `{name}` must conservatively keep LeftJoin"
    );
  }
  Ok(())
}
